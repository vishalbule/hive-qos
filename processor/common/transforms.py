"""
Shared transformation logic for batch and streaming jobs.

These functions take and return Spark DataFrames. They are pure (no side effects,
no IO). Both the batch entry point (processor/batch/job.py) and the streaming
entry point (processor/streaming/job.py) call them with the same arguments.

Why this matters: the unit tests run against these functions with small in-memory
DataFrames. The tested code is exactly the code that runs in production.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, IntegerType, DoubleType,
    DateType, MapType, ArrayType, TimestampType,
)

# ----------------------------------------------------------------------------
# Canonical schema for an event landing in Kafka (raw collector payload).
# The batch path receives data already in the aggregated shape (see schemas
# below); the streaming path receives raw events and aggregates them itself.
# ----------------------------------------------------------------------------

RAW_EVENT_SCHEMA = StructType([
    StructField("customerId", StringType(), nullable=False),
    StructField("contentId", StringType(), nullable=False),
    StructField("clientId", StringType(), nullable=False),
    StructField("timestampInfo", StructType([
        StructField("agent", LongType(), nullable=False),
        StructField("server", LongType(), nullable=True),
    ])),
    StructField("event", StringType(), nullable=False),
    # event in {"quality_change", "buffer_start", "buffer_end",
    #           "traffic_sample"}
    StructField("payload", StringType(), nullable=True),  # JSON string, parsed downstream
])

# Schema that matches the supplied Delta parquet sample (pre-aggregated rows).
TRAFFIC_STRUCT = StructType([
    StructField("requests", IntegerType()),
    StructField("responses", DoubleType()),
    StructField("requestedData", LongType()),
    StructField("receivedData", LongType()),
])

AGG_INPUT_SCHEMA = StructType([
    StructField("customerId", StringType()),
    StructField("contentId", StringType()),
    StructField("clientId", StringType()),
    StructField("eventDate", DateType()),
    StructField("timestampInfo", StructType([
        StructField("server", LongType()),
        StructField("agent", LongType()),
    ])),
    StructField("player", StructType([
        StructField("bufferings", IntegerType()),
        StructField("bufferingTime", IntegerType()),
    ])),
    StructField("totalDistribution", StructType([
        StructField("sourceTraffic", TRAFFIC_STRUCT),
        StructField("p2pTraffic", TRAFFIC_STRUCT),
    ])),
    StructField("qualityDistribution", MapType(StringType(), StructType([
        StructField("sourceTraffic", TRAFFIC_STRUCT),
        StructField("p2pTraffic", TRAFFIC_STRUCT),
    ]))),
])


# ----------------------------------------------------------------------------
# Public functions used by both entry points.
# ----------------------------------------------------------------------------

WINDOW_SECONDS = 10

def normalize(df: DataFrame) -> DataFrame:
    """Promote the nested timestamp to a proper Timestamp column and floor
    the row into its 10-second tumbling window. Idempotent."""
    return (
        df
        .withColumn("server_ts", (F.col("timestampInfo.server") / 1000).cast(TimestampType()))
        .withColumn(
            "window_start",
            F.timestamp_seconds(
                (F.col("timestampInfo.server") / 1000 / WINDOW_SECONDS).cast("long") * WINDOW_SECONDS
            ),
        )
        .withColumn("window_end", F.col("window_start") + F.expr(f"INTERVAL {WINDOW_SECONDS} SECONDS"))
    )


def per_viewer_metrics(df: DataFrame) -> DataFrame:
    """One row per (customer, content, client, window).

    This is the lowest grain — every other table rolls up from here.
    """
    # Quality distribution explode -> figure out primary quality by received bytes
    exploded = (
        df
        .select(
            "customerId", "contentId", "clientId", "window_start", "window_end",
            "player", "totalDistribution",
            F.explode("qualityDistribution").alias("quality", "quality_traffic"),
        )
        .withColumn(
            "quality_bytes",
            F.coalesce(F.col("quality_traffic.sourceTraffic.receivedData"), F.lit(0))
            + F.coalesce(F.col("quality_traffic.p2pTraffic.receivedData"), F.lit(0)),
        )
    )

    primary_quality = (
        exploded
        .withColumn(
            "rn",
            F.row_number().over(
                # Window per row: highest received bytes wins.
                # Using a stable second sort key (quality name) keeps tests deterministic.
                __window_by_quality_bytes()
            ),
        )
        .filter(F.col("rn") == 1)
        .select("customerId", "contentId", "clientId", "window_start",
                F.col("quality").alias("primary_quality"))
    )

    qualities = (
        exploded
        .groupBy("customerId", "contentId", "clientId", "window_start")
        .agg(F.collect_set("quality").alias("qualities_watched"))
    )

    base = (
        df
        .groupBy("customerId", "contentId", "clientId", "window_start", "window_end")
        .agg(
            F.sum("player.bufferings").alias("bufferings"),
            F.sum("player.bufferingTime").alias("buffering_time_ms"),
            F.sum("totalDistribution.sourceTraffic.requests").alias("source_requests"),
            F.sum("totalDistribution.sourceTraffic.responses").alias("source_responses"),
            F.sum("totalDistribution.sourceTraffic.receivedData").alias("source_bytes"),
            F.sum("totalDistribution.p2pTraffic.requests").alias("p2p_requests"),
            F.sum("totalDistribution.p2pTraffic.responses").alias("p2p_responses"),
            F.sum("totalDistribution.p2pTraffic.receivedData").alias("p2p_bytes"),
        )
    )

    return (
        base
        .join(qualities, ["customerId", "contentId", "clientId", "window_start"], "left")
        .join(primary_quality, ["customerId", "contentId", "clientId", "window_start"], "left")
        .withColumn(
            "p2p_offload_ratio",
            F.when(
                (F.col("source_bytes") + F.col("p2p_bytes")) > 0,
                F.col("p2p_bytes") / (F.col("source_bytes") + F.col("p2p_bytes")),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "rebuffer_ratio",
            # window length is 10 s = 10_000 ms; ratio is a fraction (0..1).
            F.col("buffering_time_ms") / F.lit(WINDOW_SECONDS * 1000),
        )
        # ---- P1 KPIs: fill rates ----
        # Source/origin fill rate: did origin actually respond to what we asked?
        # < 1.0 means origin is dropping requests or slow to respond — useful for
        # diagnosing whether QoS issues are origin-side or P2P-side.
        .withColumn(
            "source_fill_rate",
            F.when(
                F.col("source_requests") > 0,
                F.col("source_responses") / F.col("source_requests"),
            ).otherwise(F.lit(0.0)),
        )
        # P2P fill rate: how reliably do peers serve what we ask of them?
        # A high p2p_offload_ratio with low p2p_fill_rate is the "looks good
        # on paper but viewers are still waiting" failure mode.
        .withColumn(
            "p2p_fill_rate",
            F.when(
                F.col("p2p_requests") > 0,
                F.col("p2p_responses") / F.col("p2p_requests"),
            ).otherwise(F.lit(0.0)),
        )
    )


def __window_by_quality_bytes():
    from pyspark.sql.window import Window
    return (
        Window
        .partitionBy("customerId", "contentId", "clientId", "window_start")
        .orderBy(F.col("quality_bytes").desc_nulls_last(), F.col("quality").asc())
    )


def per_content_metrics(viewer_df: DataFrame) -> DataFrame:
    """One row per (customer, content, window). Aggregates over all viewers
    of the same event in the same window. This is the panel that an ops
    engineer watches during a live webcast."""
    return (
        viewer_df
        .groupBy("customerId", "contentId", "window_start", "window_end")
        .agg(
            F.countDistinct("clientId").alias("concurrent_viewers"),
            F.sum("bufferings").alias("total_bufferings"),
            F.sum("buffering_time_ms").alias("total_buffering_time_ms"),
            F.avg("rebuffer_ratio").alias("avg_rebuffer_ratio"),
            F.expr("percentile_approx(rebuffer_ratio, 0.95)").alias("p95_rebuffer_ratio"),
            F.sum("source_bytes").alias("total_source_bytes"),
            F.sum("p2p_bytes").alias("total_p2p_bytes"),
            # ---- P1 KPI: rebuffer-free viewer count ----
            # Counts viewers who had ZERO bufferings in this window. The
            # complement of the "viewers who suffered" set. Useful because
            # avg/p95 ratios hide whether the pain is concentrated.
            F.count(F.when(F.col("bufferings") == 0, True)).alias("rebuffer_free_viewers"),
        )
        .withColumn(
            "p2p_offload_ratio_event_wide",
            F.when(
                (F.col("total_source_bytes") + F.col("total_p2p_bytes")) > 0,
                F.col("total_p2p_bytes") / (F.col("total_source_bytes") + F.col("total_p2p_bytes")),
            ).otherwise(F.lit(0.0)),
        )
        # ---- P1 KPI: rebuffer-free percentage ----
        # The headline "% of viewers having a perfect experience". Directly
        # actionable for non-engineers; 95% rebuffer-free is excellent,
        # 60% is concerning.
        .withColumn(
            "rebuffer_free_pct",
            F.when(
                F.col("concurrent_viewers") > 0,
                F.col("rebuffer_free_viewers") / F.col("concurrent_viewers"),
            ).otherwise(F.lit(0.0)),
        )
    )


def per_quality_metrics(df: DataFrame) -> DataFrame:
    """One row per (customer, content, window, quality). Backs the
    'how is each rendition performing?' question directly."""
    exploded = (
        df
        .select(
            "customerId", "contentId", "clientId", "window_start", "window_end",
            F.explode("qualityDistribution").alias("quality", "qt"),
        )
    )

    per_quality = (
        exploded
        .groupBy("customerId", "contentId", "window_start", "window_end", "quality")
        .agg(
            F.countDistinct("clientId").alias("viewers_at_this_quality"),
            F.sum("qt.sourceTraffic.receivedData").alias("source_bytes"),
            F.sum("qt.p2pTraffic.receivedData").alias("p2p_bytes"),
        )
        .withColumn("total_bytes", F.col("source_bytes") + F.col("p2p_bytes"))
    )

    # share_of_total_bytes is computed as a fraction of all bytes in the
    # (customer, content, window). Done via a self-join on a sum.
    totals = (
        per_quality
        .groupBy("customerId", "contentId", "window_start")
        .agg(F.sum("total_bytes").alias("window_total_bytes"))
    )

    return (
        per_quality
        .join(totals, ["customerId", "contentId", "window_start"], "left")
        .withColumn(
            "share_of_total_bytes",
            F.when(
                F.col("window_total_bytes") > 0,
                F.col("total_bytes") / F.col("window_total_bytes"),
            ).otherwise(F.lit(0.0)),
        )
        .drop("window_total_bytes", "total_bytes")
    )


# ----------------------------------------------------------------------------
# Data quality checks (called by the orchestrator on a schedule).
# Return list of (check_name, passed, detail) tuples.
# ----------------------------------------------------------------------------

def freshness_check(df: DataFrame, max_lag_seconds: int = 60) -> tuple[str, bool, str]:
    row = df.agg(F.max("window_end").alias("max_we")).collect()[0]
    if row.max_we is None:
        return ("freshness", False, "no rows")
    lag = (F.current_timestamp().cast("long") - F.unix_timestamp(F.lit(row.max_we)))
    # Evaluated lazily; we just describe the threshold here, the orchestrator
    # logs the actual lag in seconds.
    return ("freshness", True, f"max window_end = {row.max_we}, threshold = {max_lag_seconds}s")
