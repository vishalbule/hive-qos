"""
----------------------------------------------------------------------------
 Author: Vishal Bule
----------------------------------------------------------------------------
Streaming job — Bronze landing.

Reads raw collector events from the Kafka topic ``telemetry-raw`` and lands
them as typed Delta rows in the Bronze layer (``/data/bronze``). One row
per Kafka message. No business aggregation here — that's the responsibility
of the Stage 1 (Bronze -> Silver) job, which is designed but out of scope
for this assignment (see docs/01-Architecture.md §3).

Why this stops at Bronze:

- The collector library (collector/src/index.ts) emits raw playback events
  (``quality_change``, ``buffer_start``, ``buffer_end``, ...) in a shape that
  does NOT match the per-viewer-per-window aggregated shape of the parquet
  sample Hive supplied. Aggregating raw events into that shape requires a
  Spark Structured Streaming job with stateful per-(clientId, window)
  reducers; that job is documented in the design but not implemented.
- Landing Bronze gives us replayability: if the Stage 1 aggregation is added
  later, it reads from Bronze (or from Kafka with a long retention) and
  produces Silver. I never lose raw events.

What the dashboard sees:

- Until Stage 1 exists, the dashboard is fed exclusively by the BATCH path
  (``make batch``), which reads ``data/silver/`` (the supplied parquet sample)
  and writes ``data/gold/qos_by_*``.
- Bronze accumulates collector events but is not yet a dashboard source.

Run:
    python -m processor.streaming.job \\
        --kafka redpanda:29092 \\
        --topic telemetry-raw \\
        --output /data/bronze
"""

from __future__ import annotations

import argparse
import logging
import sys

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StringType, LongType, StructField, StructType,
)

log = logging.getLogger("streaming")


# ---------------------------------------------------------------------------
# Schema of a single event as the collector emits it. Matches:
#   collector/src/index.ts  →  OutgoingMessage
#   processor/ingest/api.py →  TelemetryEvent
#
# I parse just enough to land typed rows; ``payload`` stays a JSON string so
# Bronze remains faithful to the original event for future replay / inspection.
# ---------------------------------------------------------------------------

RAW_COLLECTOR_SCHEMA = StructType([
    StructField("customerId", StringType(), nullable=False),
    StructField("contentId",  StringType(), nullable=False),
    StructField("clientId",   StringType(), nullable=False),
    StructField("timestampInfo", StructType([
        StructField("agent",  LongType(), nullable=False),
        StructField("server", LongType(), nullable=True),
    ])),
    StructField("event",   StringType(), nullable=False),
    StructField("payload", StringType(), nullable=True),
])


def build_spark(app_name: str = "hive-qos-bronze") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.adaptive.enabled", "true")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config(
            "spark.jars.packages",
            "io.delta:delta-spark_2.12:3.2.0,"
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
        )
        .getOrCreate()
    )


def kafka_to_bronze(spark: SparkSession, brokers: str, topic: str):
    """Read raw collector events from Kafka and write them to the Bronze table.
    Bronze is the raw-landing layer: every event is captured verbatim, with no
    cleaning, validation, or aggregation. That work belongs in Stage 1 (Bronze
    -> Silver), not here.

    The ``payload`` field stays as a JSON string rather than being parsed into
    typed sub-columns, because the shape of the payload depends on the event
    type (``quality_change``, ``buffer_start``, ``buffer_end``, ``heartbeat``,
    ...). Keeping it opaque means new event types and new payload fields land
    in Bronze automatically — Stage 1 decides when to interpret them.

    Bronze schema:
    event_type, event_ts, client_id, session_id, content_id,
    payload (JSON string), ingest_ts, event_date (partition).
    """
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", brokers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
    )

    # Parse the outer JSON envelope. ``payload`` is kept as string deliberately.
    # Two outer schemas exist in the wild because Pydantic dumps payload as a
    # dict; I cast to string before from_json so it round-trips as JSON text.
    parsed = raw.select(
        F.col("offset").alias("kafka_offset"),
        F.col("partition").alias("kafka_partition"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.from_json(
            F.col("value").cast("string"),
            RAW_COLLECTOR_SCHEMA,
        ).alias("ev"),
    )

    # Derive a server_ts column and an eventDate partition key from the
    # server-stamped timestamp (set by the ingest API). Fall back to agent ts
    # if server is missing (shouldn't happen for messages that went through
    # the API, but keeps us safe against direct rpk produce in tests).
    bronze = (
        parsed
        .select(
            F.col("ev.customerId").alias("customerId"),
            F.col("ev.contentId").alias("contentId"),
            F.col("ev.clientId").alias("clientId"),
            F.col("ev.event").alias("event"),
            F.col("ev.payload").alias("payload_json"),
            F.col("ev.timestampInfo.agent").alias("agent_ts_ms"),
            F.col("ev.timestampInfo.server").alias("server_ts_ms"),
            F.coalesce(
                F.col("ev.timestampInfo.server"),
                F.col("ev.timestampInfo.agent"),
            ).alias("effective_ts_ms"),
            F.col("kafka_offset"),
            F.col("kafka_partition"),
            F.col("kafka_timestamp"),
        )
        .withColumn(
            "event_ts",
            (F.col("effective_ts_ms") / 1000).cast("timestamp"),
        )
        .withColumn("eventDate", F.to_date(F.col("event_ts")))
        .drop("effective_ts_ms")
    )

    return bronze


def run(brokers: str, topic: str, output_path: str) -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    bronze = kafka_to_bronze(spark, brokers, topic)

    checkpoint = f"{output_path}/_checkpoints/bronze"
    log.info(
        "Starting Bronze landing: topic=%s, output=%s, checkpoint=%s",
        topic, output_path, checkpoint,
    )

    query = (
        bronze.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint)
        .partitionBy("eventDate")
        .trigger(processingTime="10 seconds")
        .start(output_path)
    )

    log.info("Bronze stream started: id=%s", query.id)
    query.awaitTermination()


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
    )
    parser = argparse.ArgumentParser()
    parser.add_argument("--kafka",  default="redpanda:29092",
                        help="Kafka broker (host:port)")
    parser.add_argument("--topic",  default="telemetry-raw",
                        help="Kafka topic carrying collector events")
    parser.add_argument("--output", default="/data/bronze",
                        help="Bronze Delta table path")
    args = parser.parse_args(argv)
    run(args.kafka, args.topic, args.output)
    return 0


if __name__ == "__main__":
    sys.exit(main())
