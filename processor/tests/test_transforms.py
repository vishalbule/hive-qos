"""
Unit tests for the shared transformation layer.
# ---------------------------------------------------------------------------
# Author: Vishal Bule
# ----------------------------------------------------------------------------
These tests run against in-memory Spark DataFrames in <10 seconds total.
Every metric documented in the design has at least one test pinning its
formula.
"""

from __future__ import annotations

# Pin JVM timezone to UTC BEFORE pyspark import.
# PySpark's collect() converts Spark timestamps to Python datetimes via the
# JVM default tz, which is separate from spark.sql.session.timeZone.

import os, time
os.environ["TZ"] = "UTC"
if hasattr(time, "tzset"):
    time.tzset()

import datetime as dt

import pytest
from pyspark.sql import SparkSession

from processor.common.transforms import (
    AGG_INPUT_SCHEMA, normalize, per_viewer_metrics, per_content_metrics,
    per_quality_metrics,
)


@pytest.fixture(scope="session")
def spark():
    s = (
        SparkSession.builder
        .appName("test")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    s.sparkContext.setLogLevel("ERROR")
    print("DEBUG TZ:", s.conf.get("spark.sql.session.timeZone"))
    yield s
    s.stop()


def _row(
    *,
    client="c1",
    server_ms=1_763_032_023_000,
    bufferings=0,
    buffering_time=0,
    source_bytes=1_000_000,
    p2p_bytes=0,
    quality_dist=None,
):
    """Build one row matching AGG_INPUT_SCHEMA. Keeps tests readable."""
    qd = quality_dist or {
        "720p": (
            (1, 1.0, source_bytes, source_bytes),
            (0, 0.0, 0, 0),
        )
    }
    return {
        "customerId": "cust1",
        "contentId": "ev1",
        "clientId": client,
        "eventDate": dt.date(2025, 11, 13),
        "timestampInfo": {"server": server_ms, "agent": server_ms - 100},
        "player": {"bufferings": bufferings, "bufferingTime": buffering_time},
        "totalDistribution": {
            "sourceTraffic": {
                "requests": 1, "responses": 1.0,
                "requestedData": source_bytes, "receivedData": source_bytes,
            },
            "p2pTraffic": {
                "requests": 0 if p2p_bytes == 0 else 1,
                "responses": 0.0 if p2p_bytes == 0 else 1.0,
                "requestedData": p2p_bytes, "receivedData": p2p_bytes,
            },
        },
        "qualityDistribution": {
            k: {
                "sourceTraffic": dict(zip(
                    ["requests", "responses", "requestedData", "receivedData"], v[0])),
                "p2pTraffic": dict(zip(
                    ["requests", "responses", "requestedData", "receivedData"], v[1])),
            }
            for k, v in qd.items()
        },
    }


def test_normalize_creates_window_columns(spark):
    df = spark.createDataFrame([_row()], schema=AGG_INPUT_SCHEMA)
    out = normalize(df).collect()[0]
    assert out["window_start"] == dt.datetime(2025, 11, 13, 11, 7, 0)
    assert out["window_end"] == dt.datetime(2025, 11, 13, 11, 7, 10)


def test_rebuffer_ratio_is_buffering_over_window_length(spark):
    # 1000 ms of buffering in a 10 000 ms window -> 0.1
    df = spark.createDataFrame(
        [_row(buffering_time=1000, bufferings=1)], schema=AGG_INPUT_SCHEMA,
    )
    viewer = per_viewer_metrics(normalize(df)).collect()[0]
    assert viewer["rebuffer_ratio"] == pytest.approx(0.1)


def test_p2p_offload_ratio_is_p2p_over_total_bytes(spark):
    # 200 KB p2p, 800 KB source -> 0.2
    df = spark.createDataFrame(
        [_row(source_bytes=800_000, p2p_bytes=200_000,
              quality_dist={"720p": ((1, 1.0, 800_000, 800_000), (1, 1.0, 200_000, 200_000))})],
        schema=AGG_INPUT_SCHEMA,
    )
    viewer = per_viewer_metrics(normalize(df)).collect()[0]
    assert viewer["p2p_offload_ratio"] == pytest.approx(0.2)


def test_p2p_offload_ratio_is_zero_when_no_traffic(spark):
    df = spark.createDataFrame(
        [_row(source_bytes=0, p2p_bytes=0,
              quality_dist={"720p": ((0, 0.0, 0, 0), (0, 0.0, 0, 0))})],
        schema=AGG_INPUT_SCHEMA,
    )
    viewer = per_viewer_metrics(normalize(df)).collect()[0]
    assert viewer["p2p_offload_ratio"] == 0.0


def test_primary_quality_is_one_with_most_received_bytes(spark):
    # Same viewer in same window watches both qualities; 1080p got more bytes.
    df = spark.createDataFrame(
        [_row(
            quality_dist={
                "720p":  ((1, 1.0, 100_000, 100_000), (0, 0.0, 0, 0)),
                "1080p": ((1, 1.0, 500_000, 500_000), (0, 0.0, 0, 0)),
            },
        )],
        schema=AGG_INPUT_SCHEMA,
    )
    viewer = per_viewer_metrics(normalize(df)).collect()[0]
    assert viewer["primary_quality"] == "1080p"
    assert set(viewer["qualities_watched"]) == {"720p", "1080p"}


def test_per_content_aggregates_distinct_viewers(spark):
    rows = [_row(client=f"c{i}") for i in range(5)]
    df = spark.createDataFrame(rows, schema=AGG_INPUT_SCHEMA)
    viewer = per_viewer_metrics(normalize(df))
    content = per_content_metrics(viewer).collect()[0]
    assert content["concurrent_viewers"] == 5


def test_per_quality_share_sums_to_one(spark):
    df = spark.createDataFrame(
        [
            _row(client="c1", source_bytes=300_000,
                 quality_dist={"720p": ((1, 1.0, 300_000, 300_000), (0, 0.0, 0, 0))}),
            _row(client="c2", source_bytes=700_000,
                 quality_dist={"1080p": ((1, 1.0, 700_000, 700_000), (0, 0.0, 0, 0))}),
        ],
        schema=AGG_INPUT_SCHEMA,
    )
    quality = per_quality_metrics(normalize(df)).collect()
    total_share = sum(row["share_of_total_bytes"] for row in quality)
    assert total_share == pytest.approx(1.0)


def test_window_groups_rows_within_same_10s_bucket(spark):
    # Two events 4 seconds apart -> same window.
    rows = [
        _row(client="c1", server_ms=1_763_032_023_000),
        _row(client="c1", server_ms=1_763_032_027_000),
    ]
    df = spark.createDataFrame(rows, schema=AGG_INPUT_SCHEMA)
    viewer = per_viewer_metrics(normalize(df)).collect()
    assert len(viewer) == 1  # both merged into one window

    # Same viewer 11 seconds apart -> two windows.
    rows = [
        _row(client="c1", server_ms=1_763_032_023_000),
        _row(client="c1", server_ms=1_763_032_034_000),
    ]
    df = spark.createDataFrame(rows, schema=AGG_INPUT_SCHEMA)
    viewer = per_viewer_metrics(normalize(df)).collect()
    assert len(viewer) == 2


# =============================================================================
# P1 KPI tests — added in v2 of the assignment work.
# =============================================================================

def test_source_fill_rate_is_responses_over_requests(spark):
    # source: 5 requests, 4 responses -> 4/5 = 0.8
    rows = [_row()]
    rows[0]["totalDistribution"]["sourceTraffic"]["requests"] = 5
    rows[0]["totalDistribution"]["sourceTraffic"]["responses"] = 4.0
    df = spark.createDataFrame(rows, schema=AGG_INPUT_SCHEMA)
    viewer = per_viewer_metrics(normalize(df)).collect()[0]
    assert viewer["source_fill_rate"] == pytest.approx(0.8)


def test_p2p_fill_rate_handles_zero_p2p_requests(spark):
    # Default _row has no p2p traffic — p2p_requests = 0 -> ratio should be 0
    df = spark.createDataFrame([_row()], schema=AGG_INPUT_SCHEMA)
    viewer = per_viewer_metrics(normalize(df)).collect()[0]
    assert viewer["p2p_fill_rate"] == 0.0


def test_p2p_fill_rate_is_responses_over_requests(spark):
    rows = [_row(p2p_bytes=500_000,
                 quality_dist={"720p": ((4, 4.0, 800_000, 800_000),
                                        (3, 2.0, 500_000, 500_000))})]
    # Override totalDistribution p2p directly
    rows[0]["totalDistribution"]["p2pTraffic"]["requests"] = 3
    rows[0]["totalDistribution"]["p2pTraffic"]["responses"] = 2.0
    df = spark.createDataFrame(rows, schema=AGG_INPUT_SCHEMA)
    viewer = per_viewer_metrics(normalize(df)).collect()[0]
    assert viewer["p2p_fill_rate"] == pytest.approx(2.0 / 3.0)


def test_rebuffer_free_viewers_counts_viewers_with_zero_bufferings(spark):
    # 3 viewers in one window: viewer-1 has 1 buffer, viewer-2 has 0, viewer-3 has 2
    rows = [
        _row(client="v1", bufferings=1, buffering_time=300),
        _row(client="v2", bufferings=0, buffering_time=0),
        _row(client="v3", bufferings=2, buffering_time=500),
    ]
    df = spark.createDataFrame(rows, schema=AGG_INPUT_SCHEMA)
    content = per_content_metrics(per_viewer_metrics(normalize(df))).collect()[0]
    assert content["rebuffer_free_viewers"] == 1
    assert content["concurrent_viewers"] == 3


def test_rebuffer_free_pct_divides_free_by_total(spark):
    rows = [
        _row(client="v1", bufferings=0, buffering_time=0),
        _row(client="v2", bufferings=0, buffering_time=0),
        _row(client="v3", bufferings=1, buffering_time=500),
        _row(client="v4", bufferings=2, buffering_time=1500),
    ]
    df = spark.createDataFrame(rows, schema=AGG_INPUT_SCHEMA)
    content = per_content_metrics(per_viewer_metrics(normalize(df))).collect()[0]
    # 2 out of 4 viewers are rebuffer-free
    assert content["rebuffer_free_pct"] == pytest.approx(0.5)
    assert content["rebuffer_free_viewers"] == 2
    assert content["concurrent_viewers"] == 4


def test_rebuffer_free_pct_handles_empty_window(spark):
    # Empty input -> per_content_metrics returns empty df, no rows to assert on.
    # This is a sanity check that the code doesn't crash on edge cases.
    empty = spark.createDataFrame([], schema=AGG_INPUT_SCHEMA)
    content = per_content_metrics(per_viewer_metrics(normalize(empty))).collect()
    assert content == []
