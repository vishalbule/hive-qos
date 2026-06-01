"""
Tests for the DuckDB query layer.
# ---------------------------------------------------------------------------
# Author: Vishal Bule
# ----------------------------------------------------------------------------

Pattern: build small fixture DataFrames matching the output table shapes,
write them as partitioned parquet to a tmp dir, run each query function
against that path, assert on the returned DataFrame.

The fixture shapes match what processor/batch/job.py actually writes, so
if the query SQL drifts from the output schema, these tests fail.
"""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import duckdb
import pandas as pd
import pytest

from processor.dashboard import queries as Q


@pytest.fixture(scope="module")
def output_dir(tmp_path_factory) -> str:
    """Build a fixture output directory mirroring what the batch job writes."""
    root = tmp_path_factory.mktemp("qos_out")

    def write(df: pd.DataFrame, table: str) -> None:
        d = root / table / "customerId=cust-A"
        d.mkdir(parents=True, exist_ok=True)
        df.to_parquet(d / "data.parquet", index=False)

    # ----- qos_by_viewer: 3 viewers x 2 windows, varied numbers --------------
    viewer_rows = []
    base = dt.datetime(2025, 11, 13, 11, 7, 0)
    for client_idx, (client, buf_ms_w1, buf_ms_w2) in enumerate([
        ("viewer-1", 300,    0),
        ("viewer-2", 0,      200),
        ("viewer-3", 1500,   0),
    ]):
        for w_idx, (ws, ms) in enumerate([(base, buf_ms_w1),
                                          (base + dt.timedelta(seconds=10), buf_ms_w2)]):
            viewer_rows.append({
                "customerId": "cust-A",
                "contentId": "event-1",
                "clientId": client,
                "window_start": ws,
                "window_end": ws + dt.timedelta(seconds=10),
                "bufferings": 1 if ms > 0 else 0,
                "buffering_time_ms": ms,
                "source_bytes": 2_000_000,
                "p2p_bytes": 800_000,
                "rebuffer_ratio": ms / 10_000.0,
                "p2p_offload_ratio": 800_000 / (2_000_000 + 800_000),
                "primary_quality": "1080p" if client_idx % 2 == 0 else "720p",
            })
    write(pd.DataFrame(viewer_rows), "qos_by_viewer")

    # ----- qos_by_content: aggregated per window -----------------------------
    content_rows = []
    for w_idx, ws in enumerate([base, base + dt.timedelta(seconds=10)]):
        viewer_buf = [r["buffering_time_ms"] for r in viewer_rows
                      if r["window_start"] == ws]
        avg_r = sum(b / 10_000.0 for b in viewer_buf) / len(viewer_buf)
        p95_r = max(b / 10_000.0 for b in viewer_buf)
        rebuffer_free = sum(1 for b in viewer_buf if b == 0)
        content_rows.append({
            "customerId": "cust-A",
            "contentId": "event-1",
            "window_start": ws,
            "window_end": ws + dt.timedelta(seconds=10),
            "concurrent_viewers": 3,
            "total_bufferings": sum(1 for b in viewer_buf if b > 0),
            "total_buffering_time_ms": sum(viewer_buf),
            "avg_rebuffer_ratio": avg_r,
            "p95_rebuffer_ratio": p95_r,
            "total_source_bytes": 3 * 2_000_000,
            "total_p2p_bytes": 3 * 800_000,
            "p2p_offload_ratio_event_wide": (3 * 800_000) / (3 * 2_800_000),
            "rebuffer_free_viewers": rebuffer_free,
            "rebuffer_free_pct": rebuffer_free / 3.0,
        })
    write(pd.DataFrame(content_rows), "qos_by_content")

    # ----- qos_by_quality ----------------------------------------------------
    quality_rows = []
    for ws in [base, base + dt.timedelta(seconds=10)]:
        # In each window: 1080p has 2 viewers, 720p has 1
        quality_rows.append({
            "customerId": "cust-A", "contentId": "event-1",
            "window_start": ws, "window_end": ws + dt.timedelta(seconds=10),
            "quality": "1080p",
            "viewers_at_this_quality": 2,
            "source_bytes": 4_000_000, "p2p_bytes": 1_600_000,
            "share_of_total_bytes": 2 / 3,
        })
        quality_rows.append({
            "customerId": "cust-A", "contentId": "event-1",
            "window_start": ws, "window_end": ws + dt.timedelta(seconds=10),
            "quality": "720p",
            "viewers_at_this_quality": 1,
            "source_bytes": 2_000_000, "p2p_bytes": 800_000,
            "share_of_total_bytes": 1 / 3,
        })
    write(pd.DataFrame(quality_rows), "qos_by_quality")

    return str(root)


@pytest.fixture
def con():
    c = duckdb.connect()
    yield c
    c.close()


def test_header_stats_counts_three_viewers_in_latest_window(con, output_dir):
    stats = Q.header_stats(con, output_dir)
    assert stats["concurrent_viewers"] == 3


def test_header_stats_avg_rebuffer_uses_latest_window_only(con, output_dir):
    # Latest window: buffering_time_ms = [0, 200, 0] -> rebuffer = [0, 0.02, 0]
    # avg = 0.0066...
    stats = Q.header_stats(con, output_dir)
    assert stats["avg_rebuffer_ratio"] == pytest.approx(0.02 / 3, abs=1e-6)


def test_worst_viewer_sessions_orders_by_buffering_seconds_desc(con, output_dir):
    df = Q.worst_viewer_sessions(con, output_dir)
    # viewer-3 had 1500 ms total -> 1.5 s; viewer-1 had 300; viewer-2 had 200.
    assert list(df["client_id"]) == ["viewer-3", "viewer-1", "viewer-2"]
    assert df.iloc[0]["buffering_seconds"] == pytest.approx(1.5)
    assert df.iloc[0]["buffering_events"] == 1


def test_worst_viewer_sessions_p2p_ratio_is_correct(con, output_dir):
    df = Q.worst_viewer_sessions(con, output_dir)
    # Every viewer has source=2*2M=4M and p2p=2*800k=1.6M -> ratio = 1.6/5.6 = 0.2857
    assert all(df["p2p_ratio"].round(4) == 0.2857)


def test_bytes_by_quality_returns_two_qualities_sorted_desc(con, output_dir):
    df = Q.bytes_by_quality(con, output_dir)
    assert list(df["quality"]) == ["1080p", "720p"]
    # 1080p total = 2 windows * (4M + 1.6M) = 11.2M
    assert df.iloc[0]["total_bytes"] == 2 * (4_000_000 + 1_600_000)
    # New: also check source and p2p come back separated
    assert df.iloc[0]["source_bytes"] == 2 * 4_000_000
    assert df.iloc[0]["p2p_bytes"] == 2 * 1_600_000


def test_header_stats_returns_rebuffer_free_pct(con, output_dir):
    stats = Q.header_stats(con, output_dir)
    # Latest window has buffering_time_ms = [0, 200, 0] (viewer-2 only).
    # So 2/3 viewers are rebuffer-free.
    assert "rebuffer_free_pct" in stats
    assert stats["rebuffer_free_pct"] == pytest.approx(2 / 3, abs=1e-6)


def test_bytes_over_time_split_returns_source_and_p2p(con, output_dir):
    df = Q.bytes_over_time_split(con, output_dir)
    assert "source_mb" in df.columns
    assert "p2p_mb" in df.columns
    assert len(df) >= 1
    # Source bytes per viewer = 2M, 3 viewers, 2 windows = 12M = 11.44 MiB
    assert df["source_mb"].sum() == pytest.approx(12_000_000 / 1024 / 1024, abs=0.01)


def test_buffering_time_by_minute_returns_one_row_per_minute(con, output_dir):
    df = Q.buffering_time_by_minute(con, output_dir)
    # Both windows start in the same minute (11:07:00 and 11:07:10) -> 1 bucket
    assert len(df) == 1
    # Total buffering = 300 + 200 + 1500 = 2000 ms = 2 seconds
    assert df.iloc[0]["buffering_time_seconds"] == pytest.approx(2.0)


def test_list_customers_returns_distinct_customers(con, output_dir):
    customers = Q.list_customers(con, output_dir)
    assert customers == ["cust-A"]


def test_list_contents_returns_distinct_contents(con, output_dir):
    contents = Q.list_contents(con, output_dir, customer="cust-A")
    assert contents == ["event-1"]


def test_viewers_by_quality_uses_latest_window(con, output_dir):
    df = Q.viewers_by_quality(con, output_dir)
    # Latest window has the same viewers-per-quality split: 1080p=2, 720p=1
    df_sorted = df.sort_values("viewers", ascending=False).reset_index(drop=True)
    assert df_sorted.iloc[0]["quality"] == "1080p"
    assert df_sorted.iloc[0]["viewers"] == 2


def test_filters_scope_query_to_one_customer(con, output_dir):
    stats = Q.header_stats(con, output_dir, customer="nonexistent")
    assert stats["concurrent_viewers"] == 0
