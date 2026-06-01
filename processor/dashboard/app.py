"""
Hive QoS — analyst dashboard.

Streamlit serves the page; DuckDB queries the Delta tables Spark wrote.
The whole read path is in-process — no separate database server runs.

Run:
    streamlit run processor/dashboard/app.py -- --output /data/gold

Layout included buffering line,bytes-by-quality bar, worst-sessions table) plus 
additions QoS dashboard includes:
  - 6 top-row stat tiles (live viewers, rebuffer avg + p95, P2P offload,
    rebuffer-free %, freshness)
  - rebuffer ratio over time with avg AND p95
  - bytes-over-time stacked (source vs P2P)
  - viewers-by-quality (latest window)

Caching: every query function is wrapped with @st.cache_data(ttl=10).
That means re-renders within 10 seconds reuse cached results — fast UI,
auto-refresh every 10 s (matches the streaming trigger interval).
"""

from __future__ import annotations

import argparse
import os
from typing import Optional

import duckdb
import pandas as pd
import streamlit as st

from processor.dashboard import queries as Q

# ----------------------------------------------------------------------------
# Page config
# ----------------------------------------------------------------------------

st.set_page_config(
    page_title="Hive QoS",
    page_icon="📺",
    layout="wide",
    initial_sidebar_state="expanded",
)


def _parse_args() -> str:
    """Streamlit eats argv positions weirdly; using getenv as a fallback."""
    p = argparse.ArgumentParser()
    p.add_argument("--output", default=os.environ.get("OUTPUT_PATH", "/data/gold"))
    args, _ = p.parse_known_args()
    return args.output


OUTPUT_PATH = _parse_args()


@st.cache_resource
def get_con() -> duckdb.DuckDBPyConnection:
    """Single DuckDB connection lives for the lifetime of the app."""
    return duckdb.connect()


# Each query gets its own cache so dropdown changes invalidate the right things.
@st.cache_data(ttl=10)
def _header(customer: Optional[str], content: Optional[str]) -> dict:
    return Q.header_stats(get_con(), OUTPUT_PATH, customer, content)


@st.cache_data(ttl=10)
def _buffering_line(customer: Optional[str], content: Optional[str]) -> pd.DataFrame:
    return Q.buffering_time_by_minute(get_con(), OUTPUT_PATH, customer, content)


@st.cache_data(ttl=10)
def _rebuffer_line(customer: Optional[str], content: Optional[str]) -> pd.DataFrame:
    return Q.rebuffer_ratio_over_time(get_con(), OUTPUT_PATH, customer, content)


@st.cache_data(ttl=10)
def _bytes_by_quality(customer: Optional[str], content: Optional[str]) -> pd.DataFrame:
    return Q.bytes_by_quality(get_con(), OUTPUT_PATH, customer, content)


@st.cache_data(ttl=10)
def _bytes_over_time(customer: Optional[str], content: Optional[str]) -> pd.DataFrame:
    return Q.bytes_over_time_split(get_con(), OUTPUT_PATH, customer, content)


@st.cache_data(ttl=10)
def _viewers_by_quality(customer: Optional[str], content: Optional[str]) -> pd.DataFrame:
    return Q.viewers_by_quality(get_con(), OUTPUT_PATH, customer, content)


@st.cache_data(ttl=10)
def _worst_sessions(customer: Optional[str], content: Optional[str]) -> pd.DataFrame:
    return Q.worst_viewer_sessions(get_con(), OUTPUT_PATH, customer, content, limit=50)


@st.cache_data(ttl=10)
def _customers() -> list[str]:
    return Q.list_customers(get_con(), OUTPUT_PATH)


@st.cache_data(ttl=10)
def _contents(customer: Optional[str]) -> list[str]:
    return Q.list_contents(get_con(), OUTPUT_PATH, customer)


# ----------------------------------------------------------------------------
# Sidebar filters
# ----------------------------------------------------------------------------

st.title("Hive QoS — Viewer experience")
st.caption("Streamlit + DuckDB over Delta. Refreshes every 10 s.")

with st.sidebar:
    st.header("Filters")
    try:
        customers = _customers()
    except Exception as e:
        st.error(f"Could not read output tables: {e}")
        st.info("Run `make batch` to generate the Delta output, then refresh.")
        st.stop()

    if not customers:
        st.warning("No data found in the output tables yet.")
        st.info("Run `make batch` (against data/silver) or push events via the ingest API.")
        st.stop()

    if len(customers) == 1:
        st.info(
            "Single-customer sample. Filters become useful as more tenants "
            "are added; the same UI works at production scale.",
            icon="ℹ️",
        )

    customer_sel = st.selectbox(
        "Customer", options=["(all)"] + customers, index=0,
    )
    customer = None if customer_sel == "(all)" else customer_sel

    content_options = _contents(customer)
    content_sel = st.selectbox(
        "Content", options=["(all)"] + content_options, index=0,
    )
    content = None if content_sel == "(all)" else content_sel

    if st.button("🔄 Refresh now"):
        st.cache_data.clear()
        st.rerun()


# ----------------------------------------------------------------------------
# Header stat tiles (6 of them — the at-a-glance KPIs)
# ----------------------------------------------------------------------------

stats = _header(customer, content)
freshness = Q.output_freshness_seconds(get_con(), OUTPUT_PATH)

c1, c2, c3, c4, c5, c6 = st.columns(6)
c1.metric("Concurrent viewers", f"{stats['concurrent_viewers']:,}")
c2.metric("Avg rebuffer", f"{stats['avg_rebuffer_ratio'] * 100:.2f}%",
          help="Industry red line is 1%.")
# Honest p95: can exceed 100% when stalls span window boundaries.
c3.metric("p95 rebuffer", f"{stats['p95_rebuffer_ratio'] * 100:.1f}%",
          help="Values above 100% mean stalls spanned the 10-second window boundary.")
c4.metric("P2P offload", f"{stats['p2p_offload_ratio'] * 100:.1f}%",
          help="Bytes served by peers vs origin. Higher is better for Hive.")
c5.metric("Rebuffer-free", f"{stats['rebuffer_free_pct'] * 100:.0f}%",
          help="% of viewers in the latest window with zero buffering events.")
if freshness is None:
    c6.metric("Freshness", "—")
elif freshness < 60:
    c6.metric("Freshness", f"{freshness:.0f}s", delta="healthy", delta_color="off")
elif freshness < 120:
    c6.metric("Freshness", f"{freshness:.0f}s", delta="watch")
else:
    c6.metric("Freshness", f"{freshness:.0f}s", delta="stale", delta_color="inverse")

st.divider()

# ----------------------------------------------------------------------------
# Row 1: buffering by minute + bytes-by-quality (stacked source/p2p)
# ----------------------------------------------------------------------------

left, right = st.columns(2)

with left:
    st.subheader("Buffering Time by Minute")
    df = _buffering_line(customer, content)
    if df.empty:
        st.info("No buffering data yet.")
    else:
        st.line_chart(df, x="event_ts", y="buffering_time_seconds", height=320)

with right:
    st.subheader("Consumed Bytes by Quality")
    df = _bytes_by_quality(customer, content)
    if df.empty:
        st.info("No quality data yet.")
    else:
        # Stacked source vs P2P per quality. Streamlit's native bar_chart
        # stacks columns automatically when you pass multiple y-series.
        chart_df = df.set_index("quality")[["source_bytes", "p2p_bytes"]]
        st.bar_chart(chart_df, height=320, stack=True)

# ----------------------------------------------------------------------------
# Row 2: rebuffer ratio over time + bytes over time
# ----------------------------------------------------------------------------

left2, right2 = st.columns(2)

with left2:
    st.subheader("Rebuffer Ratio Over Time — avg vs p95")
    df = _rebuffer_line(customer, content)
    if df.empty:
        st.info("No rebuffer data yet.")
    else:
        st.line_chart(
            df, x="event_ts",
            y=["avg_rebuffer_ratio", "p95_rebuffer_ratio"],
            height=320,
        )
        st.caption(
            "Industry red line is 1% (0.01). avg can look healthy while p95 "
            "is in fire territory — both are surfaced honestly here."
        )

with right2:
    st.subheader("Bytes Delivered: Source vs P2P (per minute)")
    df = _bytes_over_time(customer, content)
    if df.empty:
        st.info("No traffic data yet.")
    else:
        chart_df = df.set_index("event_ts")[["source_mb", "p2p_mb"]]
        st.bar_chart(chart_df, height=320, stack=True)

st.divider()

# ----------------------------------------------------------------------------
# Row 3: viewers-by-quality (latest window)
# ----------------------------------------------------------------------------

st.subheader("Viewers by Quality (latest window)")
df = _viewers_by_quality(customer, content)
if df.empty:
    st.info("No viewer-by-quality data yet.")
else:
    chart_df = df.set_index("quality")["viewers"]
    st.bar_chart(chart_df, height=240)

st.divider()

# ----------------------------------------------------------------------------
# Row 4: worst sessions table (top 50, scrollable)
# ----------------------------------------------------------------------------

st.subheader("Worst Viewer Sessions")
st.caption(
    "Per-viewer roll-up across all windows in scope. Highest buffering "
    "seconds first. Top 50."
)

df = _worst_sessions(customer, content)
if df.empty:
    st.info("No session data yet.")
else:
    st.dataframe(
        df,
        use_container_width=True,
        hide_index=True,
        column_config={
            "buffering_events":  st.column_config.NumberColumn(format="%d"),
            "buffering_seconds": st.column_config.NumberColumn(format="%.3f"),
            "received_mb":       st.column_config.NumberColumn(format="%.4f"),
            "p2p_ratio":         st.column_config.NumberColumn(
                format="%.4f",
                help="p2p_bytes / (source_bytes + p2p_bytes). Higher is better.",
            ),
        },
    )

st.divider()
st.caption(
    "Built on Spark (write) + DuckDB (read) + Delta (storage). "
    "Production read-path replaces DuckDB with Databricks SQL Warehouse for concurrency — "
    "the dashboard code stays the same. See docs/01-architecture.md §4.2."
)
