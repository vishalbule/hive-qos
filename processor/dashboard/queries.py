"""
DuckDB query layer for the Streamlit QoS dashboard.

Each function takes a DuckDB connection plus optional filters and returns a
pandas DataFrame. Keeping queries here (instead of inline in app.py) means:

  1. They are unit-testable — tests run the queries against a fixture parquet
     directory and assert on the rows returned.
  2. The Streamlit app stays a thin view layer, focused on layout and caching.
  3. When we cut over to ClickHouse or Databricks SQL Warehouse in production,
     only this file changes —the dashboard code is identical. Same separation as 
     transforms.py for the write path.

Conventions:
  - Every function takes (con, output_path, **filters) and returns a DataFrame.
  - SQL uses read_parquet() with hive_partitioning=1 so it picks up the
     eventDate= partition layout Spark writes (customerId remains a regular
     column and is still filterable in WHERE clauses).
  - Filters default to None = "no filter". The Streamlit app passes selected
     values from the sidebar dropdowns.
"""

from __future__ import annotations

from typing import Optional

import duckdb
import pandas as pd


def _table(output_path: str, name: str) -> str:
    """Return the parquet glob for a given output table."""
    return f"'{output_path}/{name}/**/*.parquet'"


def _where(customer: Optional[str], content: Optional[str]) -> str:
    """Build a SQL WHERE fragment from optional dropdown selections."""
    clauses = []
    if customer:
        clauses.append(f"customerId = '{customer}'")
    if content:
        clauses.append(f"contentId = '{content}'")
    return ("WHERE " + " AND ".join(clauses)) if clauses else ""


# ----------------------------------------------------------------------------
# Header tiles — four numbers that summarise the entire event.
# ----------------------------------------------------------------------------

def header_stats(
    con: duckdb.DuckDBPyConnection,
    output_path: str,
    customer: Optional[str] = None,
    content: Optional[str] = None,
) -> dict:
    """Latest-window snapshot: concurrent viewers, avg rebuffer, p95 rebuffer,
    P2P offload. Returns a dict because Streamlit st.metric() takes scalars."""
    sql = f"""
        WITH ranked AS (
          SELECT *,
                 row_number() OVER (
                   PARTITION BY customerId, contentId
                   ORDER BY window_start DESC
                 ) AS rn
          FROM read_parquet({_table(output_path, 'qos_by_content')}, hive_partitioning=1)
          {_where(customer, content)}
        ),
        latest AS (SELECT * FROM ranked WHERE rn = 1)
        SELECT
          SUM(concurrent_viewers)                  AS concurrent_viewers,
          AVG(avg_rebuffer_ratio)                  AS avg_rebuffer_ratio,
          MAX(p95_rebuffer_ratio)                  AS p95_rebuffer_ratio,
          AVG(p2p_offload_ratio_event_wide)        AS p2p_offload_ratio,
          -- Sum-weighted rather than averaged so the rebuffer-free pct
          -- is correct when filters span multiple (customer, content) groups.
          CASE WHEN SUM(concurrent_viewers) > 0
            THEN SUM(rebuffer_free_viewers) * 1.0 / SUM(concurrent_viewers)
            ELSE 0
          END                                      AS rebuffer_free_pct,
          MAX(window_end)                          AS latest_window_end
        FROM latest
    """
    row = con.execute(sql).fetchone()
    if row is None or row[0] is None:
        return {
            "concurrent_viewers": 0,
            "avg_rebuffer_ratio": 0.0,
            "p95_rebuffer_ratio": 0.0,
            "p2p_offload_ratio": 0.0,
            "rebuffer_free_pct": 0.0,
            "latest_window_end": None,
        }
    return {
        "concurrent_viewers": int(row[0] or 0),
        "avg_rebuffer_ratio": float(row[1] or 0.0),
        "p95_rebuffer_ratio": float(row[2] or 0.0),
        "p2p_offload_ratio": float(row[3] or 0.0),
        "rebuffer_free_pct": float(row[4] or 0.0),
        "latest_window_end": row[5],
    }


# ----------------------------------------------------------------------------
# Time-series panels.
# ----------------------------------------------------------------------------

def buffering_time_by_minute(
    con: duckdb.DuckDBPyConnection,
    output_path: str,
    customer: Optional[str] = None,
    content: Optional[str] = None,
) -> pd.DataFrame:
    """Total buffering seconds aggregated per minute across all viewers.
    Matches the 'Buffering Time by Minute' panel from the reference dashboard."""
    sql = f"""
        SELECT
          time_bucket(INTERVAL 1 MINUTE, window_start) AS event_ts,
          SUM(buffering_time_ms) / 1000.0             AS buffering_time_seconds
        FROM read_parquet({_table(output_path, 'qos_by_viewer')}, hive_partitioning=1)
        {_where(customer, content)}
        GROUP BY 1
        ORDER BY 1
    """
    return con.execute(sql).df()


def rebuffer_ratio_over_time(
    con: duckdb.DuckDBPyConnection,
    output_path: str,
    customer: Optional[str] = None,
    content: Optional[str] = None,
) -> pd.DataFrame:
    """avg and p95 rebuffer ratio per 10-second window. Shows the long tail —
    the avg can look fine while p95 is in fire territory."""
    sql = f"""
        SELECT
          window_start AS event_ts,
          avg_rebuffer_ratio,
          p95_rebuffer_ratio
        FROM read_parquet({_table(output_path, 'qos_by_content')}, hive_partitioning=1)
        {_where(customer, content)}
        ORDER BY window_start
    """
    return con.execute(sql).df()


def bytes_over_time_split(
    con: duckdb.DuckDBPyConnection,
    output_path: str,
    customer: Optional[str] = None,
    content: Optional[str] = None,
) -> pd.DataFrame:
    """Bytes delivered per minute, split between source (origin) and P2P.
    Shows how P2P offload evolves as the viewing swarm grows."""
    sql = f"""
        SELECT
          time_bucket(INTERVAL 1 MINUTE, window_start) AS event_ts,
          SUM(source_bytes) / 1024.0 / 1024.0          AS source_mb,
          SUM(p2p_bytes)    / 1024.0 / 1024.0          AS p2p_mb
        FROM read_parquet({_table(output_path, 'qos_by_viewer')}, hive_partitioning=1)
        {_where(customer, content)}
        GROUP BY 1
        ORDER BY 1
    """
    return con.execute(sql).df()


# ----------------------------------------------------------------------------
# Distributions.
# ----------------------------------------------------------------------------

def bytes_by_quality(
    con: duckdb.DuckDBPyConnection,
    output_path: str,
    customer: Optional[str] = None,
    content: Optional[str] = None,
) -> pd.DataFrame:
    """Total bytes delivered per quality, split source vs P2P, with total.
    Matches the 'Consumed Bytes by Quality' panel from the reference dashboard
    but stacked so the source/P2P split is visible per quality."""
    sql = f"""
        SELECT
          quality,
          SUM(COALESCE(source_bytes, 0))                        AS source_bytes,
          SUM(COALESCE(p2p_bytes, 0))                           AS p2p_bytes,
          SUM(COALESCE(source_bytes, 0) + COALESCE(p2p_bytes, 0)) AS total_bytes
        FROM read_parquet({_table(output_path, 'qos_by_quality')}, hive_partitioning=1)
        {_where(customer, content)}
        GROUP BY quality
        ORDER BY total_bytes DESC
    """
    return con.execute(sql).df()


def viewers_by_quality(
    con: duckdb.DuckDBPyConnection,
    output_path: str,
    customer: Optional[str] = None,
    content: Optional[str] = None,
) -> pd.DataFrame:
    """Latest-window viewer count per quality. Backs the pie chart."""
    sql = f"""
        WITH ranked AS (
          SELECT *,
                 row_number() OVER (
                   PARTITION BY customerId, contentId, quality
                   ORDER BY window_start DESC
                 ) AS rn
          FROM read_parquet({_table(output_path, 'qos_by_quality')}, hive_partitioning=1)
          {_where(customer, content)}
        )
        SELECT quality, SUM(viewers_at_this_quality) AS viewers
        FROM ranked WHERE rn = 1
        GROUP BY quality
        ORDER BY viewers DESC
    """
    return con.execute(sql).df()


# ----------------------------------------------------------------------------
# The "worst sessions" table from the reference screenshot.
#
# A "session" is one (customer, content, client) seen across the entire sample.
# This is a roll-up across all windows for that viewer, so the numbers
# (114 buffering_seconds) line up with the screenshot. In production this
# would be a materialised qos_by_session table written by Spark; on the laptop
# we compute it on the fly because the data fits.
# ----------------------------------------------------------------------------

def worst_viewer_sessions(
    con: duckdb.DuckDBPyConnection,
    output_path: str,
    customer: Optional[str] = None,
    content: Optional[str] = None,
    limit: int = 50,
) -> pd.DataFrame:
    sql = f"""
        SELECT
          customerId AS customer_id,
          contentId  AS content_id,
          clientId   AS client_id,
          SUM(bufferings)                             AS buffering_events,
          ROUND(SUM(buffering_time_ms) / 1000.0, 3)   AS buffering_seconds,
          ROUND(
            SUM(COALESCE(source_bytes,0) + COALESCE(p2p_bytes,0))
            / 1024.0 / 1024.0, 4
          )                                           AS received_mb,
          ROUND(
            CASE
              WHEN SUM(COALESCE(source_bytes,0) + COALESCE(p2p_bytes,0)) > 0
              THEN SUM(p2p_bytes) * 1.0
                   / SUM(COALESCE(source_bytes,0) + COALESCE(p2p_bytes,0))
              ELSE 0
            END, 4
          )                                           AS p2p_ratio
        FROM read_parquet({_table(output_path, 'qos_by_viewer')}, hive_partitioning=1)
        {_where(customer, content)}
        GROUP BY customerId, contentId, clientId
        ORDER BY buffering_seconds DESC
        LIMIT {limit}
    """
    return con.execute(sql).df()


# ----------------------------------------------------------------------------
# Dropdown helpers.
# ----------------------------------------------------------------------------

def list_customers(
    con: duckdb.DuckDBPyConnection, output_path: str,
) -> list[str]:
    sql = f"""
        SELECT DISTINCT customerId
        FROM read_parquet({_table(output_path, 'qos_by_content')}, hive_partitioning=1)
        ORDER BY 1
    """
    return [r[0] for r in con.execute(sql).fetchall()]


def list_contents(
    con: duckdb.DuckDBPyConnection, output_path: str, customer: Optional[str] = None,
) -> list[str]:
    where = f"WHERE customerId = '{customer}'" if customer else ""
    sql = f"""
        SELECT DISTINCT contentId
        FROM read_parquet({_table(output_path, 'qos_by_content')}, hive_partitioning=1)
        {where}
        ORDER BY 1
    """
    return [r[0] for r in con.execute(sql).fetchall()]


def output_freshness_seconds(
    con: duckdb.DuckDBPyConnection, output_path: str,
) -> Optional[float]:
    """Seconds since the most recent window_end. Single-number health indicator
    on the QoS dashboard — no Prometheus needed for one scalar."""
    sql = f"""
        SELECT MAX(window_end) AS latest
        FROM read_parquet({_table(output_path, 'qos_by_content')}, hive_partitioning=1)
    """
    row = con.execute(sql).fetchone()
    if row is None or row[0] is None:
        return None
    import datetime as _dt
    return (_dt.datetime.utcnow() - row[0]).total_seconds()
