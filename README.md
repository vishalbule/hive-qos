# Hive Streaming — Viewer QoS pipeline

Data Engineer assignment. Streams viewer telemetry from `hls.js`-powered browser players, lands it in Delta Lake, surfaces QoS metrics in a Streamlit dashboard.

## Start here (in this order)

1. **[`docs/01-Architecture.md`](docs/01-Architecture.md)** — design document.
2. `make up` — boot the core stack (Redpanda + ingest + processor + Streamlit dashboard). Builds images on first run.
3. `make smoke` — confirm one event flows end-to-end (Browser collector → API → Kafka → Bronze Delta).
4. `make batch` — run the batch job over the supplied sample in `data/silver/` to populate the Gold tables the dashboard reads.
5. Open **http://localhost:8501** — the QoS dashboard.

> The supplied parquet sample from Hive ships with this repo, already in place under `data/silver/`. No data setup is needed — `make batch` reads it directly.

## What runs by default

| Service               | Port      | Purpose                                         |
|---                    |---        |-------------------------------------------      |
| Streamlit dashboard   | `:8501`   | The QoS analyst view (the assignment dashboard) |
| Redpanda Kafka broker | `:9092`   | Event bus between ingest and streaming job      |
| Redpanda console      | `:8080`   | Kafka topic browser                             |
| Ingest API            | `:8000`   | Receives events from the collector              |
| Streaming processor   | (no port) | Spark Structured Streaming → Delta              |
| Spark UI              | `:4040`   | Visible while a Spark job is running            |


## Project layout

```
hive-qos/
├── docker-compose.yml           orchestrates the stack
├── Makefile                     common operations
├── docs/
│   └── 01-Architecture.md       ← the design document (also 02/03/04)
├── collector/                   Task 2 TypeScript hls.js library
│   ├── src/index.ts             HiveCollector class
│   ├── public/index.html        hls.js test page using Hive's stream URL
│   └── tests/sample-output.json captured session events for reference
├── processor/                   Task 1 Python
│   ├── common/transforms.py     THE shared logic (batch == streaming)
│   ├── batch/job.py             reads Silver parquet → writes Gold Delta
│   ├── streaming/job.py         reads Kafka → lands Bronze Delta (one row per event)
│   ├── ingest/api.py            FastAPI receiving collector events → Kafka
│   ├── dashboard/               Streamlit + DuckDB analyst dashboard
│   └── tests/                   26 unit tests, all green
├── infra/
│   ├── docker/                  Dockerfile for the processor image
└── data/                        medallion layout
    ├── bronze/                  streaming job lands raw collector events here
    ├── silver/                  supplied parquet sample lives here (pre-aggregated)
    └── gold/                    business KPI tables (qos_by_viewer/content/quality)
```


### The single source of truth

The most important file in the project is `processor/common/transforms.py`. Both the batch entry point and the streaming wrapper call its functions with identical arguments, so the formula for every KPI — `rebuffer_ratio`, `bufferings_per_minute`, `p2p_offload_ratio`, and the rest — exists in exactly one place.

Two test suites pin that contract:

- `processor/tests/test_transforms.py` ´- 14 unit tests covering every KPI computation.
- `processor/tests/test_queries.py` - 12 tests covering every SQL query the dashboard issues.

## Storage layout (medallion pattern)

| Layer | Location | What it contains |
|---|---|---|
| **Bronze** | `data/bronze/` | Raw collector events landed verbatim from Kafka, partitioned by `eventDate`. Replayable indefinitely. |
| **Silver** | `data/silver/` | Pre-aggregated rows, one per `(viewer, 10-second window)`. This matches the shape Hive's existing backend produces today. The supplied Parquet sample lives here. |
| **Gold** | `data/gold/` | Business-ready KPI tables  `qos_by_viewer`, `qos_by_content`, and `qos_by_quality`  read by the dashboard. |

### Compute and runtime

- **Write path** — PySpark in local mode. The same code runs unchanged on Databricks in production.
- **Read path** — DuckDB queries against the Gold layer for sub-second dashboard response times. In production this swaps to  Databricks SQL without any change to the dashboard code.

### Architectural pattern

**Light Kappa / Lakehouse.** Batch and streaming share a single transform layer (`processor/common/transforms.py`), so neither path can compute a KPI the other does not. See `docs/01-Architecture.md` for the full design.

### Restartability

Spark Structured Streaming checkpoints to the filesystem; writes to Gold use Delta `MERGE` for exactly-once semantics. Batch runs are idempotent per `eventDate` partition.

### Observability
Out os scope 

### Task 2
The collector (Task 2) is a TypeScript library that integrates with Hive's supplied hls.js test page by adding a single line of code. It observes the player without modifying it. Captured events are serialised as fine-grained JSON and sent to the ingest API, which forwards them to Kafka.

The Stage 1 streaming aggregation (Bronze to Silver) that would close the loop end-to-end with the collector is documented in §3.1 of this architecture as out of scope. The batch path (Silver to Gold, based on Hive's supplied sample) is fully implemented and is what populates the dashboard today.