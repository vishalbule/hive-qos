# 03 — Architectural Decisions (ADRs)

This document records the five most consequential design choices in the pipeline, in lightweight ADR format. Each entry describes what was decided, what alternatives were considered, and why the chosen option won.

---

## ADR-001 — Treat the supplied sample as the Silver layer, not as raw events

**Status:** Accepted
**Context.** The assignment's sample data has aggregated columns (`bufferings`, `bufferingTime`, `totalDistribution.sourceTraffic.requests`, `qualityDistribution` map). These are clearly windowed roll-ups, not raw player events. We had to decide whether to treat the sample as Bronze (raw) and build a Stage 1 aggregator, or as Silver (already aggregated) and build only the Gold layer on top.

**Decision.** Treat the supplied sample as **already Silver**. Build Bronze → Silver as a design discussion only; build Silver → Gold as production code.

**Alternatives considered.**
- *Build Stage 1 using synthetic raw events. Rejected: I can only define the aggregation rules by talking with Hive's engineering team. Building it on our own risks not matching how their backend works .
- *Skip Bronze and Silver entirely; just compute KPIs on the sample.* Rejected: would not match Hive's actual data flow and would offer no path to production.

**Consequences.** The submission is smaller and more focused. The collector and the pipeline are deliberately disconnected at the implementation level — connected on paper via Stage 1 — which is honest and matches reality.

---

## ADR-002 — Time-based partition ownership between streaming and batch

**Status:** Accepted
**Context.** Both the streaming job and the batch job target the same three Gold Delta tables. Without a rule, they would race on the same Delta partitions and trigger `ConcurrentAppendException` or — worse — silently corrupt data.

**Decision.** Split ownership by `eventDate`:
- Streaming owns `eventDate = today` (continuous, 10-second trigger, `MERGE` via `foreachBatch`).
- Batch owns `eventDate < today` (nightly + on-demand, partition overwrite via `replaceWhere`).

Handoff happens at UTC midnight: yesterday's partition is recomputed end-to-end by the nightly batch, which deliberately overwrites streaming's output. This makes batch the **authoritative recovery path** for any data lost or duplicated by streaming during the day.

**Consequences.** No race conditions by construction. Backfills, bug-fix reruns, and recovery all use the same code path (`replaceWhere`). Section 5.4 of [01-Architecture.md](./01-Architecture.md) documents the boundary in detail.

---

## ADR-003 — Redpanda over Apache Kafka for the local message bus

**Status:** Accepted
**Context.** The pipeline needs a Kafka-compatible message bus that runs on a laptop without complicated setup, but that maps 1:1 to a production deployment.

**Decision.** Use **Redpanda** locally, with the contract that production swaps to managed Kafka (MSK, Confluent Cloud, or Redpanda Cloud) with no code change.

**Alternatives considered.**
- *Apache Kafka via Docker.* Rejected: requires JVM, ZooKeeper (or KRaft setup), 2–3 GB of RAM. Slow startup; brittle on a laptop.
- *Skip the message bus; have FastAPI write directly to Delta.* Rejected: loses the replay buffer that absorbs ingest spikes and enables Bronze rebuild from scratch.
- *RabbitMQ / NATS.* Rejected: not Kafka-protocol-compatible; would require rewriting the consumer when promoted to a Kafka-native production environment.

**Consequences.** `docker compose up` brings up the bus in under 5 seconds. The consumer code uses standard Kafka client APIs, so promotion to managed Kafka is a connection-string change.

---

## ADR-004 — Single shared transform layer for batch and streaming

**Status:** Accepted
**Context.** A Lakehouse pipeline that supports both real-time streaming and historical batch processing risks accumulating two parallel codebases — one for each execution mode — that drift apart over time and double the maintenance burden.

**Decision.** All KPI logic lives in **one Python file**: `processor/common/transforms.py`. Both `processor/batch/job.py` and `processor/streaming/job.py` import and call the same functions. Each function takes a Spark `DataFrame` and returns a Spark `DataFrame` — execution-mode-agnostic, because Spark's DataFrame API behaves identically in batch and streaming.

**Alternatives considered.**
- *Separate batch and streaming codebases.* Rejected: doubles the surface area to test and maintain; introduces silent divergence in KPI definitions over time.
- *Compute KPIs in SQL views over Gold.* Rejected: pushes business logic into the dashboard layer, where it's harder to test and version.

**Consequences.** A single `pytest` suite (`test_transforms.py`) exercises both execution paths. Adding a third execution path (e.g., a Trino-based ad-hoc query layer) would require no new tests of the KPI logic. A bug fix in a KPI formula propagates to both batch and streaming in one commit.

---

## ADR-005 — DuckDB for the dashboard read path

**Status:** Accepted
**Context.** The Streamlit dashboard needs sub-second query response over Delta tables that contain hundreds of thousands of rows, without standing up a separate query engine (Spark SQL, Trino, ClickHouse, Databricks SQL Warehouse).

**Decision.** Use **DuckDB** in-process for local reads. The dashboard queries Delta tables through DuckDB's `delta_scan()`. Production swaps to Databricks SQL or an equivalent managed analytical engine — the dashboard's SQL queries don't change.

**Alternatives considered.**
- *Direct Spark SQL queries from the dashboard.* Rejected: 10+ second startup time per Streamlit reload; wrong tool for interactive queries.
- *Pre-materialise dashboard data into a CSV / SQLite.* Rejected: breaks the "Delta is the source of truth" contract; risks stale dashboards.
- *Trino / Presto locally.* Rejected: heavyweight for laptop scale; no advantage over DuckDB for read-only Delta queries.

**Consequences.** Dashboard queries return in milliseconds even on the laptop. The same SQL works against Databricks SQL in production with only a connection-string change. The dashboard layer never touches Spark, keeping it independent of streaming-job lifecycle.

---

## How to add a new ADR

Each ADR is short — context, decision, alternatives considered, consequences. Number them in chronological order. Don't edit accepted ADRs in place; if a decision is revisited, write a new ADR that supersedes the old one and mark the old one **Status: Superseded by ADR-XXX**.
