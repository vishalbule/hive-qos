# 01 — Architecture

## 1. Problem Statement

Hive Streaming delivers enterprise webcasts to millions of concurrent viewers. Each viewer's HLS.js player emits telemetry — current video quality, buffering events, and the traffic split between origin (source) and peer-to-peer (P2P) — which must be turned into per-viewer and per-event **Quality of Service (QoS)** metrics in near real time.

The assignment has two parts:

1. **Task 1 — Data processing & analytics.** A scalable pipeline that ingests telemetry and produces buffering and quality KPIs, plus a dashboard.
2. **Task 2 — Data collection.** A library that captures telemetry from the hls.js player and ships it downstream.

This document covers the design for both, the trade-offs, and what is explicitly out of scope.

### 1.1 Scale targets and SLOs

The local laptop implementation is sized for development, but the architecture is designed against the following **production targets**. These numbers drive every sizing decision in the rest of the document.

| Dimension | Target | Source |
|---|---|---|
| Concurrent viewers | **100,000** | Conservative slice of Hive's "millions of concurrent viewers" statement |
| Ingest event rate | **~10,000 events/sec sustained** | 100k viewers × one Silver row per 10s window |
| Peak burst | **3× sustained (30k events/sec)** | Webcast start spikes when all viewers join within ~60s |
| End-to-end latency SLO | **30–60 seconds** (player event → dashboard) | Aligned with "near real time" in the assignment |
| Streaming trigger interval | **10 seconds** | One micro-batch per Silver window |
| Watermark | **2 minutes** | Tolerance for mobile/flaky-network late arrivals |
| Data retention | Bronze 7 days, Silver 90 days, Gold 2 years | Bronze sized for full pipeline replay |

The single-node laptop stack handles these numbers only at demo scale (hundreds of events/sec). The mapping to the production target is documented in Section 9 (Local → Production Scaling).

---

## 2. What the Sample Data Tells Us

Before designing anything, I inspected the supplied Delta Lake snapshot. The takeaways anchor every decision below.

```text
customerId           string                      -- tenant
contentId            string                      -- the webcast/VOD
clientId             string                      -- a single viewer's player instance
eventDate            date                        (partition key)
timestampInfo        struct
 ├─ server           long                        -- ms epoch, set by backend on ingest
 └─ agent            long                        -- ms epoch, set by the browser plugin
player               struct
 ├─ bufferings       int                         -- # of buffering events in this window
 └─ bufferingTime    int                         -- cumulative buffering duration in ms
totalDistribution    struct
 ├─ sourceTraffic    struct(requests, responses, requestedData, receivedData)
 └─ p2pTraffic       struct(requests, responses, requestedData, receivedData)
qualityDistribution  map<string, struct(sourceTraffic, p2pTraffic)>  -- key e.g. "720p", "1080p"
```

By looking closely at the provided data file, we can see how the system works before data reaches us: the browser plugin sends raw event data to an ingest service. That service passes the data to a streaming job that groups it by viewer and time window, then saves it into a Delta table. The sample data given to me is **the result of that first grouping step** — it is exactly what Hive's current system creates. My pipeline starts from this point forward.

This means the raw events from the browser library and the grouped rows in the sample data are **two completely different shapes at different stages of the pipeline**. Joining them together requires an extra grouping stage. Following the project rules, this Stage 1 grouping step is left out of our coding task.

**Key conclusion:** The supplied shape is **already Silver**. Hive's existing backend handles the raw → aggregated step today. My pipeline begins at this shape and computes business KPIs from it.

---

## 3. Assumptions & Out of Scope

I deliberately limit Stage 1 to keep the submission small and defensible. The following are **designed but not implemented**:

### 3.1 Stage 1 — Stateful streaming aggregation (Bronze → Silver)

The Silver dataset is the fixed input my pipeline consumes — the handoff point between data collection and analytics. All KPIs, dashboards, and tests are built on top of this Silver shape.

The upstream job that converts raw events into Silver needs a design discussion with Hive to confirm the exact aggregation rules. Since that is an architectural topic rather than a coding task, I did not implement Stage 1. The analytics layer is built directly on the supplied Silver sample.

### 3.2 Network-layer telemetry in the collector

The Silver data includes network metrics — CDN vs. P2P request counts, response counts, and bytes — which are central to Hive's P2P offload KPI. The v1 collector does not emit these; closing this gap is a design discussion.

### 3.3 Production storage engine migration (DuckDB → Databricks SQL)

The dashboard queries a SQL view, so switching the underlying engine is a configuration change rather than a code change.

### 3.4 Production enterprise infrastructure

Schema Registry, DLQ, Auth, Multi-Region Replication, Backpressure. These foundational data-platform components are essential for a hardened enterprise production environment but are intentionally excluded from the local workstation implementation.

### 3.5 PII handling and GDPR compliance

The `clientId` field identifies a single viewer. In an enterprise webcast, the customer usually knows which employee sits behind each `clientId` — they can join it back to a real person on their side. That makes it personal data, and it needs to be treated that way.

For a real production rollout, a few things would have to be in place:

Hash the clientId on the way in, using a salt that's unique per customer, so the raw identifier never lands in storage.

Set clear retention rules that match GDPR's storage-limitation principle — data shouldn't sit around longer than there's a reason to keep it.

Support deletion requests. If a viewer asks to be erased, the delete has to flow all the way through Bronze, Silver, and Gold. Delta `DELETE` handles this cleanly.

Lock down access to the Gold tables with something like `Unity Catalog`, so only the right people can query viewer-level data.

---

## 4. Architectural Pattern — Light Kappa / Lakehouse

This design is not a classic Lambda architecture, and it is not a pure Kappa architecture either. It is a unified batch-and-streaming pipeline — sometimes called **"Light Kappa"**, or in modern Databricks vocabulary, a **Lakehouse**. It has three main properties:

1. **One codebase, two entry points.** All the KPI logic lives in a single file (`processor/common/transforms.py`). Both the batch job (`processor/batch/job.py`) and the streaming job (`processor/streaming/job.py`) call the same functions. This also means the unit tests cover both paths at once, because they test the shared layer.
2. **Same storage, same schema.** Both jobs write to the same three Gold Delta tables. The dashboards downstream do not need to know or care which job produced a given row.
3. **Medallion layering, independent of the streaming pattern.** The data flows through three layers: **Bronze** (raw events), **Silver** (cleaned and pre-aggregated per window — the shape of the supplied sample), and **Gold** (business-ready KPIs).

---

## 5. Architecture

The full architecture diagram lives in **[02-Architecture-Diagram.md](./02-Architecture-Diagram.md)**.

### 5.1 Why these components

| Layer | Choice | Why this choice |
|---|---|---|
| Collector | TypeScript, observing hls.js | Plugs into Hive's existing test page with a single line of code, without forking or modifying hls.js. |
| Ingest API | FastAPI (Python) | Same language as the processor — one stack to debug, one set of Pydantic schemas shared between API and pipeline. |
| Message bus | Redpanda (Kafka-compatible) | Kafka API is the production standard. Redpanda is wire-compatible and runs as a single binary — no JVM, no ZooKeeper. Swaps to managed Kafka (MSK / Confluent Cloud) in production with no code change. |
| Compute (write side) | PySpark in local mode | The same code runs unchanged on Databricks in production — no rewrite needed when moving from laptop to cluster. |
| Storage | Delta Lake on the local filesystem | Gives ACID transactions, time travel, and schema evolution out of the box. Hive already uses Delta, so the format is familiar. |
| Compute (read side) | DuckDB | Provides sub-second queries over Parquet and Delta for the dashboard, with no infrastructure to manage. |
| Dashboard | Streamlit | A pure-Python dashboard that reuses the same transform layer as the pipeline, making ad-hoc views easy to build. |
| Container | Docker Compose | A single `docker compose up` command brings up the whole stack on a laptop. |

### 5.2 KPIs computed (Gold layer)

All KPIs are defined in a single file, `processor/common/transforms.py`, and are computed in exactly the same way by both the batch and the streaming jobs.

- **Rebuffer ratio** — share of total playback time the viewer spent waiting for the video to buffer. Calculated as `sum(bufferingTime) / sum(playback_window_ms)`. Primary buffering KPI.
- **Bufferings per minute** — how often a viewer experiences a stall, on average. Calculated as `sum(bufferings) / minutes_watched`. Captures frequency where rebuffer ratio captures severity.
- **P2P offload ratio** — share of bytes delivered through P2P rather than the origin CDN. Calculated as `p2p.receivedData / (source.receivedData + p2p.receivedData)`. Hive's headline commercial KPI.
- **Quality mix** — share of bytes the viewer consumed at each video rendition (720p vs. 1080p, etc.). Indicates whether viewers are getting the quality the network can support.

KPIs are aggregated at three levels:

- **By viewer (`clientId`)** — to find individual viewers experiencing poor QoS.
- **By content (`contentId`)** — to find events where the stream itself is degrading.
- **By quality (720p, 1080p, etc.)** — to find renditions that are underperforming.

### 5.3 Partitioning and table maintenance

- **All three layers partition by `eventDate`.** This matches the partition column already present in the supplied Silver sample.
- **Target Delta file size: 128 MB.** Tuned via `delta.targetFileSize`. Aligns with both Spark's preferred split size and the small-files problem on object stores.
- **OPTIMIZE** runs nightly on Silver and Gold to compact small files written by the 10-second streaming trigger.
- **Z-ORDER** on Gold tables by `clientId` (viewer-level table) or `contentId` (event-level table) — the columns the dashboard filters on.
- **VACUUM** with 7-day retention — gives time-travel headroom without bloating storage.

### 5.4 Streaming / batch boundary

Both jobs target the same Gold Delta tables. To avoid concurrent writers conflicting on the same Delta partition, ownership of partitions is **split by `eventDate`** using **Pattern A — time-based ownership**:

| Partition range | Owner | Write mode | Cadence |
|---|---|---|---|
| `eventDate = today` | Streaming job | Delta `MERGE` via `foreachBatch` | Continuous, 10-second trigger |
| `eventDate < today` | Batch job | Partition overwrite (`replaceWhere`) | Nightly, plus on-demand backfills |

**Why this pattern.** It maps cleanly to the `eventDate` partition column already present in Silver, has no concurrent-writer concerns by construction, and is the easiest to operate. Alternatives (single-writer with batch-as-repair; concurrent writers with disjoint predicates) were considered and recorded in [03-Decisions.md](./03-Decisions.md) (ADR-002). 

**The handoff.** At UTC midnight, `today` becomes `yesterday` and ownership transfers from streaming to batch. The 2-minute watermark means within ~2 minutes of the day boundary the streaming job stops emitting writes for the closed partition. The nightly batch run picks up the closed partition, reads it from Silver, and **overwrites** the Gold rows produced by streaming. This deliberate overwrite is the recovery mechanism: any data lost or duplicated by streaming during the day is corrected by batch at night, because batch reads the full, watermark-flushed Silver state.

**Why batch overwrites rather than appends.** Each batch run is idempotent: rerunning the job for any `eventDate` produces the same Gold output. This is achieved with Delta's `replaceWhere`:

```python
(gold_df
    .write
    .format("delta")
    .mode("overwrite")
    .option("replaceWhere", f"eventDate = '{target_date}'")
    .save(gold_path))
```

Backfills, bug-fix reruns, and disaster recovery all use the same path — there's no "special" code for exception cases.

**Local laptop scope.** In the demo on the laptop, only the batch job writes Gold; the streaming job stops at Bronze. The boundary above describes the **production deployment**. The Gold-writing code is shared (`processor/common/transforms.py`), so promoting the streaming job from "writes Bronze" to "writes Gold for today" is a configuration change, not a code rewrite.

---

## 6. Restartability and Operations

The pipeline is designed so that any job can be safely rerun without producing duplicate or corrupted data. This is essential for a monitoring system, where partial failures and restarts are routine.

- **Streaming job.** Spark Structured Streaming writes checkpoints to the filesystem (`data/_checkpoints/streaming/`), so if the job crashes it resumes from exactly where it left off — no events lost, none reprocessed. Writes into the Gold Delta tables use the `MERGE` operation via `foreachBatch`, which guarantees exactly-once semantics.
- **Batch job.** Each run overwrites a specific `eventDate` partition using `replaceWhere` rather than appending. Rerunning the job for any given day produces an identical Gold output, so backfills and recoveries are safe to repeat.
- **Schema evolution.** New fields can be added to Bronze without breaking the pipeline — Delta's `mergeSchema` option handles this automatically. The Silver and Gold contracts are stricter and are pinned in place by unit tests, so any unintended schema change fails the build before it reaches production.
- **Recovery.** Bronze is the system of record. If a Gold table is ever lost or corrupted, it can be rebuilt by rerunning the batch job against Silver. In the full end-to-end design, the entire pipeline can be reconstructed from Bronze by replaying it through Stages 1 and 2.

Operational details — start/stop, checkpoint locations, backfill commands — live in **[04-Runbook.md](./04-Runbook.md)**.

---

## 7. Testing

The pipeline is covered by three test suites, one for each layer that has its own logic.

- **`processor/tests/test_transforms.py`** — unit tests for every KPI, run against small in-memory DataFrames. Because the batch and streaming jobs both call the same shared transform layer, these tests cover both execution paths at once.
- **`processor/tests/test_queries.py`** — tests every SQL query the dashboard issues against a known fixture. Catches silent breakage when a query is edited or a column is renamed in the Gold layer.
- **`collector/__tests__/`** — Jest tests for the TypeScript collector, covering the event-shaping logic and the buffering state machine (transitions between *playing*, *buffering*, and *recovered*).

---

## 8. Task 2 — Collector Design (Summary)

The collector is a small TypeScript library that attaches to an existing hls.js instance without modifying it. Integration is a single line of code:

```ts
import Hls from 'hls.js';
import { attachCollector } from '@hive/qos-collector';

const hls = new Hls();
attachCollector(hls, { endpoint: '/ingest', sessionId, clientId });
```

Once attached, the collector subscribes to the relevant hls.js events — for example `LEVEL_SWITCHED` (quality change), `BUFFER_APPENDING` and `BUFFER_STALLED_ERROR` (buffering state transitions), and `FRAG_LOADED` (per-fragment network statistics).

Each captured event is normalised into a common envelope before being sent to the ingest endpoint:

```json
{
  "type": "quality_change" | "buffer_start" | "buffer_end" | "heartbeat",
  "ts": 1763032023146,
  "clientId": "…",
  "sessionId": "…",
  "contentId": "…",
  "payload": {
    "level": "720p",
    "bitrate": 2400000
  }
}
```

The envelope is deliberately simple: a small set of well-known event types, a millisecond-precision timestamp, the three identifiers needed to attribute the event to a viewer and a stream, and a payload object that carries the event-specific detail. Events are batched in the browser and sent to `/ingest` over HTTP, with a `sendBeacon` fallback on page unload so the last buffering event is not lost when the viewer closes the tab.

---

## 9. Local → Production Scaling

Every component in the local stack has a managed equivalent that takes over without changing the transform layer:

| Local | Production | What changes |
|---|---|---|
| Redpanda (single node) | Managed Kafka — MSK, Confluent Cloud, or Redpanda Cloud | Connection string only |
| PySpark local | Databricks (or EMR / Dataproc) | Cluster config; same Python code |
| Delta on local FS | Delta on S3 / ADLS / GCS | Storage path; same Delta protocol |
| DuckDB | Databricks SQL / ClickHouse / Trino | Connection string in the dashboard |
| Streamlit | Streamlit Cloud or any container host | Deployment target |
| Docker Compose | Kubernetes / managed services | Orchestration platform |

The transform layer (`processor/common/transforms.py`), the KPI definitions, the Delta table schemas, and the dashboard SQL queries are unchanged across this migration.

---

## 10. Summary

The pipeline is a single PySpark codebase with two entry points — batch and streaming — sharing one transform layer. Data flows through three medallion layers (Bronze, Silver, Gold) and is served to a Streamlit dashboard via DuckDB.

The supplied sample is treated as the Silver layer — the exact shape Hive's existing backend produces today — so the pipeline picks up from there and computes business-ready QoS KPIs on top. The collector library captures everything the public hls.js API exposes; the CDN-vs-P2P attribution gap is acknowledged openly rather than faked.

The same design scales to production by swapping local components for their managed equivalents without any change to the transform layer.
