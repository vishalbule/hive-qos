# 04 — Runbook

Operational reference for the local Docker Compose stack. For architecture and design rationale, see [01-Architecture.md](./01-Architecture.md).

---

## Prerequisites

- Docker Engine ≥ 24, Docker Compose v2
- Python 3.10+ with `venv` (only needed for running `make test` on the host; not required to run the stack)
- Node.js 18+ and `pnpm` *(optional)* — only needed to run the browser collector test page (Task 2); not required for the pipeline itself
- `jq` *(optional)* — used to pretty-print the `make smoke` response; the command still works without it
- ~4 GB free RAM, ~5 GB free disk
- Ports free on the host: `8000` (ingest), `8080` (Redpanda Console), `8501` (dashboard), `9092` (Kafka), `9644` (Redpanda admin), `5173` (collector test page — only if running the collector)

---

## Quick reference

| Action | Command |
|---|---|
| Start everything | `make up` (alias for `docker compose up -d --build`) |
| Stop everything | `docker compose down` |
| Restart one service | `docker compose restart <service>` |
| Force rebuild after code change | `docker compose build <service> --no-cache && docker compose up -d <service> --force-recreate` |
| Tail logs | `docker compose logs <service> -f` |
| Container status | `docker compose ps` |
| Send a test event | `make smoke` |
| Run tests | `make test` (Python)

---

## Starting the stack

```bash
cd hive-qos
make up          # = docker compose up -d --build (builds images on first run)
```

Expected services after start-up:

| Container | Purpose | Port | Healthy state |
|---|---|---|---|
| `hive-redpanda` | Kafka-compatible bus | `9092`, `9644` | `Up X (healthy)` |
| `hive-topic-bootstrap` | Creates `telemetry-raw` topic | — | `Exited (0)` (one-shot) |
| `hive-ingest` | FastAPI service | `8000` | `Up X` |
| `hive-processor` | PySpark streaming job (Bronze landing) | — | `Up X` |
| `hive-dashboard` | Streamlit | `8501` | `Up X` |
| `hive-redpanda-console` | Kafka topic UI | `8080` | `Up X` |

The `hive-processor` service runs the Kafka → Bronze streaming job as its default command, so the Bronze stream is **already running after `make up`** — there is no separate "start the stream" step. Any event that reaches the `telemetry-raw` topic (via `make smoke` or the browser collector) is landed in `/data/bronze` automatically.

URLs to open after start-up:

- Dashboard: <http://localhost:8501>
- Ingest API docs: <http://localhost:8000/docs>
- Redpanda Console: <http://localhost:8080>

---

## Stopping the stack

```bash
# stop containers but keep volumes (fast restart possible)
docker compose down

# stop and wipe all data (Bronze/Silver/Gold, checkpoints, Kafka logs)
docker compose down -v
```

---

## Verifying end-to-end with a synthetic event

```bash
cd hive-qos
make smoke
```

This sends one synthetic `quality_change` event through the full pipeline. The API responds with HTTP 202 and a body of the form:

```json
{ "accepted": true, "offset": 0 }
```

The `offset` is whatever Kafka assigns (0 on a fresh topic, higher after more events).

To verify the event landed in Kafka:

```bash
docker compose exec redpanda rpk topic consume telemetry-raw --num 1
```

To verify the event landed in Bronze:

```bash
docker compose exec processor ls -la /data/bronze/
```

---

## Feeding real telemetry from the browser collector (Task 2)

`make smoke` sends one synthetic event. To instead drive **real** telemetry from an actual `hls.js` player — exercising the Task 2 collector library end-to-end — run the browser test page.

The collector is a small TypeScript/Vite app and is **not** containerised, so it runs on the host (Node.js 18+ and `pnpm` required):

```bash
cd collector
pnpm install          # first time only
pnpm dev              # serves the test page on http://localhost:5173 and opens it
```

The page loads Hive's HLS test stream in an `hls.js` player wired to the `HiveCollector` library. As the video plays, the collector captures `quality_change` and `buffer_start` / `buffer_end` events and POSTs them in batches to the ingest API at `http://localhost:8000/v1/batch`.

**To generate interesting data:** let the video play, then use Chrome DevTools → Network → throttling (e.g. "Slow 3G") to force quality switches and buffering — exactly the bad-QoS scenario the assignment suggests.

Verify the events flowed into Bronze:

```bash
# events arriving on the Kafka topic
docker compose exec redpanda rpk topic consume telemetry-raw --num 5

# rows landing in the Bronze Delta table
docker compose exec processor ls -la /data/bronze/
```

> **Important — what the collector does and does not change.** The collector feeds the **Bronze** layer via the always-on streaming job. It does **not** update the dashboard. The dashboard reads **Gold**, which is produced by `make batch` over the supplied **Silver** sample. Bronze → Silver (Stage 1) is deliberately out of scope (see ADR-001 in [03-Decisions.md](./03-Decisions.md) and [01-Architecture.md](./01-Architecture.md) §3.1), so collector events land in Bronze for replay/inspection but do not flow through to the dashboard. This separation is by design, not a bug.

---

## Where things live on disk

| Artifact | Path inside container | Path on host (via volume mount) |
|---|---|---|
| Bronze Delta tables | `/data/bronze/` | `./data/bronze/` |
| Silver Delta tables (supplied sample) | `/data/silver/` | `./data/silver/` |
| Gold Delta tables | `/data/gold/` | `./data/gold/` |
| **Streaming checkpoints** | `/data/bronze/_checkpoints/bronze/` | `./data/bronze/_checkpoints/bronze/` |
| Kafka logs | `/var/lib/redpanda/data/` (in Redpanda container) | named Docker volume |
| Configs / env | `./docker-compose.yml`, `./infra/`, `processor/*/job.py` | as named |

**Critical:** never delete `data/bronze/_checkpoints/bronze/` while the job is running — Spark will re-read all data from the beginning when restarted.

---

## Debugging a failing service

### 1. See why it exited

```bash
docker compose ps -a                # shows exited containers too
docker compose logs <service> --tail=100
```

### 2. Common failure patterns

| Symptom | Likely cause | Fix |
|---|---|---|
| `processor` exits with `IndentationError` or `ModuleNotFoundError` | Stale image after code change | `docker compose build processor --no-cache && docker compose up -d processor --force-recreate` |
| `processor` can't connect to Kafka | Redpanda not healthy yet, or `KAFKA_BROKERS` env wrong | Check `docker compose ps redpanda`; verify env in `docker-compose.yml` |
| `ingest` returns 422 on smoke test | JSON malformed (often Makefile escape issue) | Inspect with `make -n smoke`; ensure JSON is on one line in the recipe |
| Dashboard shows empty Gold | Either no events ingested yet, or batch job hasn't run | Run `make batch` to (re)build Gold from the supplied Silver sample |
| `ConcurrentAppendException` in processor logs | Streaming and batch wrote the same partition | See ADR-002; verify partition predicates in code |

### 3. Inspect a Delta table directly

```bash
docker compose exec processor python -c "
from processor.batch.job import build_spark
spark = build_spark()
df = spark.read.format('delta').load('/data/gold/qos_by_viewer')
df.printSchema()
df.show(10, truncate=False)
"
```

### 4. Inspect Kafka topic offsets and lag

```bash
docker compose exec redpanda rpk group list
docker compose exec redpanda rpk group describe streaming-consumer
```

---

## Rebuilding the Gold tables from Silver

`make batch` rebuilds the Gold tables from the supplied Silver sample. This is the standard way to (re)populate Gold and the recovery path if Gold is lost or corrupted.

```bash
make batch
```

Equivalent to:

```bash
docker compose exec processor python -m processor.batch.job \
  --input  /data/silver \
  --output /data/gold
```

Properties:

- **Idempotent.** Each run reads the full Silver sample and overwrites the Gold tables (`mode("overwrite")`), so rerunning produces an identical result.
- **Safe to run while streaming is up.** The streaming job writes only the Bronze layer (`/data/bronze`); the batch job writes only Gold (`/data/gold`). They touch different paths, so there is no collision.
- **Time:** ~1–2 minutes on the laptop for the supplied sample volume.

> **Design note.** ADR-002 (see [03-Decisions.md](./03-Decisions.md)) describes a future time-based partition-ownership split (streaming owns `eventDate = today`, batch owns `eventDate < today`, per-day `replaceWhere` overwrite). That is the production design; the batch job shipped here rebuilds the whole Gold set from the supplied sample in one pass rather than per-day, which is sufficient for the assignment's single-day sample.

---

## Restarting the streaming job cleanly

If you need to restart the streaming job without losing progress:

```bash
docker compose restart processor
```

Spark resumes from the last committed checkpoint — no events reprocessed, none lost.

If you need to **reset from scratch** (development scenario only — never in production):

```bash
docker compose down
rm -rf data/bronze/* data/gold/*
# NOTE: do NOT delete data/silver/* — it holds the supplied sample data.
docker compose up -d
```

(The Bronze checkpoint lives under `data/bronze/` and is removed by the `data/bronze/*` wipe above.)

---

## Recovering from a corrupted Gold table

Silver (the supplied sample) is the input of record for Gold. To rebuild Gold:

```bash
# Stop streaming so the stack is quiet during the rebuild (optional —
# streaming only writes Bronze, so it does not touch Gold)
docker compose stop processor

# Rebuild Gold from the Silver sample
make batch

# Restart streaming
docker compose start processor
```

If Silver itself is lost, restore it from the supplied sample (it ships with the repo under `data/silver/`). In the production design, Silver would instead be rebuilt from Bronze by running Stage 1 — currently out of scope (see [01-Architecture.md](./01-Architecture.md) §3.1) and would require a design discussion with Hive's engineering team.

---

## Health-check checklist

Before declaring the stack "running", verify:

```bash
# 1. All containers Up
docker compose ps

# 2. Ingest responds
curl -s http://localhost:8000/healthz
# expect: {"status":"ok"}

# 3. Dashboard loads
curl -s -o /dev/null -w "Dashboard HTTP: %{http_code}\n" http://localhost:8501
# expect: 200

# 4. Kafka topic exists
docker compose exec redpanda rpk topic list
# expect: telemetry-raw in the list

# 5. End-to-end smoke
make smoke
# expect: {"accepted":true,"offset":N}
```

If all five pass, the stack is healthy.
