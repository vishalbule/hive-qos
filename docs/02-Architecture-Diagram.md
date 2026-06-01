# 02 — Architecture Diagram
## Diagram

```mermaid
flowchart TB
    %% ─────────── CLIENT ───────────
    subgraph CLIENT["CLIENT SIDE"]
        BR["🌐 Browser<br/>hls.js + HiveCollector<br/><i>client-side telemetry collector</i>"]
    end

    %% ─────────── INGEST ───────────
    subgraph INGEST["INGEST LAYER"]
        API["⚡ FastAPI Ingestion Service<br/><i>Pydantic validation<br/>server-ts injection</i>"]
    end

    %% ─────────── BUFFER ───────────
    subgraph BUFFER["BUFFER LAYER (swappable)"]
        KAFKA["🐼 Redpanda — Local Kafka Bus<br/>topic: telemetry-raw<br/><b>prod: MSK / Confluent / Redpanda Cloud</b>"]
    end

    %% ─────────── COMPUTE ───────────
    subgraph COMPUTE["COMPUTE ENGINE (swappable)"]
        SPARK["⭐ PySpark Streaming Runtime<br/>core logic: common/transforms.py<br/><b>prod: Databricks / EMR / Dataproc</b>"]
        CKPT[("💾 Checkpoint store<br/>_checkpoints/streaming/")]
        SPARK -.-|state + offsets| CKPT
    end

    %% ─────────── STORAGE ───────────
    subgraph STORAGE["STORAGE — Delta Lake (swappable: local FS → S3 / ADLS / GCS)"]
        BRONZE["🥉 Bronze Layer<br/>raw Delta tables<br/>parsed events · faithful replay"]
        SILVER["🥈 Silver Layer<br/>windowed rollups · Delta<br/>watermark 2min · RocksDB state"]
        subgraph GOLD["🥇 Gold Layer · business tables · path: data/gold/"]
            G1["qos_by_viewer<br/>per-user QoS"]
            G2["qos_by_content<br/>per-asset QoS"]
            G3["qos_by_quality<br/>per-bitrate QoS"]
        end
    end

    %% ─────────── BATCH ───────────
    subgraph BATCH_JOB["BATCH JOB (nightly + on-demand backfill)"]
        BATCH["📦 Batch Spark job<br/>reads Silver → writes Gold<br/>owns eventDate &lt; today"]
    end

    %% ─────────── DASHBOARD ───────────
    subgraph VIEW["ANALYTICAL VIEW (swappable)"]
        DASH["🍓 Streamlit Dashboard :8501"]
        DUCK["🦆 DuckDB (local)<br/><b>prod: Databricks SQL / ClickHouse / Trino</b>"]
        DASH --- DUCK
    end

    %% ─────────── FLOWS ───────────
    BR  -->|HTTP POST · JSON / sendBeacon| API
    API -->|high-throughput pub/sub| KAFKA
    KAFKA -->|Spark Structured Streaming<br/>trigger: 10s · watermark: 2min| SPARK

    %% Stage 2: implemented — Bronze parser
    SPARK -->|Stage 2: Bronze parser<br/>implemented| BRONZE

    %% Stage 1: out of scope — input-side dashed arrow to Silver
    BRONZE -. "Stage 1: stateful aggregator<br/>out of scope — Hive backend today" .-> SILVER

    %% Reads from Silver
    SILVER -->|reads| SPARK
    SILVER -->|reads| BATCH

    %% Writes to Gold from BOTH jobs (with partition ownership rule)
    SPARK -->|writes Gold<br/>eventDate = today<br/>MERGE via foreachBatch| GOLD
    BATCH -->|writes Gold<br/>eventDate &lt; today<br/>replaceWhere overwrite| GOLD

    GOLD -->|read-optimised view queries| DUCK

    %% ─────────── STYLING ───────────
    classDef swappable stroke:#e67e22,stroke-width:2px,stroke-dasharray:5 3
    classDef implemented stroke:#27ae60,stroke-width:2px
    classDef outofscope stroke:#7f8c8d,stroke-width:1px,stroke-dasharray:5 3,fill:#ecf0f1

    class KAFKA,SPARK,DUCK swappable
    class BR,API,BRONZE,GOLD,BATCH,DASH implemented
    class SILVER outofscope
```

## Legend

| Visual | Meaning |
|---|---|
| **Solid orange dashed border** | Component is **swappable for production** — local engine maps 1:1 to a managed service. See Section 9 of [01-Architecture.md](./01-Architecture.md) for the mapping table. |
| **Solid green border** | Component is **implemented** in the local Docker Compose stack. |
| **Dotted grey border (Silver)** | Component exists in the data flow but its **producer (Stage 1) is out of scope**; we consume the supplied Silver sample directly. |
| **Solid arrow** | Implemented data flow. |
| **Dotted arrow with label** | Designed but out of scope (Stage 1). |

## Rendering

This diagram renders directly in:
- GitHub Markdown previews
- VS Code with the "Markdown Preview Mermaid Support" extension
- Any Mermaid-aware Markdown viewer

For the slide deck (PDF export), the Mermaid block is rendered inline by Marp.
