"""
Ingest API: receives JSON events from the browser collector and writes
them to Kafka.
# ---------------------------------------------------------------------------
# Author: Vishal Bule
# ----------------------------------------------------------------------------

Run locally:
    uvicorn processor.ingest.api:app --host 0.0.0.0 --port 8000

Endpoints:
    GET  /healthz                    -> {"status": "ok"}
    POST /v1/telemetry               -> single event
    POST /v1/batch                   -> array of events, beacon-friendly

The API is intentionally thin. All business logic lives in the Spark jobs.
"""

from __future__ import annotations

import json
import logging
import os
import time
from contextlib import asynccontextmanager
from typing import Literal, Optional

from fastapi import FastAPI, status
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from aiokafka import AIOKafkaProducer

log = logging.getLogger("ingest")

KAFKA_BROKERS = os.environ.get("KAFKA_BROKERS", "redpanda:9092")
TOPIC_RAW = os.environ.get("TOPIC_RAW", "telemetry-raw")

# ----------------------------------------------------------------------------
# Schemas. Pydantic gives us validation for free and 422 errors with detail
# when the collector ships something malformed.
# ----------------------------------------------------------------------------

class TimestampInfo(BaseModel):
    agent: int = Field(..., description="ms epoch from the browser")
    server: Optional[int] = Field(None, description="set by us on ingest")


class TelemetryEvent(BaseModel):
    customerId: str
    contentId: str
    clientId: str
    timestampInfo: TimestampInfo
    event: Literal[
        "quality_change", "buffer_start", "buffer_end", "traffic_sample", "session_start", "session_end",
    ]
    payload: dict = Field(default_factory=dict)


# ----------------------------------------------------------------------------
# Lifespan manages the Kafka producer.
# ----------------------------------------------------------------------------

producer: AIOKafkaProducer | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global producer
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BROKERS,
        value_serializer=lambda v: json.dumps(v, separators=(",", ":")).encode("utf-8"),
        acks="all",
        compression_type="snappy",
        linger_ms=20,
    )
    await producer.start()
    log.info("Kafka producer connected to %s", KAFKA_BROKERS)
    try:
        yield
    finally:
        await producer.stop()


app = FastAPI(title="Hive QoS ingest", version="0.1.0", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware, allow_origins=["*"], allow_methods=["POST", "GET"], allow_headers=["*"],
)


@app.get("/healthz")
async def healthz():
    return {"status": "ok"}


async def _publish(event: TelemetryEvent) -> int:
    """Stamp the server timestamp and write to Kafka. Returns the assigned offset."""
    payload = event.model_dump()
    payload["timestampInfo"]["server"] = int(time.time() * 1000)
    assert producer is not None
    metadata = await producer.send_and_wait(
        TOPIC_RAW, value=payload, key=event.clientId.encode("utf-8"),
    )
    return metadata.offset


@app.post("/v1/telemetry", status_code=status.HTTP_202_ACCEPTED)
async def post_telemetry(event: TelemetryEvent):
    offset = await _publish(event)
    return {"accepted": True, "offset": offset}


@app.post("/v1/batch", status_code=status.HTTP_202_ACCEPTED)
async def post_batch(events: list[TelemetryEvent]):
    """Beacon-friendly: collector ships many events at once."""
    offsets = []
    for e in events:
        offsets.append(await _publish(e))
    return {"accepted": len(events), "offsets": offsets}