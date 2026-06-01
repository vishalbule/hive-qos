# ============================================================================
# Hive Streaming — Viewer QoS Telemetry Pipeline
# Top-level Makefile
# ---------------------------------------------------------------------------
# Author: Vishal Bule
# ----------------------------------------------------------------------------
.PHONY: help up down logs build test batch streaming dashboard smoke clean

help:
	@echo "make up           - bring up the core stack (Redpanda + ingest + processor + Streamlit)"
	@echo "make down         - stop and remove containers"
	@echo "make build        - rebuild Docker images"
	@echo "make logs         - tail logs for all services"
	@echo "make test         - run unit tests for the processor"
	@echo "make batch        - run the batch job over data/silver"
	@echo "make streaming    - tail the streaming processor logs"
	@echo "make dashboard    - tail the Streamlit dashboard logs"
	@echo "make smoke        - push a synthetic event end-to-end"
	@echo "make clean        - down -v, wipe data/gold and data/bronze"

up:
	docker compose up -d --build

down:
	docker compose down

build:
	docker compose build

logs:
	docker compose logs -f --tail=200

test:
	cd processor && \
	  python -m venv .venv 2>/dev/null || true; \
	  . .venv/bin/activate && \
	  pip install -e ".[dev]" -q && \
	  pytest -v

batch:
	docker compose exec processor python -m processor.batch.job \
	  --input  /data/silver \
	  --output /data/gold

streaming:
	docker compose logs -f processor

dashboard:
	docker compose logs -f dashboard

smoke:
	curl -sS -X POST http://localhost:8000/v1/telemetry \
	  -H "Content-Type: application/json" \
	  -d '{"customerId":"smoke","contentId":"smoke","clientId":"smoke-1","timestampInfo":{"agent":1763032023146},"event":"quality_change","payload":{"quality":"1080p"}}' | (jq . 2>/dev/null || cat)

clean:
	docker compose down -v
	rm -rf data/gold data/bronze
