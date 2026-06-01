"""
# ---------------------------------------------------------------------------
# Author: Vishal Bule
# ----------------------------------------------------------------------------
Generate synthetic telemetry events for testing the streaming path.

Usage:
    python scripts/generate_synthetic_events.py \
        --url http://localhost:8000 \
        --viewers 50 \
        --duration-seconds 120

Designed to exercise the same shape of data as the real collector.
"""

from __future__ import annotations

import argparse
import json
import random
import time
import urllib.request
import uuid


QUALITIES = ["360p", "720p", "1080p"]


def make_event(customer_id: str, content_id: str, client_id: str) -> dict:
    """Pick a random event type with reasonable weights."""
    etype = random.choices(
        ["quality_change", "buffer_start", "buffer_end", "traffic_sample"],
        weights=[1, 2, 2, 10],
    )[0]

    payload: dict = {}
    if etype == "quality_change":
        payload = {"quality": random.choice(QUALITIES)}
    elif etype == "buffer_start":
        payload = {"quality": random.choice(QUALITIES)}
    elif etype == "buffer_end":
        payload = {"duration_ms": random.randint(200, 8000),
                   "quality": random.choice(QUALITIES)}
    elif etype == "traffic_sample":
        # Simulate p2p offload: 60–95 % from peers
        total = random.randint(500_000, 3_000_000)
        p2p_share = random.uniform(0.6, 0.95)
        payload = {
            "source_bytes": int(total * (1 - p2p_share)),
            "p2p_bytes": int(total * p2p_share),
        }

    return {
        "customerId": customer_id,
        "contentId": content_id,
        "clientId": client_id,
        "timestampInfo": {"agent": int(time.time() * 1000)},
        "event": etype,
        "payload": payload,
    }


def post(url: str, body: list[dict]) -> None:
    req = urllib.request.Request(
        f"{url}/v1/batch",
        data=json.dumps(body).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    urllib.request.urlopen(req, timeout=5).read()


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--url", default="http://localhost:8000")
    p.add_argument("--customer", default="demo-customer")
    p.add_argument("--content", default="demo-content")
    p.add_argument("--viewers", type=int, default=20)
    p.add_argument("--duration-seconds", type=int, default=60)
    args = p.parse_args()

    viewers = [str(uuid.uuid4()) for _ in range(args.viewers)]
    deadline = time.time() + args.duration_seconds
    total = 0

    while time.time() < deadline:
        batch = [
            make_event(args.customer, args.content, random.choice(viewers))
            for _ in range(20)
        ]
        try:
            post(args.url, batch)
            total += len(batch)
        except Exception as e:
            print(f"post failed: {e}")
        time.sleep(0.5)

    print(f"sent {total} events across {args.viewers} viewers")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
