"""Replay historical Copilot calls as individual Kafka events."""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import time
from uuid import uuid4

from confluent_kafka import Producer
import pyarrow.parquet as pq


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_TOPIC = "ai-blackbox.model-calls.v1"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", DEFAULT_TOPIC))
    parser.add_argument("--input", type=Path, default=ROOT / "data/processed/calls.parquet")
    parser.add_argument("--run-id", default=str(uuid4()))
    parser.add_argument("--limit", type=int, default=None, help="Maximum source calls to replay")
    parser.add_argument("--rate", type=float, default=0, help="Events per second (0: as fast as possible)")
    args = parser.parse_args()
    if args.rate < 0 or (args.limit is not None and args.limit < 1):
        parser.error("Rate must be nonnegative and limit must be positive")

    # Replay the original event order. Kafka preserves the order within each
    # partition, and all calls belonging to a session use the same key.
    calls = pq.read_table(args.input).to_pylist()
    calls.sort(key=lambda call: (call["event_time_utc"], call["event_id"]))
    calls = calls[:args.limit]

    producer = Producer({
        "bootstrap.servers": args.bootstrap,
        "client.id": "ai-blackbox-producer",
        "enable.idempotence": True,
        "acks": "all",
        "message.timeout.ms": 30000,
        "partitioner": "murmur2_random",
    })
    delivered = 0
    failures = []

    def on_delivery(error, message):
        nonlocal delivered
        if error is not None:
            failures.append(str(error))
        else:
            delivered += 1

    started = time.monotonic()
    for index, call in enumerate(calls):
        if args.rate:
            time.sleep(max(0, started + index / args.rate - time.monotonic()))
        event = {
            **call,
            "schema_version": 1,
            "replay_run_id": args.run_id,
            "produced_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        payload = json.dumps(event, allow_nan=False, separators=(",", ":")).encode("utf-8")
        while True:
            try:
                producer.produce(args.topic, key=call["session_id"].encode("utf-8"),
                                 value=payload, on_delivery=on_delivery)
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)
        if failures:
            break

    outstanding = producer.flush(35)
    print(json.dumps({
        "topic": args.topic,
        "replay_run_id": args.run_id,
        "expected": len(calls),
        "delivered": delivered,
        "failed": len(failures),
        "outstanding": outstanding,
        "elapsed_seconds": round(time.monotonic() - started, 2),
    }, indent=2))
    if failures or outstanding or delivered != len(calls):
        raise SystemExit(f"Replay failed: {failures[:3]}")


if __name__ == "__main__":
    main()
