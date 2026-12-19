"""Reconcile one full Kafka replay against the original profiled call table."""

import argparse
from collections import Counter
import json
from pathlib import Path
import sqlite3

import pyarrow.parquet as pq

from kafka_producer import ROOT


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--input", type=Path, default=ROOT / "data/processed/calls.parquet")
    parser.add_argument("--audit", type=Path, default=ROOT / "data/processed/kafka/audit.sqlite")
    args = parser.parse_args()

    expected = {call["event_id"]: call for call in pq.read_table(args.input).to_pylist()}
    actual_ids = set()
    duplicates = 0
    mismatches = 0
    session_partitions = {}
    split_sessions = set()
    out_of_order = 0
    last_event_by_session = {}
    partitions = Counter()
    known_tokens = 0
    missing_tokens = 0

    if not args.audit.is_file():
        raise SystemExit(f"Audit store missing: {args.audit}")
    connection = sqlite3.connect(args.audit)
    try:
        records = connection.execute("""SELECT partition_id, message_key, payload
            FROM records ORDER BY topic, partition_id, offset_id""")
        for partition, key, payload in records:
            event = json.loads(payload)
            if event["replay_run_id"] != args.run_id:
                continue
            partitions[partition] += 1
            event_id = event["event_id"]
            duplicates += event_id in actual_ids
            actual_ids.add(event_id)
            source = expected.get(event_id)
            if source is None or any(event.get(field) != value for field, value in source.items()):
                mismatches += 1
            if session_partitions.setdefault(key, partition) != partition:
                split_sessions.add(key)
            order = (event["event_time_utc"], event_id)
            if key in last_event_by_session and order < last_event_by_session[key]:
                out_of_order += 1
            last_event_by_session[key] = order
            if event["total_tokens"] is None:
                missing_tokens += 1
            else:
                known_tokens += event["total_tokens"]
    finally:
        connection.close()

    report = {
        "run_id": args.run_id,
        "expected_calls": len(expected),
        "received_records": sum(partitions.values()),
        "distinct_event_ids": len(actual_ids),
        "missing_event_ids": len(expected.keys() - actual_ids),
        "unexpected_event_ids": len(actual_ids - expected.keys()),
        "duplicates": duplicates,
        "payload_mismatches": mismatches,
        "records_per_partition": dict(sorted(partitions.items())),
        "sessions": len(session_partitions),
        "sessions_split_across_partitions": len(split_sessions),
        "out_of_order_calls_within_session": out_of_order,
        "calls_with_missing_total_tokens": missing_tokens,
        "known_token_total": known_tokens,
    }
    print(json.dumps(report, indent=2))
    if (actual_ids != expected.keys() or duplicates or mismatches or split_sessions or out_of_order
            or known_tokens != sum(row["total_tokens"] or 0 for row in expected.values())
            or missing_tokens != sum(row["total_tokens"] is None for row in expected.values())):
        raise SystemExit("Replay verification failed")
    print("PASS: every source call arrived with its original data and session ordering")


if __name__ == "__main__":
    main()
