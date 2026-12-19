"""Flatten Copilot sessions into one row per model call and profile the sample."""

from collections import Counter
import gzip
import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from fetch_sample import MEMBER, OUTPUT, RELEASE, ROOT, SHA256


SCHEMA = pa.schema([
    ("event_id", pa.string()),
    ("session_id", pa.string()),
    ("turn_id", pa.string()),
    ("call_index", pa.int64()),
    ("message_id", pa.string()),
    ("source_partition_date", pa.string()),
    ("event_time_utc", pa.string()),
    ("model", pa.string()),
    ("initiator_type", pa.string()),
    ("result", pa.string()),
    ("status_code", pa.string()),
    ("duration_ms", pa.float64()),
    ("prompt_tokens", pa.int64()),
    ("cached_tokens", pa.int64()),
    ("completion_tokens", pa.int64()),
    ("total_tokens", pa.int64()),
    ("source_shard", pa.string()),
])


def stable_event_id(session_id: str, turn_id: str, call_index: int) -> str:
    # A message can be associated with many calls. Position within the source
    # turn identifies this particular occurrence, including during replay.
    key = "|".join((RELEASE, session_id, turn_id, str(call_index)))
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def flatten_session(session: dict):
    for turn in session["turns"]:
        for index, call in enumerate(turn["llm_calls"]):
            tokens = call["tokens"]
            yield {
                "event_id": stable_event_id(session["session_id"], turn["turn_id"], index),
                "session_id": session["session_id"],
                "turn_id": turn["turn_id"],
                "call_index": index,
                "message_id": call["message_id"],
                "source_partition_date": session["date"],
                "event_time_utc": call["timestamp"],
                "model": call["model"],
                "initiator_type": call["initiator_type"],
                "result": call["result"],
                "status_code": call["status_code"],
                "duration_ms": call["duration_ms"],
                "prompt_tokens": tokens["prompt"],
                "cached_tokens": tokens["cached"],
                "completion_tokens": tokens["completion"],
                "total_tokens": tokens["total"],
                "source_shard": MEMBER,
            }


def profile(source: Path) -> tuple[list[dict], dict]:
    with gzip.open(source, "rt", encoding="utf-8") as handle:
        sessions = [json.loads(line) for line in handle if line.strip()]

    calls = [row for session in sessions for row in flatten_session(session)]
    message_counts = Counter(row["message_id"] for row in calls)
    token_fields = ("prompt_tokens", "cached_tokens", "completion_tokens", "total_tokens")
    complete = [row for row in calls if all(row[key] is not None for key in token_fields)]

    report = {
        "source_shard": MEMBER,
        "sessions": len(sessions),
        "turns": sum(len(session["turns"]) for session in sessions),
        "tool_batches": sum(len(turn["tool_batches"]) for session in sessions for turn in session["turns"]),
        "model_calls": len(calls),
        "distinct_event_ids": len({row["event_id"] for row in calls}),
        "distinct_message_ids": len(message_counts),
        "calls_lost_if_only_message_id_is_used": len(calls) - len(message_counts),
        "missing_token_counts": {key: sum(row[key] is None for row in calls) for key in token_fields},
        "calls_with_complete_tokens": len(complete),
        "known_token_total": sum(row["total_tokens"] for row in calls if row["total_tokens"] is not None),
        "cached_exceeds_prompt_or_is_negative": sum(
            not 0 <= row["cached_tokens"] <= row["prompt_tokens"] for row in complete
        ),
        "total_differs_from_prompt_plus_completion": sum(
            row["total_tokens"] != row["prompt_tokens"] + row["completion_tokens"] for row in complete
        ),
        "first_event_time_utc": min(row["event_time_utc"] for row in calls),
        "last_event_time_utc": max(row["event_time_utc"] for row in calls),
        "calls_by_model": dict(Counter(row["model"] for row in calls).most_common()),
        "calls_by_result": dict(Counter(row["result"] for row in calls).most_common()),
    }
    if report["distinct_event_ids"] != len(calls):
        raise ValueError("Stable event ID collision or duplicated source calls")
    return calls, report


def main() -> None:
    if not OUTPUT.exists():
        raise SystemExit("Run python scripts/fetch_sample.py first")
    if hashlib.sha256(OUTPUT.read_bytes()).hexdigest() != SHA256:
        raise SystemExit("Raw sample checksum differs from the known release shard")
    calls, report = profile(OUTPUT)
    destination = ROOT / "data" / "processed"
    destination.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(calls, schema=SCHEMA), destination / "calls.parquet")
    (destination / "summary.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
