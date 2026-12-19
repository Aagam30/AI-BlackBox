"""Read-only local walkthrough using the real sample. No broker or Fabric writes."""
import argparse
from collections import Counter
from decimal import Decimal
from pathlib import Path

import pyarrow.parquet as pq

SAMPLE = Path(__file__).resolve().parents[1] / "data/processed/calls.parquet"


def price(row):
    p, c, o = (row[k] for k in ("prompt_tokens", "cached_tokens", "completion_tokens"))
    if None in (p, c, o, row["total_tokens"]):
        return None
    return (p - c) * 2000 + c * 500 + o * 8000


def summary(rows):
    costs = [price(r) for r in rows]
    ms = sorted(r["duration_ms"] for r in rows if r["duration_ms"] is not None)
    i, rem = divmod((len(ms) - 1) * 95, 100)
    p95 = (ms[i] + (ms[min(i + 1, len(ms) - 1)] - ms[i]) * rem / 100) / 1000
    usd = Decimal(sum(v for v in costs if v is not None)) / 10**9
    failures = sum(r["result"] == "Failure" for r in rows)
    print(f"{len(rows):,} calls   |   {failures:,} failures   |   {p95:.2f} s p95")
    print(f"${usd:,.2f} estimated   |   {costs.count(None):,} unpriced   |   demo_v1 rates")
    return usd, failures, costs.count(None)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pause", action="store_true", help="Pause between demo scenes")
    args = parser.parse_args()

    def advance():
        if args.pause:
            input("Press Enter to continue...")

    if not SAMPLE.exists():
        raise SystemExit("Run scripts/fetch_sample.py and scripts/profile_sample.py first.")
    rows = pq.read_table(SAMPLE).to_pylist()
    print("\n1 / REPLAY   |   Local simulation with the pinned public trace")
    calls = {}
    for batch in (1, 2):
        before = len(calls)
        for row in rows:
            if calls.setdefault(row["event_id"], row) != row:
                raise ValueError("Conflicting event payload")
        print(f"Pass {batch}   {len(rows)*batch:,} deliveries   {len(calls):,} unique   {len(calls)-before:,} added")
    assert len(calls) == len(rows) == 14697
    advance()
    print("\n2 / REPORT   |   All models, 6 June 2026 UTC")
    unique = list(calls.values())
    assert_values = summary(unique)
    assert assert_values == (Decimal("727.976437"), 61, 421)
    print(f'{sum(r["total_tokens"] or 0 for r in unique):,} reported tokens')
    advance()
    spend = Counter()
    for row in unique:
        value = price(row)
        if value is not None:
            spend[row["model"]] += value
    leader = spend.most_common(1)[0][0]
    print(f"\n3 / INVESTIGATE   |   Select {leader} in the Power BI cost chart")
    subset = [r for r in unique if r["model"] == leader]
    stats = summary(subset)
    assert len(subset) == 3749 and stats == (Decimal("156.0003905"), 23, 63)
    top = max(subset, key=lambda r: price(r) if price(r) is not None else -1)
    print(f'Highest priced call   ${price(top)/1e9:.6f}   |   {top["event_time_utc"]}')
    print(f'event_id   {top["event_id"]}')
    print("PASS   |   Replay added zero calls. Totals match the Fabric reference run.")


if __name__ == "__main__":
    main()
