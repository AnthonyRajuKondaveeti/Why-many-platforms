"""Diff published vs delivered for one load-test run and report latency percentiles.

Usage:
    python -m tests.load.analyze_run --run-id case1 --orgs 1000
"""

from __future__ import annotations

import argparse
import json
import math
import os
import uuid

import redis


def _with_db(url: str, db: int) -> str:
    return f"{url.rstrip('/').rsplit('/', 1)[0]}/{db}"


def _org_id_for(i: int) -> str:
    return str(uuid.UUID(int=i))


def _percentile(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return float("nan")
    idx = min(len(sorted_vals) - 1, math.ceil(p / 100 * len(sorted_vals)) - 1)
    return sorted_vals[max(idx, 0)]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--orgs", type=int, required=True)
    parser.add_argument("--start-index", type=int, default=0)
    parser.add_argument("--bookkeeping-db", type=int, default=3)
    args = parser.parse_args()

    event_bus_url = os.environ.get("EVENT_BUS_URL", "redis://localhost:6379/0")
    r = redis.from_url(_with_db(event_bus_url, args.bookkeeping_db), decode_responses=True)

    published = r.smembers(f"lt:{args.run_id}:published")
    delivered = r.smembers(f"lt:{args.run_id}:delivered")
    latencies = [float(x) for x in r.lrange(f"lt:{args.run_id}:latency_ms", 0, -1)]
    latencies.sort()

    dropped = published - delivered
    unexpected = delivered - published  # delivered but never published (would indicate a harness bug)

    expected_orgs = {_org_id_for(i) for i in range(args.start_index, args.start_index + args.orgs)}
    orgs_with_delivery = {entry.split(":")[0] for entry in delivered}
    orgs_zero_delivery = expected_orgs - orgs_with_delivery

    result = {
        "run_id": args.run_id,
        "published_count": len(published),
        "delivered_count": len(delivered),
        "dropped_count": len(dropped),
        "unexpected_delivered_count": len(unexpected),
        "orgs_expected": len(expected_orgs),
        "orgs_with_any_delivery": len(orgs_with_delivery & expected_orgs),
        "orgs_with_zero_delivery": len(orgs_zero_delivery),
        "orgs_zero_delivery_sample": sorted(orgs_zero_delivery)[:10],
        "latency_p50_ms": _percentile(latencies, 50),
        "latency_p95_ms": _percentile(latencies, 95),
        "latency_p99_ms": _percentile(latencies, 99),
        "latency_max_ms": latencies[-1] if latencies else None,
        "latency_samples": len(latencies),
    }
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
