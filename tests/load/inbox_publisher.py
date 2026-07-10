"""Load-test publisher for the inbox EventBus consumer.

Publishes synthetic social.inbox.message_received events, partitioned by
org_id, through the same RedisStreamsEventBus.publish() path prod uses, so
stream-key layout and partitioning match prod exactly.

Also records every published (org_id, message_id) pair into a bookkeeping
Redis set (separate DB, default 3) keyed by --run-id, so a downstream
analysis script can diff published vs delivered without relying on raw counts.

Usage:
    python -m tests.load.inbox_publisher --run-id case1 --orgs 1000 --messages-per-org 10
"""

from __future__ import annotations

import argparse
import asyncio
import os
import time
import uuid
from datetime import UTC, datetime

import redis.asyncio as aioredis

from shared.core.eventbus.redis_backend import RedisStreamsEventBus
from shared.core.eventbus.schemas import TOPIC_INBOX_MESSAGE_RECEIVED, PycoreEvent


def _with_db(url: str, db: int) -> str:
    """Swap the trailing /<db> suffix on a Redis URL."""
    return f"{url.rstrip('/').rsplit('/', 1)[0]}/{db}"

PLATFORMS = ["instagram", "facebook", "linkedin"]


def org_id_for(i: int) -> str:
    """Deterministic org_id so reruns are directly comparable."""
    return str(uuid.UUID(int=i))


async def _publish_one(
    bus: RedisStreamsEventBus,
    bookkeeping: aioredis.Redis,
    run_id: str,
    org_id: str,
    msg_index: int,
    sem: asyncio.Semaphore,
) -> None:
    async with sem:
        message_id = f"{org_id}-{msg_index}"
        event = PycoreEvent(
            event_type=TOPIC_INBOX_MESSAGE_RECEIVED,
            org_id=org_id,
            payload={
                "org_id": org_id,
                "platform": PLATFORMS[msg_index % len(PLATFORMS)],
                "message_id": message_id,
                "thread_id": f"thread-{org_id}",
                "sender_name": "Load Test Sender",
                "sender_platform_id": f"sender-{msg_index}",
                "content": f"synthetic load-test message {msg_index}",
                "received_at": datetime.now(UTC).isoformat(),
                "message_type": "dm",
                # Not a real process_inbox_message field — consumed only by
                # the stub sink (via **_extra) to compute publish->sink latency.
                "published_at": time.time(),
            },
        )
        await bus.publish(TOPIC_INBOX_MESSAGE_RECEIVED, event)
        await bookkeeping.sadd(f"lt:{run_id}:published", f"{org_id}:{message_id}")


async def main() -> None:
    parser = argparse.ArgumentParser(description="Inbox EventBus load-test publisher")
    parser.add_argument("--run-id", required=True, help="Unique tag for this test run's bookkeeping keys")
    parser.add_argument("--orgs", type=int, required=True, help="Number of synthetic org_ids")
    parser.add_argument("--messages-per-org", type=int, required=True, help="Messages published per org")
    parser.add_argument("--start-index", type=int, default=0, help="First org index (org_id = uuid.UUID(int=i))")
    parser.add_argument("--concurrency", type=int, default=200, help="Max in-flight publish() calls")
    parser.add_argument("--bookkeeping-db", type=int, default=3, help="Redis DB for load-test bookkeeping")
    args = parser.parse_args()

    event_bus_url = os.environ.get("EVENT_BUS_URL", "redis://localhost:6379/0")
    bookkeeping_url = _with_db(event_bus_url, args.bookkeeping_db)

    eventbus_redis = aioredis.from_url(event_bus_url, decode_responses=False)
    bookkeeping_redis = aioredis.from_url(bookkeeping_url, decode_responses=True)
    bus = RedisStreamsEventBus(eventbus_redis, group="loadtest-publisher", consumer="loadtest-publisher")

    sem = asyncio.Semaphore(args.concurrency)
    org_ids = [org_id_for(i) for i in range(args.start_index, args.start_index + args.orgs)]

    t0 = time.time()
    tasks = [
        _publish_one(bus, bookkeeping_redis, args.run_id, org_id, msg_index, sem)
        for org_id in org_ids
        for msg_index in range(args.messages_per_org)
    ]
    await asyncio.gather(*tasks)
    elapsed = time.time() - t0

    total = len(tasks)
    print(
        f"published={total} orgs={args.orgs} messages_per_org={args.messages_per_org} "
        f"wall_time_s={elapsed:.3f} throughput_per_s={total / elapsed if elapsed > 0 else float('inf'):.1f}"
    )

    await eventbus_redis.aclose()
    await bookkeeping_redis.aclose()


if __name__ == "__main__":
    asyncio.run(main())
