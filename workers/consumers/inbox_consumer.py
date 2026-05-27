"""EventBus consumer for social.inbox.message_received.

Pulls events from the Redis Stream, dispatches to inbox_queue via Celery,
and XACK only after successful dispatch.

XACK-after-dispatch guarantee:
  If Celery broker is temporarily down, apply_async raises. The message
  stays unacked in the Redis Stream and will be redelivered on the next
  consumer poll — guaranteed at-least-once delivery.

Usage:
    python -m workers.consumers.inbox_consumer
    # or with a specific worker ID:
    python -m workers.consumers.inbox_consumer --worker-id 1
"""

from __future__ import annotations

import asyncio
import os

from shared.eventbus.factory import get_event_bus
from shared.observability.logging import get_logger
from workers.tasks.inbox import process_inbox_message

logger = get_logger(__name__)

TOPIC = "social.inbox.message_received"
GROUP = "inbox-workers"


async def run_consumer(worker_id: str = "0") -> None:
    """Run the inbox event consumer loop.

    Consumes events from the Redis Stream topic TOPIC and dispatches each
    event's payload to the Celery inbox_queue via process_inbox_message.

    The XACK is sent only AFTER a successful apply_async() call.
    If apply_async() raises (e.g. broker down), the message is NOT acked
    and will be redelivered on the next poll iteration.

    Args:
        worker_id: Unique identifier for this consumer instance.
                   Use hostname + PID in production to avoid conflicts.
    """
    consumer_name = f"inbox-{worker_id}"

    import redis.asyncio as aioredis

    redis_url = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
    redis_client = aioredis.from_url(redis_url, decode_responses=False)

    try:
        event_bus = get_event_bus(redis_client=redis_client)

        logger.info(
            "inbox_consumer.started",
            consumer=consumer_name,
            topic=TOPIC,
            group=GROUP,
        )

        async def _handle_event(event) -> None:  # type: ignore[no-untyped-def]
            """Handle a single inbox.message_received event."""
            try:
                process_inbox_message.apply_async(
                    kwargs=event.payload,
                    queue="inbox_queue",
                )
                logger.info(
                    "inbox_consumer.dispatched",
                    event_id=event.event_id,
                    event_type=event.event_type,
                    org_id=event.org_id,
                )
            except Exception:
                # Do NOT ack — EventBus will redeliver on next poll.
                logger.warning(
                    "inbox_consumer.celery_dispatch_failed",
                    event_id=event.event_id,
                    consumer=consumer_name,
                )
                raise  # Re-raise so subscribe() does not ACK

        await event_bus.subscribe(
            topics=[TOPIC],
            group=GROUP,
            consumer_name=consumer_name,
            handler=_handle_event,
        )
    finally:
        await redis_client.aclose()
        logger.info("inbox_consumer.stopped", consumer=consumer_name)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Inbox EventBus consumer")
    parser.add_argument(
        "--worker-id",
        default="0",
        help="Unique worker ID for this consumer instance (default: 0)",
    )
    args = parser.parse_args()
    asyncio.run(run_consumer(worker_id=args.worker_id))
