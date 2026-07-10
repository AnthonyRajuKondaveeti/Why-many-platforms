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

# Warning threshold for the SCAN result count.  This is NOT a hard cap —
# scanning stops only when all keys are found.  The event loop is never
# blocked for long: scan_iter(count=200) issues cursor steps of ~200 keys
# each as separate async round-trips, so even 10,000+ streams complete in
# ~10 ms of elapsed time while yielding the event loop between every batch.
#
# When the stream count grows beyond this threshold it means either (a) the
# org count genuinely grew, or (b) a bug is creating unbounded keys.  Either
# way, the WARNING is actionable.  At very large org counts (thousands),
# deploy additional consumer instances in the same consumer group — Redis
# distributes pending messages across all active consumers automatically,
# so no explicit key-range sharding is needed.  Each instance independently
# scans all stream keys on startup and on the 30-second rescan tick.
_STREAM_KEY_WARNING_THRESHOLD = 2_000


async def _scan_topic_keys(redis_client, topic: str) -> list[str]:
    """Return all Redis stream keys matching {topic}:*.

    ``count=200`` is a hint to Redis controlling the cursor batch size —
    it does NOT hard-limit results.  Between batches the event loop yields.
    """
    keys = []
    async for key in redis_client.scan_iter(match=f"{topic}:*", count=200):
        keys.append(key.decode() if isinstance(key, bytes) else key)
    if not keys:
        keys = [topic]
    if len(keys) >= _STREAM_KEY_WARNING_THRESHOLD:
        logger.warning(
            "inbox_consumer: %d stream keys for topic=%s — investigate for "
            "key explosion or deploy additional consumer instances in the "
            "same consumer group (Redis distributes messages automatically, "
            "no shard-range configuration required)",
            len(keys), topic,
        )
    return keys


async def run_consumer(worker_id: str = "0") -> None:
    """Run the inbox event consumer loop.

    Scans Redis for all partitioned stream keys matching the topic pattern
    (``social.inbox.message_received:*``) so that messages for every org_id
    are consumed regardless of which partition they landed in.

    The XACK is sent only AFTER a successful apply_async() call.
    If apply_async() raises (e.g. broker down), the message is NOT acked
    and will be redelivered on the next poll iteration.

    Args:
        worker_id: Unique identifier for this consumer instance.
                   Use hostname + PID in production to avoid conflicts.
    """
    import logging
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")

    consumer_name = f"inbox-{worker_id}"

    import redis.asyncio as aioredis

    redis_url = os.environ.get("EVENT_BUS_URL", "redis://localhost:6379/1")
    redis_client = aioredis.from_url(redis_url, decode_responses=False)

    try:
        # Discover all partitioned stream keys for this topic.
        stream_keys = await _scan_topic_keys(redis_client, TOPIC)
        logger.info("inbox_consumer: starting consumer=%s streams=%s", consumer_name, stream_keys)

        event_bus = get_event_bus(
            redis_client=redis_client,
            group=GROUP,
            consumer=consumer_name,
        )

        async def _handle_event(event) -> None:  # type: ignore[no-untyped-def]
            """Handle a single inbox.message_received event."""
            try:
                process_inbox_message.apply_async(
                    kwargs=event.payload,
                    queue="inbox_queue",
                )
                logger.info(
                    "inbox_consumer: dispatched event_id=%s org_id=%s",
                    event.event_id,
                    event.org_id,
                )
            except Exception as exc:
                # Do NOT ack — EventBus will redeliver on next poll.
                logger.warning(
                    "inbox_consumer: celery_dispatch_failed event_id=%s error=%s",
                    event.event_id,
                    type(exc).__name__,
                )
                raise  # Re-raise so subscribe() does not ACK

        # Rescan loop: every 30s scan for new partitioned streams (new orgs).
        # The subscribe task is only cancelled and restarted when the stream
        # set actually changes — steady-state runs never cancel mid-delivery,
        # eliminating the duplicate-dispatch window that existed when the task
        # was blindly cancelled on every tick.
        RESCAN_INTERVAL = 30
        subscribe_task: asyncio.Task | None = None

        while True:
            current_keys = await _scan_topic_keys(redis_client, TOPIC)
            streams_changed = set(current_keys) != set(stream_keys)
            task_done = subscribe_task is None or subscribe_task.done()

            if streams_changed or task_done:
                if streams_changed:
                    stream_keys = current_keys
                    logger.info("inbox_consumer: stream set changed, streams=%s", stream_keys)
                if subscribe_task is not None and not subscribe_task.done():
                    subscribe_task.cancel()
                    try:
                        await subscribe_task
                    except asyncio.CancelledError:
                        pass
                elif subscribe_task is not None and subscribe_task.done():
                    exc = None
                    if not subscribe_task.cancelled():
                        exc = subscribe_task.exception()
                    if exc:
                        logger.error(
                            "inbox_consumer: subscribe_task raised unexpectedly error=%s — restarting",
                            type(exc).__name__,
                        )

                event_bus = get_event_bus(
                    redis_client=redis_client,
                    group=GROUP,
                    consumer=consumer_name,
                )
                subscribe_task = asyncio.create_task(
                    event_bus.subscribe(
                        topics=stream_keys,
                        group=GROUP,
                        consumer_name=consumer_name,
                        handler=_handle_event,
                    )
                )

            # Wait RESCAN_INTERVAL. If subscribe_task finishes early, restart next tick.
            # asyncio.wait() with timeout does NOT cancel the task — unlike wait_for().
            try:
                done, _ = await asyncio.wait(
                    {subscribe_task},
                    timeout=RESCAN_INTERVAL,
                )
                if done:
                    # subscribe() finished — should not happen; force restart next tick.
                    subscribe_task = None
            except asyncio.CancelledError:
                if subscribe_task and not subscribe_task.done():
                    subscribe_task.cancel()
                    try:
                        await subscribe_task
                    except asyncio.CancelledError:
                        pass
                raise
    finally:
        await redis_client.aclose()
        logger.info("inbox_consumer: stopped consumer=%s", consumer_name)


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
