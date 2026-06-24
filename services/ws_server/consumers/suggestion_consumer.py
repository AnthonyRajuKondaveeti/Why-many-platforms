"""EventBus consumer — delivers social.ai.reply_generated to Socket.IO rooms.

Emits `suggestion_ready` to room=org:{org_id} in the /inbox namespace.
The frontend SuggestionPanel listens for this event then fetches the full
suggestion text via REST (suggestion text is never sent over the socket).
"""

from __future__ import annotations

import asyncio
import os

import redis.asyncio as aioredis
import socketio

from shared.core.eventbus.factory import get_event_bus
from shared.core.eventbus.schemas import TOPIC_AI_SUGGESTION_READY, PycoreEvent
from shared.observability.logging import get_logger
from shared.observability.metrics import WS_MESSAGES_PUSHED_TOTAL

logger = get_logger(__name__)

NAMESPACE = "/inbox"
GROUP = "ws-server-suggest"

# Safety cap: limits the SCAN result set so a keyspace explosion cannot stall
# the consumer loop with an unbounded O(N) scan that blocks the event loop.
_MAX_STREAM_KEYS = 500

# Re-scan interval in seconds. New orgs whose streams were created after the
# consumer started will be picked up on the next rescan tick.
_RESCAN_INTERVAL = 5


async def _scan_topic_keys(redis_client: aioredis.Redis, topic: str) -> list[str]:
    """Return stream keys matching {topic}:* up to _MAX_STREAM_KEYS.

    ``count=100`` is a hint to Redis controlling cursor batch size — it keeps
    individual Redis round-trips small without limiting the total result count.
    """
    keys: list[str] = []
    async for key in redis_client.scan_iter(match=f"{topic}:*", count=100):
        keys.append(key.decode() if isinstance(key, bytes) else key)
        if len(keys) >= _MAX_STREAM_KEYS:
            logger.warning(
                "ws.suggestion_consumer: stream key cap=%d reached topic=%s — "
                "some org streams may be excluded; scale with multiple instances",
                _MAX_STREAM_KEYS,
                topic,
            )
            break
    if not keys:
        keys = [topic]
    return keys


async def run_suggestion_consumer(
    sio: socketio.AsyncServer,
    node_id: str = "ws-default",
) -> None:
    """Consume AI suggestion events and push to org rooms via Socket.IO.

    Creates its own Redis connection so it does not compete with the inbox
    consumer's connection pool.

    Runs a rescan loop every _RESCAN_INTERVAL seconds so new orgs whose
    partitioned streams did not exist at startup are picked up dynamically.
    The subscribe task is only cancelled and restarted when the stream set
    actually changes — steady-state runs are never interrupted mid-delivery.
    """
    redis_url = os.environ.get("EVENT_BUS_URL", "redis://localhost:6379/1")
    redis_client: aioredis.Redis = aioredis.from_url(  # type: ignore[no-untyped-call]
        redis_url, decode_responses=False, max_connections=5
    )

    consumer_name = f"ws-suggest-{node_id}"

    async def _handle_event(event: PycoreEvent) -> None:
        org_id = event.org_id or event.payload.get("org_id", "unknown")
        room = f"org:{org_id}"

        await sio.emit(
            "suggestion_ready",
            {
                "org_id": org_id,
                "message_id": event.payload.get("message_id"),
                "suggestion_id": event.payload.get("suggestion_id"),
            },
            room=room,
            namespace=NAMESPACE,
        )
        WS_MESSAGES_PUSHED_TOTAL.labels(event_type="suggestion_ready").inc()
        logger.info(
            "ws.suggestion_consumer.emit event_id=%s org_id=%s",
            event.event_id,
            org_id,
        )

    stream_keys: list[str] = []
    subscribe_task: asyncio.Task | None = None

    try:
        while True:
            current_keys = await _scan_topic_keys(redis_client, TOPIC_AI_SUGGESTION_READY)
            streams_changed = set(current_keys) != set(stream_keys)
            task_done = subscribe_task is None or subscribe_task.done()

            if streams_changed or task_done:
                if streams_changed:
                    stream_keys = current_keys
                    logger.info(
                        "ws.suggestion_consumer.rescan consumer=%s streams=%s",
                        consumer_name,
                        stream_keys,
                    )
                if subscribe_task is not None and not subscribe_task.done():
                    subscribe_task.cancel()
                    try:
                        await subscribe_task
                    except asyncio.CancelledError:
                        pass
                elif subscribe_task is not None and subscribe_task.done():
                    if not subscribe_task.cancelled():
                        exc = subscribe_task.exception()
                        if exc:
                            logger.error(
                                "ws.suggestion_consumer.subscribe_crashed error=%s — restarting",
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
                logger.info(
                    "ws.suggestion_consumer.starting consumer=%s streams=%s",
                    consumer_name,
                    stream_keys,
                )

            try:
                done, _ = await asyncio.wait(
                    {subscribe_task},
                    timeout=_RESCAN_INTERVAL,
                )
                if done:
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
