"""consumer.py — backward-compatibility shim.

New code should use get_event_bus() from shared.core.eventbus.factory and call
bus.subscribe() directly instead of instantiating RedisStreamsConsumer. This
module is preserved so that existing callsites continue to work during the
migration window.

DEPRECATED: Will be removed in Phase 4 once all callsites are migrated.
"""

import warnings
from collections.abc import Awaitable, Callable

import redis.asyncio as aioredis

from shared.core.eventbus.redis_backend import RedisStreamsEventBus
from shared.core.eventbus.schemas import PycoreEvent


class RedisStreamsConsumer:
    """Deprecated wrapper around RedisStreamsEventBus.subscribe().

    .. deprecated::
        Use :func:`shared.core.eventbus.factory.get_event_bus` and call
        ``bus.subscribe()`` instead.

    The old ``consume(stream_key, handler)`` API is preserved via a thin
    delegation layer. Note that the new backend uses the richer subscribe()
    interface with multi-topic support and DLQ routing; callers using consume()
    directly will not get DLQ routing until they migrate to subscribe().
    """

    def __init__(self, redis_client: aioredis.Redis, group: str, consumer: str) -> None:
        warnings.warn(
            "RedisStreamsConsumer is deprecated. "
            "Use get_event_bus() from shared.core.eventbus.factory and call subscribe().",
            DeprecationWarning,
            stacklevel=2,
        )
        self._bus = RedisStreamsEventBus(redis_client, group=group, consumer=consumer)
        self._group = group
        self._consumer = consumer

    async def consume(
        self,
        stream_key: str,
        handler: Callable[[PycoreEvent], Awaitable[None]],
        block_ms: int = 5000,
    ) -> None:
        """Long-poll for messages, calling handler(event: PycoreEvent) for each.

        Delegates to RedisStreamsEventBus.subscribe() with a single-topic list.
        Runs until the enclosing asyncio task is cancelled.

        Args:
            stream_key: The full Redis stream key (topic + partition suffix) to
                consume from. For the new API this is treated as a pre-keyed topic.
            handler: Async callable invoked for each successfully deserialised event.
            block_ms: Milliseconds to block on XREADGROUP awaiting new messages.
        """
        await self._bus.subscribe(
            topics=[stream_key],
            group=self._group,
            consumer_name=self._consumer,
            handler=handler,
            block_ms=block_ms,
        )
