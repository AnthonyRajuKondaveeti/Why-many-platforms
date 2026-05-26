"""publisher.py — backward-compatibility shim.

New code should use get_event_bus() from shared.core.eventbus.factory instead
of importing RedisStreamsPublisher directly. This module is preserved so that
existing callsites continue to work during the migration window.

DEPRECATED: Will be removed in Phase 4 once all callsites are migrated.
"""

import warnings

import redis.asyncio as aioredis

from shared.core.eventbus.redis_backend import RedisStreamsEventBus
from shared.core.eventbus.schemas import PycoreEvent


class RedisStreamsPublisher:
    """Deprecated wrapper around RedisStreamsEventBus.publish().

    .. deprecated::
        Use :func:`shared.core.eventbus.factory.get_event_bus` instead.
    """

    def __init__(self, redis_client: aioredis.Redis) -> None:
        warnings.warn(
            "RedisStreamsPublisher is deprecated. "
            "Use get_event_bus() from shared.core.eventbus.factory.",
            DeprecationWarning,
            stacklevel=2,
        )
        self._bus = RedisStreamsEventBus(redis_client, group="_publisher_compat", consumer="pub")

    async def publish(self, topic: str, event: PycoreEvent) -> str:
        """Publish event to the given topic. Delegates to RedisStreamsEventBus."""
        return await self._bus.publish(topic, event)


class KafkaPublisher:
    """Deprecated stub — see KafkaEventBus in kafka_backend.py."""

    async def publish(self, topic: str, event: PycoreEvent) -> str:
        """Not implemented. Raises NotImplementedError."""
        raise NotImplementedError("KafkaPublisher not yet implemented. Use KafkaEventBus.")
