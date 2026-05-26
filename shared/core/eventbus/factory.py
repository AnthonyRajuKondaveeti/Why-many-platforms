"""EventBus factory — returns the correct implementation based on EVENT_BUS_BACKEND.

Usage in FastAPI lifespan:

    from shared.core.eventbus.factory import get_event_bus, close_event_bus
    from shared.core.eventbus.redis_config import create_redis_pool

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        redis = create_redis_pool()
        bus = get_event_bus(redis_client=redis)
        app.state.event_bus = bus
        yield
        await close_event_bus(bus)

Zero application code changes when switching backends — only the env var changes.
"""

import os

import redis.asyncio

from shared.core.eventbus.kafka_backend import KafkaEventBus
from shared.core.eventbus.protocol import EventBus
from shared.core.eventbus.redis_backend import RedisStreamsEventBus
from shared.core.eventbus.schemas import (
    # re-export so callers can do: from shared.core.eventbus.factory import TOPIC_*
    TOPIC_AI_REPLY_GENERATED,
    TOPIC_ANALYTICS_SYNCED,
    TOPIC_INBOX_MESSAGE_RECEIVED,
    TOPIC_LEAD_CAPTURED,
    TOPIC_POST_PUBLISHED,
)

__all__ = [
    "get_event_bus",
    "close_event_bus",
    "TOPIC_AI_REPLY_GENERATED",
    "TOPIC_ANALYTICS_SYNCED",
    "TOPIC_INBOX_MESSAGE_RECEIVED",
    "TOPIC_LEAD_CAPTURED",
    "TOPIC_POST_PUBLISHED",
]

_BACKEND_REDIS = "redis_streams"
_BACKEND_KAFKA = "kafka"
_VALID_BACKENDS = {_BACKEND_REDIS, _BACKEND_KAFKA}


def get_event_bus(
    *,
    redis_client: redis.asyncio.Redis | None = None,
    group: str = "pycore-workers",
    consumer: str = "default",
    backend: str | None = None,
) -> EventBus:
    """Return an EventBus instance for the configured backend.

    Args:
        redis_client: Required when backend is redis_streams. If None, an
            unconfigured placeholder is created via create_redis_pool().
        group: Consumer group name. Should be unique per service.
        consumer: Consumer identity within the group. Should be unique per
            process/replica (e.g. include hostname + PID).
        backend: Override EVENT_BUS_BACKEND env var (useful in tests).

    Returns:
        EventBus — either RedisStreamsEventBus or KafkaEventBus.

    Raises:
        ValueError: If EVENT_BUS_BACKEND is set to an unknown value.
    """
    resolved_backend = (
        backend or os.getenv("EVENT_BUS_BACKEND", _BACKEND_REDIS) or _BACKEND_REDIS
    ).lower()

    if resolved_backend not in _VALID_BACKENDS:
        raise ValueError(
            f"Unknown EVENT_BUS_BACKEND={resolved_backend!r}. "
            f"Valid values: {sorted(_VALID_BACKENDS)}"
        )

    if resolved_backend == _BACKEND_KAFKA:
        return KafkaEventBus()

    # redis_streams
    if redis_client is None:
        from shared.core.eventbus.redis_config import create_redis_pool

        redis_client = create_redis_pool()

    return RedisStreamsEventBus(redis_client, group=group, consumer=consumer)


async def close_event_bus(bus: EventBus) -> None:
    """Gracefully close the event bus. Call from the app shutdown path.

    Args:
        bus: The EventBus instance to close. Accepts any EventBus-compatible object.
    """
    await bus.close()
