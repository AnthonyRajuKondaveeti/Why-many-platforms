"""shared.eventbus.factory — EventBus factory re-export.

Canonical import path for the factory:

    from shared.eventbus.factory import get_event_bus, close_event_bus

FastAPI lifespan usage:

    from shared.eventbus.factory import get_event_bus, close_event_bus
    from shared.eventbus.redis_config import create_redis_pool

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        redis = create_redis_pool()
        bus = get_event_bus(redis_client=redis)
        app.state.event_bus = bus
        yield
        await close_event_bus(bus)

Implementation lives at shared.core.eventbus.factory.
"""

from shared.core.eventbus.factory import (  # noqa: F401
    TOPIC_AI_REPLY_GENERATED,
    TOPIC_ANALYTICS_SYNCED,
    TOPIC_INBOX_MESSAGE_RECEIVED,
    TOPIC_LEAD_CAPTURED,
    TOPIC_POST_PUBLISHED,
    close_event_bus,
    get_event_bus,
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
