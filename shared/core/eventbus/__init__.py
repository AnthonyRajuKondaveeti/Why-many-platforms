"""shared.core.eventbus — Public API for the PyCore EventBus.

This is the single import point for all application code. Import from here
rather than from the individual submodules to insulate callsites from internal
restructuring.

Typical usage::

    from shared.core.eventbus import (
        EventBus,
        PycoreEvent,
        get_event_bus,
        close_event_bus,
        TOPIC_INBOX_MESSAGE_RECEIVED,
    )

For FastAPI lifespan setup see shared.core.eventbus.factory module docstring.
For Redis connection tuning see shared.core.eventbus.redis_config module docstring.
"""

from shared.core.eventbus.factory import close_event_bus, get_event_bus
from shared.core.eventbus.kafka_backend import KafkaEventBus
from shared.core.eventbus.protocol import EventBus
from shared.core.eventbus.redis_backend import RedisStreamsEventBus
from shared.core.eventbus.redis_config import check_redis, create_redis_pool, get_celery_config
from shared.core.eventbus.schemas import (
    TOPIC_ACCOUNT_DISCONNECTED,
    TOPIC_AI_REPLY_GENERATED,
    TOPIC_ANALYTICS_SYNCED,
    TOPIC_INBOX_MESSAGE_RECEIVED,
    TOPIC_LEAD_CAPTURED,
    TOPIC_POST_PUBLISHED,
    TOPIC_TOKEN_REFRESHED,
    PycoreEvent,
)

__all__ = [
    # Protocol
    "EventBus",
    # Schemas and topics
    "PycoreEvent",
    "TOPIC_INBOX_MESSAGE_RECEIVED",
    "TOPIC_POST_PUBLISHED",
    "TOPIC_ANALYTICS_SYNCED",
    "TOPIC_LEAD_CAPTURED",
    "TOPIC_AI_REPLY_GENERATED",
    "TOPIC_TOKEN_REFRESHED",
    "TOPIC_ACCOUNT_DISCONNECTED",
    # Factory
    "get_event_bus",
    "close_event_bus",
    # Redis config helpers
    "create_redis_pool",
    "check_redis",
    "get_celery_config",
    # Concrete backends (for isinstance checks and type stubs only)
    "RedisStreamsEventBus",
    "KafkaEventBus",
]
