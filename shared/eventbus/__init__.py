"""shared.eventbus — Canonical public API for the PyCore EventBus.

This package is the single canonical import point for all application and
worker code.  The implementation lives at shared.core.eventbus; this package
re-exports everything so callers import from the stable public path:

    from shared.eventbus import EventBus, PycoreEvent, get_event_bus
    from shared.eventbus.protocol import EventBus
    from shared.eventbus.schemas import PycoreEvent, TOPIC_INBOX_MESSAGE_RECEIVED

The shared.core.eventbus path remains available as a backward-compatible alias
(existing code will not break), but new code MUST use shared.eventbus.

Canonical import examples
─────────────────────────
    # Protocol type annotation
    from shared.eventbus.protocol import EventBus

    # Event schema + topic constants
    from shared.eventbus.schemas import PycoreEvent, TOPIC_INBOX_MESSAGE_RECEIVED

    # Factory (FastAPI lifespan, Celery tasks)
    from shared.eventbus.factory import get_event_bus, close_event_bus

    # Convenience — all common symbols in one import
    from shared.eventbus import EventBus, PycoreEvent, get_event_bus

Do NOT import from shared.core.eventbus.redis_backend or
shared.core.eventbus.kafka_backend directly — they are internal details.
"""

# Re-export everything from the implementation layer.
from shared.core.eventbus.factory import close_event_bus, get_event_bus
from shared.core.eventbus.kafka_backend import KafkaEventBus
from shared.core.eventbus.protocol import EventBus
from shared.core.eventbus.redis_backend import RedisStreamsEventBus
from shared.core.eventbus.redis_config import (
    check_redis,
    create_redis_pool,
    get_celery_config,
)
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
    # Concrete backends (for isinstance checks only — annotate against EventBus)
    "RedisStreamsEventBus",
    "KafkaEventBus",
]
