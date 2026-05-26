"""shared.eventbus.redis_config — Redis connection helpers re-export.

Canonical import path for Redis pool creation and Celery config:

    from shared.eventbus.redis_config import create_redis_pool, get_celery_config

Implementation lives at shared.core.eventbus.redis_config.
"""

from shared.core.eventbus.redis_config import (  # noqa: F401
    celery_broker_url,
    celery_result_backend_url,
    check_redis,
    create_redis_pool,
    get_celery_config,
)

__all__ = [
    "create_redis_pool",
    "check_redis",
    "get_celery_config",
    "celery_broker_url",
    "celery_result_backend_url",
]
