"""shared.observability — centralised observability layer.

Public API (imported by every service at startup):

    from shared.observability.tracing import configure_tracing, TraceIdMiddleware
    from shared.observability.logging import configure_logging, get_logger
    from shared.observability.metrics import (
        HTTP_REQUEST_DURATION,
        WEBHOOK_EVENTS_TOTAL,
        CELERY_TASK_DURATION,
        EVENT_BUS_CONSUMER_LAG,
        AI_SUGGESTION_LATENCY,
        POST_PUBLISH_TOTAL,
        CIRCUIT_BREAKER_STATE,
        configure_celery_metrics,
        PrometheusMiddleware,
    )

Startup sequence (every service main.py):

    configure_tracing(service_name="social-api")   # 1st — sets global tracer
    configure_logging(service_name="social-api")   # 2nd — uses tracer for trace_id
    configure_celery_metrics()                     # Celery workers only
"""
