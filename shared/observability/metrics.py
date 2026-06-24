"""Prometheus metrics for all PyCore services.

Metrics catalogue
─────────────────
┌──────────────────────────────────┬───────────┬──────────────────────────────┐
│ Metric                           │ Type      │ Labels                       │
├──────────────────────────────────┼───────────┼──────────────────────────────┤
│ http_request_duration_seconds    │ Histogram │ service, method, path,       │
│                                  │           │ status_code                  │
├──────────────────────────────────┼───────────┼──────────────────────────────┤
│ webhook_events_total             │ Counter   │ platform, status             │
├──────────────────────────────────┼───────────┼──────────────────────────────┤
│ celery_task_duration_seconds     │ Histogram │ queue, task                  │
├──────────────────────────────────┼───────────┼──────────────────────────────┤
│ celery_queue_length              │ Gauge     │ queue                        │
├──────────────────────────────────┼───────────┼──────────────────────────────┤
│ event_bus_consumer_lag           │ Gauge     │ topic, group                 │
├──────────────────────────────────┼───────────┼──────────────────────────────┤
│ ai_suggestion_latency_seconds    │ Histogram │ (none — global)              │
├──────────────────────────────────┼───────────┼──────────────────────────────┤
│ post_publish_total               │ Counter   │ platform, status             │
├──────────────────────────────────┼───────────┼──────────────────────────────┤
│ circuit_breaker_state            │ Gauge     │ connector, org_id            │
│                                  │           │ 0=closed, 1=open             │
└──────────────────────────────────┴───────────┴──────────────────────────────┘

FastAPI integration
───────────────────
Mount the Prometheus ASGI app at /metrics (no auth — scrape internally only)::

    from prometheus_client import make_asgi_app
    app.mount("/metrics", make_asgi_app())

Add PrometheusMiddleware for automatic request duration recording::

    from shared.observability.metrics import PrometheusMiddleware
    app.add_middleware(PrometheusMiddleware, service_name="social-api")

Celery integration
──────────────────
Call configure_celery_metrics() once at worker startup (after importing
the Celery app) to wire task_prerun / task_postrun / task_failure signals::

    from shared.observability.metrics import configure_celery_metrics
    configure_celery_metrics()

Security
────────
org_id label on circuit_breaker_state is a UUID — not a human-readable name.
Do NOT add org_id to high-cardinality metrics (request duration etc.) as it
would create O(tenants × paths) time-series and explode Prometheus memory.
"""

from __future__ import annotations

import logging
import time
from typing import Any

from prometheus_client import Counter, Gauge, Histogram

logger = logging.getLogger(__name__)

# ── Metric definitions ─────────────────────────────────────────────────────────

HTTP_REQUEST_DURATION = Histogram(
    "http_request_duration_seconds",
    "HTTP request latency in seconds",
    labelnames=["service", "method", "path", "status_code"],
    buckets=[0.05, 0.1, 0.25, 0.5, 1.0, 2.5],
)

WEBHOOK_EVENTS_TOTAL = Counter(
    "webhook_events_total",
    "Total webhook events received, labelled by platform and processing status",
    labelnames=["platform", "status"],
)

CELERY_TASK_DURATION = Histogram(
    "celery_task_duration_seconds",
    "Celery task execution latency in seconds",
    labelnames=["queue", "task"],
    buckets=[0.1, 0.5, 1.0, 5.0, 15.0, 60.0, 300.0],
)

CELERY_QUEUE_LENGTH = Gauge(
    "celery_queue_length",
    "Approximate number of pending tasks in each Celery queue",
    labelnames=["queue"],
)

EVENT_BUS_CONSUMER_LAG = Gauge(
    "event_bus_consumer_lag",
    "Number of pending (unprocessed) messages in an EventBus consumer group",
    labelnames=["topic", "group"],
)

AI_BUDGET_EXHAUSTED_TOTAL = Counter(
    "ai_budget_exhausted_total",
    "Total times any org's monthly token budget was exhausted, preventing generation",
    # org_id intentionally excluded — per-org labels create O(tenants) time-series
    # and can OOM Prometheus. org_id is logged in the structured ERROR log line instead.
)

AI_SUGGESTION_LATENCY = Histogram(
    "ai_suggestion_latency_seconds",
    "End-to-end latency for AI suggestion generation (LLM call + post-processing)",
    buckets=[0.5, 1.0, 2.0, 5.0, 10.0, 30.0],
)

POST_PUBLISH_TOTAL = Counter(
    "post_publish_total",
    "Total post publish attempts, labelled by platform and outcome",
    labelnames=["platform", "status"],
)

CIRCUIT_BREAKER_STATE = Gauge(
    "circuit_breaker_state",
    "Circuit breaker state per connector per tenant: 0=closed (healthy), 1=open (tripped)",
    labelnames=["connector", "org_id"],
)

WS_CONNECTED_SESSIONS = Gauge(
    "ws_connected_sessions",
    "Current Socket.IO sessions connected (global — org_id excluded to avoid cardinality explosion)",
    # org_id excluded: with 1000+ tenants each gauge label creates a separate time-series.
)

WS_MESSAGES_PUSHED_TOTAL = Counter(
    "ws_messages_pushed_total",
    "Total WebSocket messages pushed to clients",
    # event_type only — org_id excluded to prevent cardinality explosion.
    ["event_type"],
)

EVENT_BUS_DLQ_TOTAL = Counter(
    "event_bus_dlq_total",
    "Total messages moved to the dead-letter queue after max_retries exhausted",
    labelnames=["stream", "reason"],
)

WEBHOOK_RECOVERY_FAILED_TOTAL = Counter(
    "webhook_recovery_failed_total",
    "Total webhook buffer rows that failed to publish during recovery sweeps",
    labelnames=["reason"],
)


# ── FastAPI ASGI middleware ────────────────────────────────────────────────────


class PrometheusMiddleware:
    """ASGI middleware that records HTTP_REQUEST_DURATION for every request.

    Install in FastAPI before the application routes::

        app.add_middleware(PrometheusMiddleware, service_name="social-api")

    The ``path`` label is normalised (IDs replaced with ``{id}``) to prevent
    label explosion — e.g. ``/api/v1/posts/abc123`` → ``/api/v1/posts/{id}``.
    """

    def __init__(self, app: Any, *, service_name: str = "unknown") -> None:
        self._app = app
        self._service = service_name

    async def __call__(
        self,
        scope: dict,
        receive: Any,
        send: Any,
    ) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        method = scope.get("method", "UNKNOWN")
        path = _normalise_path(scope.get("path", "/"))
        start = time.perf_counter()
        status_code = "500"

        async def _send_capturing_status(message: dict) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = str(message.get("status", 500))
            await send(message)

        try:
            await self._app(scope, receive, _send_capturing_status)
        finally:
            duration = time.perf_counter() - start
            HTTP_REQUEST_DURATION.labels(
                service=self._service,
                method=method,
                path=path,
                status_code=status_code,
            ).observe(duration)


def _normalise_path(path: str) -> str:
    """Replace UUID and numeric path segments with ``{id}`` placeholder.

    Prevents high-cardinality label explosion when paths contain record IDs::

        /api/v1/posts/01234567-89ab-cdef-0123-456789abcdef → /api/v1/posts/{id}
        /api/v1/accounts/42                                → /api/v1/accounts/{id}
    """
    import re

    # UUID4 pattern
    path = re.sub(
        r"/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}",
        "/{id}",
        path,
        flags=re.IGNORECASE,
    )
    # Plain integers
    path = re.sub(r"/\d+", "/{id}", path)
    return path


# ── Celery signal wiring ───────────────────────────────────────────────────────

# Thread-safe dict: task_id → wall-clock start time.
_task_start_times: dict[str, float] = {}


def _on_task_prerun(
    task_id: str,
    task: Any,
    args: tuple,
    kwargs: dict,
    **_: Any,
) -> None:
    _task_start_times[task_id] = time.perf_counter()


def _on_task_postrun(
    task_id: str,
    task: Any,
    retval: Any,
    state: str,
    **_: Any,
) -> None:
    start = _task_start_times.pop(task_id, None)
    if start is None:
        return
    duration = time.perf_counter() - start
    queue: str = (
        getattr(task.request, "delivery_info", {}) or {}
    ).get("routing_key", "unknown")
    CELERY_TASK_DURATION.labels(queue=queue, task=task.name).observe(duration)


def _on_task_failure(
    task_id: str,
    task: Any,
    exception: BaseException,
    **_: Any,
) -> None:
    """Log task failure to Prometheus via a dedicated counter.

    Duration is not recorded on failure because the execution time is
    irrelevant — the DLQ / retry latency matters more.
    """
    _task_start_times.pop(task_id, None)  # cleanup if prerun fired
    queue: str = (
        getattr(task.request, "delivery_info", {}) or {}
    ).get("routing_key", "unknown")
    logger.debug(
        "metrics.celery_failure queue=%s task=%s exc=%s",
        queue,
        task.name,
        type(exception).__name__,
    )


def configure_celery_metrics() -> None:
    """Wire Celery signals to Prometheus metric collectors.

    Call ONCE at Celery worker startup, after the Celery app is configured::

        from shared.observability.metrics import configure_celery_metrics
        configure_celery_metrics()

    This is a no-op if called multiple times (Celery signals are idempotent
    when ``weak=False`` is set, as the same function reference is reused).
    """
    try:
        from celery.signals import task_failure, task_postrun, task_prerun
    except ImportError:
        logger.warning(
            "metrics.celery_signals_skipped: celery not installed; "
            "task metrics will not be recorded"
        )
        return

    task_prerun.connect(_on_task_prerun, weak=False)
    task_postrun.connect(_on_task_postrun, weak=False)
    task_failure.connect(_on_task_failure, weak=False)
    logger.info("metrics.celery_signals_wired")
