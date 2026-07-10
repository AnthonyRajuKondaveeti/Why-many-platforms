"""CeleryBaseTask — base class for all PyCore worker tasks.

Every task in workers/tasks/ should inherit from this class instead of
celery.Task directly.

Features
────────
1. Structured logging on start / success / failure (no PII in log lines).
2. Jitter retry: countdowns are [1, 10, 60] seconds ±20% random jitter to
   prevent thundering-herd when many tasks fail simultaneously.
3. DLQ on permanent failure: on_failure() publishes a dead-letter event via
   EventBus so operations can inspect and replay without digging into Redis.
4. Hard non-retry list: ValueError and TypeError are programming errors —
   retrying them would loop forever. They go straight to DLQ.

Retry policy
────────────
max_retries  = 3     (4 total attempts: 1 original + 3 retries)
countdowns   = [1, 10, 60] seconds (with ±20% jitter per attempt)
After the 3rd retry, on_failure() fires and the message is NOT re-queued.

DLQ event schema (published to EventBus topic "task.dlq")
──────────────────────────────────────────────────────────
{
  "event_type": "task.dlq",
  "org_id":     "<org_id from task kwargs, or 'unknown'>",
  "task_id":    "<celery task id>",
  "task_name":  "<task qualified name>",
  "queue":      "<destination queue>",
  "exception":  "<ExceptionClassName>",
  "retries":    <int>,
}

Payload details (args/kwargs) are intentionally EXCLUDED — they may
contain OAuth tokens, message bodies, or other PII.

Usage
─────
    from workers.celery.base import CeleryBaseTask
    from workers.celery.app import celery_app

    @celery_app.task(
        base=CeleryBaseTask,
        bind=True,
        queue="publishing_queue",
        name="workers.tasks.publishing.publish_post",
    )
    def publish_post(self: CeleryBaseTask, *, post_id: str, org_id: str) -> dict:
        ...
        # To retry from inside the task:
        try:
            result = call_platform_api(post_id)
        except RateLimitError as exc:
            raise self.retry(exc=exc)  # countdown auto-computed from attempt
        return {"status": "published", "post_id": post_id}
"""

from __future__ import annotations

import asyncio
import logging
import os
import secrets
from typing import Any

import redis.asyncio as _aioredis
from celery import Task

from workers.celery.async_setup import run_async

logger = logging.getLogger(__name__)

# ── Retry countdown ladder (seconds) ─────────────────────────────────────────
# Index 0 = first retry, index 1 = second retry, index 2 = third (final) retry.
_RETRY_COUNTDOWNS: tuple[int, ...] = (1, 10, 60)

# ± this fraction of the base countdown is added as jitter.
_JITTER_FRACTION: float = 0.20

# Exception types that are programming errors — never retry, go straight to DLQ.
_NO_RETRY_EXCEPTIONS: tuple[type[BaseException], ...] = (ValueError, TypeError)

# EventBus topic for dead-letter events.
_DLQ_TOPIC: str = "task.dlq"

# Module-level singleton Redis client for DLQ publishing.
# Created once per worker process (small pool — DLQ events are rare).
# Using a singleton prevents the N-connection burst that occurred when
# _async_publish_dlq created a new connection per call.
_dlq_redis: _aioredis.Redis | None = None


def _get_dlq_redis() -> _aioredis.Redis:
    global _dlq_redis
    if _dlq_redis is None:
        url = os.environ.get("EVENT_BUS_URL", "redis://localhost:6379/0")
        _dlq_redis = _aioredis.from_url(url, decode_responses=False, max_connections=2)
    return _dlq_redis


def _jittered_countdown(attempt: int) -> float:
    """Return a countdown in seconds with ±20% random jitter.

    Args:
        attempt: 0-based retry attempt index (0 = first retry).

    Returns:
        Float seconds, clamped to [0.1, ∞).
    """
    index = min(attempt, len(_RETRY_COUNTDOWNS) - 1)
    base = _RETRY_COUNTDOWNS[index]
    jitter = base * _JITTER_FRACTION * (2 * secrets.SystemRandom().random() - 1)  # ∈ [-20%, +20%]
    return max(0.1, base + jitter)


class CeleryBaseTask(Task):
    """Base Celery task with logging, jitter retry, and DLQ on terminal failure.

    Subclass via the ``base=CeleryBaseTask`` argument to @celery_app.task.
    Always use ``bind=True`` so ``self`` is the task instance.
    """

    # Celery reads these at class level.
    max_retries: int = 3
    # Don't set a fixed countdown here — we compute it per-attempt in retry().
    default_retry_delay: int = 1

    # ── Lifecycle hooks ───────────────────────────────────────────────────────

    def before_start(
        self,
        task_id: str,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> None:
        """Log task start. Never log args/kwargs — they may contain PII."""
        logger.info(
            "task.start task_id=%s task=%s attempt=%s queue=%s",
            task_id,
            self.name,
            self.request.retries,
            self.request.delivery_info.get("routing_key", "unknown"),
        )

    def on_success(
        self,
        retval: Any,
        task_id: str,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> None:
        """Log task success. retval is logged only as its type, not content."""
        logger.info(
            "task.success task_id=%s task=%s result_type=%s",
            task_id,
            self.name,
            type(retval).__name__,
        )

    def on_retry(
        self,
        exc: BaseException,
        task_id: str,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        einfo: Any,
    ) -> None:
        """Log retry attempt with exception class (not message — may contain PII)."""
        logger.warning(
            "task.retry task_id=%s task=%s attempt=%s/%s exception=%s",
            task_id,
            self.name,
            self.request.retries,
            self.max_retries,
            type(exc).__name__,
        )

    def on_failure(
        self,
        exc: BaseException,
        task_id: str,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        einfo: Any,
    ) -> None:
        """Permanent failure handler — publishes DLQ event and logs.

        This fires AFTER all retries are exhausted (or immediately for
        non-retryable exceptions like ValueError/TypeError).

        DLQ publish is attempted synchronously via run_async(). If it
        fails (e.g. Redis is down) we fall back to a structured ERROR log
        so the event is at minimum captured in the log aggregator.
        """
        org_id: str = kwargs.get("org_id", "unknown")
        queue: str = self.request.delivery_info.get("routing_key", "unknown")

        logger.error(
            "task.failed task_id=%s task=%s queue=%s org_id=%s exception=%s retries=%s",
            task_id,
            self.name,
            queue,
            org_id,
            type(exc).__name__,
            self.request.retries,
        )

        dlq_payload: dict[str, Any] = {
            "task_id": task_id,
            "task_name": self.name,
            "queue": queue,
            "org_id": org_id,
            "exception": type(exc).__name__,
            "retries": self.request.retries,
        }

        self._publish_dlq(org_id=org_id, payload=dlq_payload)

    # ── Retry helper ──────────────────────────────────────────────────────────

    def retry(  # type: ignore[override]
        self,
        args: tuple[Any, ...] | None = None,
        kwargs: dict[str, Any] | None = None,
        exc: BaseException | None = None,
        throw: bool = True,
        eta: Any = None,
        countdown: float | None = None,
        max_retries: int | None = None,
        **options: Any,
    ) -> Any:
        """Retry with jitter countdown, refusing ValueError/TypeError.

        Callers inside a task body should use::

            raise self.retry(exc=exc)

        The countdown is automatically derived from the current attempt index
        unless overridden with ``countdown=``.
        """
        # Hard non-retry: programming errors should not loop.
        if exc is not None and isinstance(exc, _NO_RETRY_EXCEPTIONS):
            logger.error(
                "task.no_retry task_id=%s task=%s exception=%s "
                "(non-retryable exception type)",
                self.request.id,
                self.name,
                type(exc).__name__,
            )
            # Re-raise without retrying — Celery will call on_failure.
            if throw:
                raise exc
            return

        # Compute jitter countdown if caller did not specify one.
        if countdown is None and eta is None:
            countdown = _jittered_countdown(self.request.retries)

        return super().retry(
            args=args,
            kwargs=kwargs,
            exc=exc,
            throw=throw,
            eta=eta,
            countdown=countdown,
            max_retries=max_retries,
            **options,
        )

    # ── Internal helpers ──────────────────────────────────────────────────────

    def _publish_dlq(self, *, org_id: str, payload: dict[str, Any]) -> None:
        """Publish a DLQ event to the EventBus.

        Uses run_async() — reuses the persistent worker loop when available,
        falls back to asyncio.run() in beat/test contexts.
        Falls back to ERROR log if the publish fails so the event is
        never silently dropped.
        """
        try:
            run_async(
                asyncio.wait_for(
                    self._async_publish_dlq(org_id=org_id, payload=payload),
                    timeout=10.0,  # never block the worker thread more than 10 s on Redis outage
                )
            )
        except Exception as pub_exc:
            # EventBus is degraded — log as structured ERROR so log
            # aggregation (Loki/Datadog) can alert on dlq_publish_failed.
            logger.error(
                "task.dlq_publish_failed task_name=%s org_id=%s "
                "payload=%s publish_error=%s",
                payload.get("task_name"),
                org_id,
                payload,          # safe: no user PII in dlq_payload
                type(pub_exc).__name__,
            )

    async def _async_publish_dlq(
        self, *, org_id: str, payload: dict[str, Any]
    ) -> None:
        """Async DLQ publish — called via run_async() from _publish_dlq.

        Uses the module-level _dlq_redis singleton so a burst of task failures
        does not open hundreds of short-lived Redis connections.
        """
        from shared.eventbus.factory import get_event_bus  # noqa: PLC0415
        from shared.eventbus.schemas import PycoreEvent  # noqa: PLC0415

        bus = get_event_bus(redis_client=_get_dlq_redis())
        event = PycoreEvent(
            event_type=_DLQ_TOPIC,
            org_id=org_id,
            payload=payload,
        )
        await bus.publish(_DLQ_TOPIC, event, partition_key=org_id)
        logger.info(
            "task.dlq_published task_name=%s org_id=%s",
            payload.get("task_name"),
            org_id,
        )
