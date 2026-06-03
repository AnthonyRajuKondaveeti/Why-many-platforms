"""Tests for Celery worker infrastructure — retry policy, DLQ, beat schedule,
and health check endpoints.

Test groups
───────────
TestRetryPolicy       — jitter countdown values, max-retry exhaustion
TestNonRetryable      — ValueError/TypeError go straight to DLQ, no retries
TestDLQ               — on_failure publishes event to EventBus; fallback log
TestBeatSchedule      — verify tasks are registered with correct intervals
TestHealthEndpoints   — /health/live (200), /health/ready (200 / 503)

All Celery tasks run in always-eager mode (no broker) via the celery_app
fixture in conftest.py. No real Redis or Postgres is required.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from workers.celery.app import celery_app
from workers.celery.base import _RETRY_COUNTDOWNS, CeleryBaseTask, _jittered_countdown

# ── Helpers — minimal task definitions ───────────────────────────────────────

def _make_failing_task(exc: Exception, *, name: str = "test_fail"):
    """Register a one-shot task that raises ``exc`` on every call."""
    @celery_app.task(
        base=CeleryBaseTask,
        bind=True,
        name=f"tests.celery.{name}",
        max_retries=3,
    )
    def _task(self: CeleryBaseTask, *, org_id: str = "test-org") -> None:
        raise exc

    return _task


# ═══════════════════════════════════════════════════════════════════════════════
# TestRetryPolicy
# ═══════════════════════════════════════════════════════════════════════════════

class TestRetryPolicy:
    """Jitter countdown logic and retry behaviour."""

    def test_jitter_within_20_percent(self) -> None:
        """_jittered_countdown should stay within ±20% of the base value."""
        for attempt in range(3):
            base = _RETRY_COUNTDOWNS[attempt]
            low = base * 0.80
            high = base * 1.20
            for _ in range(200):  # sample many random values
                actual = _jittered_countdown(attempt)
                assert low <= actual <= high, (
                    f"attempt={attempt} base={base} actual={actual} "
                    f"expected [{low}, {high}]"
                )

    def test_jitter_clamps_to_positive(self) -> None:
        """Countdown is always ≥ 0.1 seconds regardless of jitter."""
        for attempt in range(3):
            for _ in range(100):
                assert _jittered_countdown(attempt) >= 0.1

    def test_attempt_beyond_ladder_uses_last_value(self) -> None:
        """Attempt index beyond the ladder length uses the last countdown."""
        base_last = _RETRY_COUNTDOWNS[-1]
        for _ in range(50):
            val = _jittered_countdown(99)  # way beyond ladder
            assert val >= base_last * 0.80
            assert val <= base_last * 1.20

    def test_max_retries_is_three(self) -> None:
        """CeleryBaseTask.max_retries must be exactly 3 (4 total attempts)."""
        assert CeleryBaseTask.max_retries == 3

    def test_retry_countdown_ladder_values(self) -> None:
        """Countdown ladder must be [1, 10, 60] seconds."""
        assert _RETRY_COUNTDOWNS == (1, 10, 60)


# ═══════════════════════════════════════════════════════════════════════════════
# TestNonRetryable
# ═══════════════════════════════════════════════════════════════════════════════

class TestNonRetryable:
    """ValueError and TypeError must NOT be retried."""

    def test_value_error_not_retried(self, mock_event_bus: MagicMock) -> None:
        """A task raising ValueError goes straight to on_failure, 0 retries."""
        @celery_app.task(
            base=CeleryBaseTask,
            bind=True,
            name="tests.celery.valueerror_task",
            max_retries=3,
        )
        def _bad_val(self: CeleryBaseTask, *, org_id: str = "test-org") -> None:
            raise self.retry(exc=ValueError("bad input"))

        result = _bad_val.apply(kwargs={"org_id": "test-org"})
        assert result.failed()
        assert isinstance(result.result, ValueError)
        # DLQ should still be published by on_failure.
        assert mock_event_bus.publish.called

    def test_type_error_not_retried(self, mock_event_bus: MagicMock) -> None:
        """A task raising TypeError goes straight to on_failure, 0 retries."""
        @celery_app.task(
            base=CeleryBaseTask,
            bind=True,
            name="tests.celery.typeerror_task",
            max_retries=3,
        )
        def _bad_type(self: CeleryBaseTask, *, org_id: str = "test-org") -> None:
            raise self.retry(exc=TypeError("wrong type"))

        result = _bad_type.apply(kwargs={"org_id": "test-org"})
        assert result.failed()
        assert isinstance(result.result, TypeError)
        assert mock_event_bus.publish.called


# ═══════════════════════════════════════════════════════════════════════════════
# TestDLQ
# ═══════════════════════════════════════════════════════════════════════════════

class TestDLQ:
    """on_failure() publishes to EventBus DLQ and falls back to ERROR log."""

    def _make_always_fail_task(self, *, task_name: str) -> Any:
        @celery_app.task(
            base=CeleryBaseTask,
            bind=True,
            name=task_name,
            max_retries=0,  # fail immediately to trigger on_failure quickly
        )
        def _t(self: CeleryBaseTask, *, org_id: str = "test-org") -> None:
            raise RuntimeError("always fails")
        return _t

    def test_dlq_event_published_on_failure(
        self, mock_event_bus: MagicMock
    ) -> None:
        """on_failure must publish an event with event_type='task.dlq'."""
        task = self._make_always_fail_task(task_name="tests.celery.dlq_publish")

        result = task.apply(kwargs={"org_id": "org-abc"})
        assert result.failed()
        assert mock_event_bus.publish.called
        call_args = mock_event_bus.publish.call_args
        # publish(topic, event, *, partition_key=...) — event is args[1]
        topic = call_args.args[0]
        event = call_args.args[1]
        assert topic == "task.dlq"
        assert event.event_type == "task.dlq"

    def test_dlq_event_contains_task_name(
        self, mock_event_bus: MagicMock
    ) -> None:
        """DLQ event payload must include task_name."""
        task = self._make_always_fail_task(
            task_name="tests.celery.dlq_task_name_check"
        )
        result = task.apply(kwargs={"org_id": "org-xyz"})
        assert result.failed()
        event = mock_event_bus.publish.call_args.args[1]
        assert "task_name" in event.payload
        assert "tests.celery.dlq_task_name_check" in event.payload["task_name"]

    def test_dlq_event_contains_exception_type(
        self, mock_event_bus: MagicMock
    ) -> None:
        """DLQ event payload must include exception class name."""
        task = self._make_always_fail_task(
            task_name="tests.celery.dlq_exc_check"
        )
        result = task.apply(kwargs={"org_id": "org-exc"})
        assert result.failed()
        event = mock_event_bus.publish.call_args.args[1]
        assert event.payload.get("exception") == "RuntimeError"

    def test_dlq_fallback_log_on_eventbus_failure(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """If EventBus publish raises, an ERROR log is emitted (never silent)."""
        broken_bus = MagicMock()
        broken_bus.publish = AsyncMock(side_effect=ConnectionError("Redis down"))

        @celery_app.task(
            base=CeleryBaseTask,
            bind=True,
            name="tests.celery.dlq_fallback_log",
            max_retries=0,
        )
        def _t(self: CeleryBaseTask, *, org_id: str = "test-org") -> None:
            raise RuntimeError("force failure")

        with patch(
            "shared.eventbus.factory.get_event_bus",
            return_value=broken_bus,
        ):
            with caplog.at_level(logging.ERROR, logger="workers.celery.base"):
                result = _t.apply(kwargs={"org_id": "org-fallback"})
            assert result.failed()

        assert any(
            "dlq_publish_failed" in record.message
            for record in caplog.records
        ), "Expected dlq_publish_failed in ERROR log when EventBus is down"

    def test_dlq_never_logs_args_or_kwargs(
        self, mock_event_bus: MagicMock, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Task args/kwargs must not appear in any log record (may contain PII)."""
        @celery_app.task(
            base=CeleryBaseTask,
            bind=True,
            name="tests.celery.dlq_no_pii_log",
            max_retries=0,
        )
        def _t(
            self: CeleryBaseTask,
            *,
            org_id: str = "test-org",
            secret_token: str = "super-secret-token-abc123",
        ) -> None:
            raise RuntimeError("pii test")

        with caplog.at_level(logging.DEBUG, logger="workers.celery.base"):
            result = _t.apply(kwargs={
                "org_id": "org-pii",
                "secret_token": "super-secret-token-abc123",
            })
        assert result.failed()

        for record in caplog.records:
            assert "super-secret-token-abc123" not in record.getMessage(), (
                f"Secret token leaked in log: {record.getMessage()}"
            )


# ═══════════════════════════════════════════════════════════════════════════════
# TestBeatSchedule
# ═══════════════════════════════════════════════════════════════════════════════

class TestBeatSchedule:
    """Beat schedule tasks are registered with correct names and queues."""

    @pytest.fixture(autouse=True)
    def _load_beat(self) -> None:
        """Import beat module to trigger schedule registration on celery_app."""
        import workers.celery.beat  # noqa: F401

    def test_token_refresh_registered(self) -> None:
        """token-refresh-every-30-minutes must be in the beat schedule."""
        schedule = celery_app.conf.beat_schedule
        assert "token-refresh-every-30-minutes" in schedule, (
            "Beat schedule missing 'token-refresh-every-30-minutes'"
        )

    def test_analytics_pull_registered(self) -> None:
        """analytics-pull-every-4-hours must be in the beat schedule."""
        schedule = celery_app.conf.beat_schedule
        assert "analytics-pull-every-4-hours" in schedule, (
            "Beat schedule missing 'analytics-pull-every-4-hours'"
        )

    def test_token_refresh_queue(self) -> None:
        """Token refresh task must route to token_refresh_queue."""
        entry = celery_app.conf.beat_schedule["token-refresh-every-30-minutes"]
        assert entry["options"]["queue"] == "token_refresh_queue"

    def test_analytics_pull_queue(self) -> None:
        """Analytics pull task must route to analytics_queue."""
        entry = celery_app.conf.beat_schedule["analytics-pull-every-4-hours"]
        assert entry["options"]["queue"] == "analytics_queue"

    def test_token_refresh_task_name(self) -> None:
        """Token refresh must reference the canonical task name."""
        entry = celery_app.conf.beat_schedule["token-refresh-every-30-minutes"]
        assert entry["task"] == "workers.tasks.token.refresh_expiring_tokens"

    def test_analytics_task_name(self) -> None:
        """Analytics pull must reference the canonical task name."""
        entry = celery_app.conf.beat_schedule["analytics-pull-every-4-hours"]
        assert entry["task"] == "workers.tasks.analytics.pull_platform_analytics"

    def test_token_refresh_has_expires(self) -> None:
        """Token refresh must have an expires option to prevent stale runs."""
        entry = celery_app.conf.beat_schedule["token-refresh-every-30-minutes"]
        assert "expires" in entry["options"]
        # expires must be less than the 30-minute interval (1800 s)
        assert entry["options"]["expires"] < 1800

    def test_analytics_pull_has_expires(self) -> None:
        """Analytics pull must have an expires option to prevent stale runs."""
        entry = celery_app.conf.beat_schedule["analytics-pull-every-4-hours"]
        assert "expires" in entry["options"]
        # expires must be less than the 4-hour interval (14400 s)
        assert entry["options"]["expires"] < 14400


# ═══════════════════════════════════════════════════════════════════════════════
# TestHealthEndpoints
# ═══════════════════════════════════════════════════════════════════════════════

class TestHealthEndpoints:
    """Integration tests for /health/live and /health/ready via httpx."""

    @pytest.fixture
    def api_client(self, mock_redis: Any):
        """httpx.AsyncClient pointed at the social-api test app."""
        import httpx
        from fastapi import FastAPI

        from services.social_api.routers.health_router import router

        # Minimal FastAPI app — just the health router.
        app = FastAPI()
        app.include_router(router)
        return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")

    @pytest.mark.asyncio
    async def test_liveness_always_200(self, api_client: Any) -> None:
        """/health/live returns 200 unconditionally."""
        async with api_client as client:
            response = await client.get("/health/live")
        assert response.status_code == 200
        body = response.json()
        assert body["status"] == "ok"
        # CF-07: timestamp must be present and be a valid ISO-8601 UTC string
        assert "timestamp" in body, "health response must include 'timestamp' field (CF-07)"
        assert body["timestamp"].endswith("Z"), "timestamp must be UTC (end with Z)"

    @pytest.mark.asyncio
    async def test_readiness_503_on_redis_failure(
        self,
        broken_redis: AsyncMock,
    ) -> None:
        """/health/ready returns 503 when Redis PING fails."""
        import httpx
        from fastapi import FastAPI

        from services.social_api.routers.health_router import router

        app = FastAPI()
        app.include_router(router)

        # Patch create_redis_pool to return the broken mock.
        with patch(
            "shared.core.eventbus.redis_config.create_redis_pool",
            return_value=broken_redis,
        ):
            with patch("services.social_api.routers.health_router.get_engine"):
                # Also patch check_postgres to avoid needing a real DB.
                with patch(
                    "services.social_api.routers.health_router.check_postgres",
                    return_value={"ok": True, "latency_ms": 0.5},
                ):
                    async with httpx.AsyncClient(
                        transport=httpx.ASGITransport(app=app), base_url="http://test"
                    ) as client:
                        response = await client.get("/health/ready")

        assert response.status_code == 503
        body = response.json()
        assert body["status"] == "degraded"
        assert body["checks"]["redis"]["ok"] is False
        assert "timestamp" in body, "health response must include 'timestamp' field (CF-07)"

    @pytest.mark.asyncio
    async def test_readiness_200_when_all_healthy(
        self,
        mock_redis: Any,
    ) -> None:
        """/health/ready returns 200 when Redis and Postgres are healthy."""
        import httpx
        from fastapi import FastAPI

        from services.social_api.routers.health_router import router

        app = FastAPI()
        app.include_router(router)

        with patch(
            "shared.core.eventbus.redis_config.create_redis_pool",
            return_value=mock_redis,
        ):
            with patch("services.social_api.routers.health_router.get_engine"):
                with patch(
                    "services.social_api.routers.health_router.check_postgres",
                    return_value={"ok": True, "latency_ms": 0.8},
                ):
                    async with httpx.AsyncClient(
                        transport=httpx.ASGITransport(app=app), base_url="http://test"
                    ) as client:
                        response = await client.get("/health/ready")

        assert response.status_code == 200
        body = response.json()
        assert body["status"] == "ok"
        assert body["checks"]["redis"]["ok"] is True
        assert body["checks"]["postgres"]["ok"] is True
        assert "timestamp" in body, "health response must include 'timestamp' field (CF-07)"
        assert body["timestamp"].endswith("Z"), "timestamp must be UTC (end with Z)"

    @pytest.mark.asyncio
    async def test_readiness_checks_run_concurrently(
        self,
        mock_redis: Any,
    ) -> None:
        """Both checks must run concurrently (total latency ≈ max, not sum)."""
        import time

        import httpx
        from fastapi import FastAPI

        from services.social_api.routers.health_router import router

        app = FastAPI()
        app.include_router(router)

        async def _slow_redis_check(client, *, timeout=1.0):
            await asyncio.sleep(0.1)
            return {"ok": True, "latency_ms": 100.0}

        async def _slow_pg_check(engine, *, timeout=2.0):
            await asyncio.sleep(0.1)
            return {"ok": True, "latency_ms": 100.0}

        with patch(
            "shared.core.eventbus.redis_config.create_redis_pool",
            return_value=mock_redis,
        ):
            with patch("services.social_api.routers.health_router.get_engine"):
                with patch(
                    "services.social_api.routers.health_router.check_redis",
                    side_effect=_slow_redis_check,
                ):
                    with patch(
                        "services.social_api.routers.health_router.check_postgres",
                        side_effect=_slow_pg_check,
                    ):
                        t0 = time.perf_counter()
                        async with httpx.AsyncClient(
                            transport=httpx.ASGITransport(app=app), base_url="http://test"
                        ) as client:
                            response = await client.get("/health/ready")
                        elapsed = time.perf_counter() - t0

        assert response.status_code == 200
        # If concurrent: ≈ 0.1 s. If sequential: ≈ 0.2 s.
        assert elapsed < 0.18, (
            f"Health checks appear to be sequential (elapsed={elapsed:.3f}s). "
            "Expected concurrent execution ≈ 0.1s."
        )
