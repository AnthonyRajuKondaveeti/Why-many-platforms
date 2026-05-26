"""Tests for the observability layer — PII scrubber, trace headers, metrics.

Test groups
───────────
TestPIIScrubber        — strips PII fields at INFO+, preserves at DEBUG
TestTraceIdHeader      — X-Trace-Id appears in HTTP responses
TestPrometheusMetrics  — counters/histograms increment on test requests
TestAlertRules         — alerts.yml parses correctly (promtool or YAML check)
TestLoggingConfig      — configure_logging() sets up JSON output correctly
"""

from __future__ import annotations

import logging
import subprocess
import sys
import time
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

# ─────────────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────────────

_ALERTS_FILE = (
    Path(__file__).resolve().parent.parent.parent
    / "infra" / "prometheus" / "alerts.yml"
)


# ═══════════════════════════════════════════════════════════════════════════════
# TestPIIScrubber
# ═══════════════════════════════════════════════════════════════════════════════

class TestPIIScrubber:
    """PII fields are stripped at INFO level and above, preserved at DEBUG."""

    @pytest.fixture(autouse=True)
    def _configure(self):
        """Configure structlog + logging before each test."""
        from shared.observability.logging import configure_logging
        configure_logging(service_name="test-service", level="DEBUG")

    def _call_processor(self, method: str, event_dict: dict) -> dict:
        from shared.observability.logging import _pii_scrubber
        return _pii_scrubber(None, method, dict(event_dict))

    # ── Stripping at INFO+ ────────────────────────────────────────────────────

    def test_strips_access_token_at_info(self) -> None:
        result = self._call_processor("info", {"access_token": "tok_abc", "event": "x"})
        assert "access_token" not in result

    def test_strips_refresh_token_at_info(self) -> None:
        result = self._call_processor("info", {"refresh_token": "rtok_xyz", "event": "x"})
        assert "refresh_token" not in result

    def test_strips_sender_name_at_info(self) -> None:
        result = self._call_processor("info", {"sender_name": "Alice", "event": "x"})
        assert "sender_name" not in result

    def test_strips_sender_platform_id_at_info(self) -> None:
        result = self._call_processor(
            "info", {"sender_platform_id": "tw_12345", "event": "x"}
        )
        assert "sender_platform_id" not in result

    def test_strips_at_warning_level(self) -> None:
        result = self._call_processor("warning", {"access_token": "tok", "event": "x"})
        assert "access_token" not in result

    def test_strips_at_error_level(self) -> None:
        result = self._call_processor("error", {"access_token": "tok", "event": "x"})
        assert "access_token" not in result

    def test_strips_at_critical_level(self) -> None:
        result = self._call_processor("critical", {"access_token": "tok", "event": "x"})
        assert "access_token" not in result

    # ── Preservation at DEBUG ─────────────────────────────────────────────────

    def test_preserves_access_token_at_debug(self) -> None:
        result = self._call_processor("debug", {"access_token": "tok_abc", "event": "x"})
        assert result["access_token"] == "tok_abc"

    def test_preserves_sender_name_at_debug(self) -> None:
        result = self._call_processor("debug", {"sender_name": "Alice", "event": "x"})
        assert result["sender_name"] == "Alice"

    # ── Safe fields always preserved ──────────────────────────────────────────

    def test_preserves_org_id_at_info(self) -> None:
        result = self._call_processor("info", {"org_id": "org-123", "event": "x"})
        assert result["org_id"] == "org-123"

    def test_preserves_trace_id_at_info(self) -> None:
        result = self._call_processor("info", {"trace_id": "abc123", "event": "x"})
        assert result["trace_id"] == "abc123"

    def test_preserves_event_field_at_info(self) -> None:
        result = self._call_processor("info", {"event": "account.connected"})
        assert result["event"] == "account.connected"

    def test_no_crash_on_missing_pii_fields(self) -> None:
        """Processor must not raise if PII fields are absent."""
        result = self._call_processor("info", {"event": "something"})
        assert result["event"] == "something"

    def test_strips_multiple_pii_fields_at_once(self) -> None:
        result = self._call_processor("info", {
            "access_token": "tok",
            "refresh_token": "rtok",
            "sender_name": "Bob",
            "sender_platform_id": "tw_99",
            "event": "x",
            "org_id": "org-1",
        })
        assert "access_token" not in result
        assert "refresh_token" not in result
        assert "sender_name" not in result
        assert "sender_platform_id" not in result
        assert result["org_id"] == "org-1"  # safe field preserved


# ═══════════════════════════════════════════════════════════════════════════════
# TestTraceIdHeader
# ═══════════════════════════════════════════════════════════════════════════════

class TestTraceIdHeader:
    """X-Trace-Id response header is injected by TraceIdMiddleware."""

    @pytest.fixture
    def test_app(self):
        """Minimal FastAPI app with TraceIdMiddleware."""
        from fastapi import FastAPI
        from fastapi.responses import PlainTextResponse
        from shared.observability.tracing import TraceIdMiddleware

        app = FastAPI()
        app.add_middleware(TraceIdMiddleware)

        @app.get("/ping")
        async def ping():
            return PlainTextResponse("pong")

        return app

    @pytest.mark.asyncio
    async def test_trace_id_present_when_span_active(self, test_app) -> None:
        """X-Trace-Id header must appear when an OTel span is active."""
        import httpx
        from opentelemetry import trace
        from opentelemetry.sdk.trace import TracerProvider

        # Set up a real tracer provider (no exporter needed for header test).
        provider = TracerProvider()
        trace.set_tracer_provider(provider)
        tracer = trace.get_tracer("test")

        with tracer.start_as_current_span("test-span"):
            async with httpx.AsyncClient(app=test_app, base_url="http://test") as client:
                response = await client.get("/ping")

        assert "x-trace-id" in response.headers, (
            "X-Trace-Id header missing from response when span is active"
        )
        trace_id = response.headers["x-trace-id"]
        assert len(trace_id) == 32, f"Expected 32-char hex trace ID, got: {trace_id!r}"
        assert all(c in "0123456789abcdef" for c in trace_id), (
            f"Trace ID is not valid hex: {trace_id!r}"
        )

    @pytest.mark.asyncio
    async def test_no_trace_id_without_span(self, test_app) -> None:
        """No X-Trace-Id header when no OTel span is active (NOOP provider)."""
        import httpx
        from opentelemetry import trace
        from opentelemetry.trace import NonRecordingSpan, INVALID_SPAN_CONTEXT

        # Use the default NOOP provider (no active span).
        trace.set_tracer_provider(trace.ProxyTracerProvider())

        async with httpx.AsyncClient(app=test_app, base_url="http://test") as client:
            response = await client.get("/ping")

        # Header should be absent (no valid span context).
        assert "x-trace-id" not in response.headers, (
            "X-Trace-Id should not appear without an active span"
        )


# ═══════════════════════════════════════════════════════════════════════════════
# TestPrometheusMetrics
# ═══════════════════════════════════════════════════════════════════════════════

class TestPrometheusMetrics:
    """Prometheus metrics increment correctly on requests and events."""

    def test_http_request_duration_observes_on_request(self) -> None:
        """PrometheusMiddleware must record HTTP_REQUEST_DURATION on each request."""
        import asyncio

        from fastapi import FastAPI
        from fastapi.responses import PlainTextResponse
        from prometheus_client import REGISTRY
        from shared.observability.metrics import HTTP_REQUEST_DURATION, PrometheusMiddleware

        app = FastAPI()
        app.add_middleware(PrometheusMiddleware, service_name="test-svc")

        @app.get("/test-endpoint")
        async def _():
            return PlainTextResponse("ok")

        # Record initial sample count.
        def _count() -> float:
            samples = HTTP_REQUEST_DURATION.collect()
            for metric in samples:
                for sample in metric.samples:
                    if (
                        sample.name.endswith("_count")
                        and sample.labels.get("service") == "test-svc"
                        and sample.labels.get("path") == "/test-endpoint"
                    ):
                        return sample.value
            return 0.0

        before = _count()

        import httpx
        async def _make_request():
            async with httpx.AsyncClient(app=app, base_url="http://test") as c:
                await c.get("/test-endpoint")

        asyncio.get_event_loop().run_until_complete(_make_request())

        after = _count()
        assert after == before + 1, (
            f"Expected HTTP_REQUEST_DURATION count to increase by 1, "
            f"was {before} → {after}"
        )

    def test_webhook_counter_increments(self) -> None:
        """WEBHOOK_EVENTS_TOTAL must increment when .labels().inc() is called."""
        from prometheus_client import REGISTRY
        from shared.observability.metrics import WEBHOOK_EVENTS_TOTAL

        def _get_count(platform: str, status: str) -> float:
            for metric in WEBHOOK_EVENTS_TOTAL.collect():
                for sample in metric.samples:
                    if (
                        sample.name.endswith("_total")
                        and sample.labels.get("platform") == platform
                        and sample.labels.get("status") == status
                    ):
                        return sample.value
            return 0.0

        before = _get_count("twitter", "success")
        WEBHOOK_EVENTS_TOTAL.labels(platform="twitter", status="success").inc()
        after = _get_count("twitter", "success")
        assert after == before + 1

    def test_circuit_breaker_gauge_sets_value(self) -> None:
        """CIRCUIT_BREAKER_STATE must reflect set() value."""
        from shared.observability.metrics import CIRCUIT_BREAKER_STATE

        CIRCUIT_BREAKER_STATE.labels(connector="twitter", org_id="org-test").set(1)

        for metric in CIRCUIT_BREAKER_STATE.collect():
            for sample in metric.samples:
                if (
                    sample.labels.get("connector") == "twitter"
                    and sample.labels.get("org_id") == "org-test"
                ):
                    assert sample.value == 1.0
                    return
        pytest.fail("CIRCUIT_BREAKER_STATE sample not found after set()")

    def test_path_normalisation_strips_uuids(self) -> None:
        """_normalise_path must replace UUIDs with {id}."""
        from shared.observability.metrics import _normalise_path

        path = "/api/v1/posts/01234567-89ab-cdef-0123-456789abcdef"
        assert _normalise_path(path) == "/api/v1/posts/{id}"

    def test_path_normalisation_strips_integers(self) -> None:
        from shared.observability.metrics import _normalise_path

        assert _normalise_path("/api/v1/accounts/42") == "/api/v1/accounts/{id}"

    def test_path_normalisation_preserves_named_segments(self) -> None:
        from shared.observability.metrics import _normalise_path

        assert _normalise_path("/api/v1/inbox") == "/api/v1/inbox"
        assert _normalise_path("/health/ready") == "/health/ready"


# ═══════════════════════════════════════════════════════════════════════════════
# TestAlertRules
# ═══════════════════════════════════════════════════════════════════════════════

class TestAlertRules:
    """Alert rules YAML is structurally valid."""

    def test_alerts_file_exists(self) -> None:
        """The alerts.yml file must exist at the expected path."""
        assert _ALERTS_FILE.exists(), (
            f"alerts.yml not found at {_ALERTS_FILE}"
        )

    def test_alerts_yaml_parses(self) -> None:
        """alerts.yml must be valid YAML with the expected top-level keys."""
        import yaml

        content = _ALERTS_FILE.read_text(encoding="utf-8")
        data = yaml.safe_load(content)
        assert isinstance(data, dict), "alerts.yml root must be a YAML mapping"
        assert "groups" in data, "alerts.yml must have a 'groups' key"
        assert isinstance(data["groups"], list), "'groups' must be a list"
        assert len(data["groups"]) > 0, "'groups' must not be empty"

    def test_all_groups_have_rules(self) -> None:
        """Every alert group must contain at least one rule."""
        import yaml

        data = yaml.safe_load(_ALERTS_FILE.read_text(encoding="utf-8"))
        for group in data["groups"]:
            assert "rules" in group, f"Group '{group.get('name')}' has no 'rules' key"
            assert len(group["rules"]) > 0, (
                f"Group '{group.get('name')}' has an empty rules list"
            )

    def test_required_alerts_defined(self) -> None:
        """The five mandatory alerts from the spec must all be present."""
        import yaml

        data = yaml.safe_load(_ALERTS_FILE.read_text(encoding="utf-8"))
        alert_names = {
            rule["alert"]
            for group in data["groups"]
            for rule in group["rules"]
            if "alert" in rule
        }
        required = {
            "ApiP99LatencyWarning",
            "WebhookErrorRateCritical",
            "ConsumerLagWarning",
            "DlqDepthWarning",
            "CircuitBreakerOpenWarning",
        }
        missing = required - alert_names
        assert not missing, (
            f"Required alerts missing from alerts.yml: {missing}\n"
            f"Defined alerts: {alert_names}"
        )

    def test_all_alerts_have_annotations(self) -> None:
        """Every alert rule must have a summary annotation."""
        import yaml

        data = yaml.safe_load(_ALERTS_FILE.read_text(encoding="utf-8"))
        for group in data["groups"]:
            for rule in group.get("rules", []):
                if "alert" not in rule:
                    continue  # recording rule, skip
                annotations = rule.get("annotations", {})
                assert "summary" in annotations, (
                    f"Alert '{rule['alert']}' is missing 'annotations.summary'"
                )

    def test_promtool_validates_rules(self) -> None:
        """If promtool is installed, validate rules with the real tool."""
        result = subprocess.run(
            ["promtool", "check", "rules", str(_ALERTS_FILE)],
            capture_output=True,
            text=True,
        )
        if result.returncode != 0 and (
            "not found" in result.stderr.lower()
            or "no such file" in result.stderr.lower()
            or result.returncode == 127  # command not found
        ):
            pytest.skip("promtool not installed — skipping promtool validation")

        assert result.returncode == 0, (
            f"promtool check rules failed:\nSTDOUT: {result.stdout}\nSTDERR: {result.stderr}"
        )


# ═══════════════════════════════════════════════════════════════════════════════
# TestLoggingConfig
# ═══════════════════════════════════════════════════════════════════════════════

class TestLoggingConfig:
    """configure_logging() sets up JSON output and trace context injection."""

    def test_configure_logging_sets_root_handler(self) -> None:
        """After configure_logging(), the root logger must have exactly one handler."""
        from shared.observability.logging import configure_logging
        configure_logging(service_name="test-svc", level="INFO")
        root = logging.getLogger()
        assert len(root.handlers) == 1

    def test_get_logger_returns_stdlib_logger(self) -> None:
        """get_logger() must return a logging.Logger instance."""
        from shared.observability.logging import get_logger
        logger = get_logger("test.module")
        assert isinstance(logger, logging.Logger)

    def test_bind_and_clear_context(self) -> None:
        """bind_request_context / clear_request_context must not raise."""
        from shared.observability.logging import bind_request_context, clear_request_context
        bind_request_context(org_id="org-abc", request_id="req-123")
        clear_request_context()

    def test_add_trace_context_with_no_span(self) -> None:
        """_add_trace_context must set empty strings when no span is active."""
        from shared.observability.logging import _add_trace_context
        event = {"event": "test"}
        result = _add_trace_context(None, "info", event)
        assert "trace_id" in result
        assert "span_id" in result
        # Both should be empty strings or valid hex — empty when no active span.
        assert result["trace_id"] == "" or len(result["trace_id"]) == 32

    def test_add_trace_context_with_active_span(self) -> None:
        """_add_trace_context must populate trace_id when a span is active."""
        from opentelemetry import trace
        from opentelemetry.sdk.trace import TracerProvider
        from shared.observability.logging import _add_trace_context

        provider = TracerProvider()
        trace.set_tracer_provider(provider)
        tracer = trace.get_tracer("test")

        with tracer.start_as_current_span("test"):
            event = {"event": "test"}
            result = _add_trace_context(None, "info", event)

        assert result["trace_id"] != "", "trace_id must be non-empty with active span"
        assert len(result["trace_id"]) == 32, "trace_id must be 32-char hex"
        assert result["span_id"] != "", "span_id must be non-empty with active span"
        assert len(result["span_id"]) == 16, "span_id must be 16-char hex"
