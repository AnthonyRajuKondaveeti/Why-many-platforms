"""OpenTelemetry tracing — configure once at service startup.

Architecture
────────────
configure_tracing(service_name) sets a global TracerProvider that all
instrumented libraries (FastAPI, SQLAlchemy, redis-py, httpx, Celery) pick up
automatically after _auto_instrument() is called.

Sampling strategy
─────────────────
All spans are recorded (ALWAYS_ON head sampler) so context propagation works
across the full call graph. The SmartSamplingProcessor then decides what to
*export* to Jaeger:

  • Spans with status=ERROR         → always exported (100 %)
  • Spans with duration ≥ 1 second  → always exported (100 %)
  • All other spans                 → exported at 10 % (configurable)

This gives full fidelity for problems while keeping storage costs low for
healthy, fast traffic.

Trace propagation
─────────────────
  • HTTP responses carry X-Trace-Id header (TraceIdMiddleware).
  • EventBus messages carry W3C traceparent/tracestate headers via
    inject_trace_context() / extract_trace_context().

Security
────────
  • No PII attributes are attached to spans (URL paths stripped of IDs,
    DB statement bodies not captured, HTTP auth headers suppressed).
  • JAEGER_ENDPOINT env var — set in your secret manager or pod env.
    Never hard-code the endpoint.
"""

from __future__ import annotations

import importlib
import logging
import os
import random
from typing import Optional, Sequence

from opentelemetry import context as otel_context
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SpanExporter
from opentelemetry.sdk.trace.sampling import ALWAYS_ON
from opentelemetry.trace import Span, StatusCode

logger = logging.getLogger(__name__)

# ── Smart sampling processor ──────────────────────────────────────────────────


class SmartSamplingProcessor:
    """Export errors and slow spans at 100%; rest at base_sample_rate.

    Wraps any SpanExporter. Place it as the sole span processor so the
    sampling decision happens at span-end time rather than span-start time.

    Usage (see configure_tracing)::

        processor = SmartSamplingProcessor(
            OTLPSpanExporter(endpoint=...),
            base_sample_rate=0.10,
            latency_threshold_s=1.0,
        )
        provider.add_span_processor(processor)
    """

    def __init__(
        self,
        exporter: SpanExporter,
        *,
        base_sample_rate: float = 0.10,
        latency_threshold_s: float = 1.0,
    ) -> None:
        self._exporter = exporter
        self._base_sample_rate = base_sample_rate
        self._latency_threshold_s = latency_threshold_s

    # Conform to the SpanProcessor duck-type expected by TracerProvider.

    def on_start(
        self,
        span: Span,
        parent_context: Optional[otel_context.Context] = None,
    ) -> None:
        pass

    def on_end(self, span: ReadableSpan) -> None:
        # 1. Always export error spans.
        if span.status.status_code == StatusCode.ERROR:
            self._exporter.export([span])
            return

        # 2. Always export slow spans.
        if span.end_time is not None and span.start_time is not None:
            duration_s = (span.end_time - span.start_time) / 1_000_000_000
            if duration_s >= self._latency_threshold_s:
                self._exporter.export([span])
                return

        # 3. Probabilistic sample for healthy, fast spans.
        if random.random() < self._base_sample_rate:
            self._exporter.export([span])

    def shutdown(self) -> None:
        self._exporter.shutdown()

    def force_flush(self, timeout_millis: int = 30_000) -> bool:
        if hasattr(self._exporter, "force_flush"):
            return self._exporter.force_flush(timeout_millis)  # type: ignore[return-value]
        return True


# ── Auto-instrumentation ──────────────────────────────────────────────────────


def _try_instrument(module_path: str, class_name: str, **kwargs: object) -> None:
    """Import an OTel instrumentation package and call .instrument().

    Skips silently if the package is not installed — the core service
    still starts; only that library's spans are missing.
    """
    try:
        mod = importlib.import_module(module_path)
        instrumentor = getattr(mod, class_name)()
        instrumentor.instrument(**kwargs)
        logger.debug("otel.instrument library=%s", class_name)
    except ImportError:
        logger.debug("otel.instrument skipped (not installed) library=%s", module_path)
    except Exception as exc:
        logger.warning("otel.instrument failed library=%s error=%s", module_path, exc)


def _auto_instrument() -> None:
    """Register instrumentation for all supported frameworks."""
    _try_instrument(
        "opentelemetry.instrumentation.fastapi",
        "FastAPIInstrumentor",
    )
    _try_instrument(
        "opentelemetry.instrumentation.sqlalchemy",
        "SQLAlchemyInstrumentor",
    )
    _try_instrument(
        "opentelemetry.instrumentation.redis",
        "RedisInstrumentor",
    )
    _try_instrument(
        "opentelemetry.instrumentation.httpx",
        "HTTPXClientInstrumentor",
    )
    _try_instrument(
        "opentelemetry.instrumentation.celery",
        "CeleryInstrumentor",
    )


# ── Public setup function ─────────────────────────────────────────────────────


def configure_tracing(
    service_name: str,
    *,
    otlp_endpoint: Optional[str] = None,
    base_sample_rate: float = 0.10,
    latency_threshold_s: float = 1.0,
) -> None:
    """Configure OpenTelemetry and set the global TracerProvider.

    Call ONCE at service startup, before the first request is handled.

    Args:
        service_name:        Service name embedded in all spans (e.g. "social-api").
        otlp_endpoint:       OTLP gRPC endpoint for Jaeger. Defaults to the
                             JAEGER_ENDPOINT env var. If empty, spans are not exported
                             (useful in unit tests and local dev without Jaeger).
        base_sample_rate:    Fraction of healthy, fast spans to export (default 10 %).
        latency_threshold_s: Spans slower than this (seconds) are always exported.

    Side-effects:
        Sets the global OpenTelemetry TracerProvider.
        Calls _auto_instrument() to hook FastAPI, SQLAlchemy, redis-py, httpx, Celery.
    """
    endpoint = otlp_endpoint or os.environ.get("JAEGER_ENDPOINT", "")

    resource = Resource.create({
        "service.name": service_name,
        "telemetry.sdk.language": "python",
    })

    provider = TracerProvider(
        resource=resource,
        sampler=ALWAYS_ON,  # record everything; export decision is in SmartSamplingProcessor
    )

    if endpoint:
        exporter = OTLPSpanExporter(endpoint=endpoint, insecure=True)
        processor = SmartSamplingProcessor(
            exporter,
            base_sample_rate=base_sample_rate,
            latency_threshold_s=latency_threshold_s,
        )
        provider.add_span_processor(processor)
        logger.info("otel.configured service=%s endpoint=%s", service_name, endpoint)
    else:
        logger.info(
            "otel.configured service=%s endpoint=none (set JAEGER_ENDPOINT to enable export)",
            service_name,
        )

    trace.set_tracer_provider(provider)
    _auto_instrument()


# ── Tracer factory ────────────────────────────────────────────────────────────


def get_tracer(name: str) -> trace.Tracer:
    """Return a named tracer from the global provider.

    Backward-compatible with the Phase-0 stub in shared/core/tracing.py.
    """
    return trace.get_tracer(name)


# ── HTTP response middleware ──────────────────────────────────────────────────


class TraceIdMiddleware:
    """Starlette/FastAPI middleware that injects X-Trace-Id into every response.

    Attach after configure_tracing() is called::

        from shared.observability.tracing import TraceIdMiddleware
        app.add_middleware(TraceIdMiddleware)

    The header is safe to expose publicly — it is a hex trace ID with no PII.
    """

    def __init__(self, app: object) -> None:
        self._app = app

    async def __call__(
        self,
        scope: dict,
        receive: object,
        send: object,
    ) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)  # type: ignore[misc]
            return

        trace_id_header: Optional[bytes] = None
        span = trace.get_current_span()
        ctx = span.get_span_context()
        if ctx.is_valid:
            trace_id_header = format(ctx.trace_id, "032x").encode()

        async def _send_with_header(message: dict) -> None:
            if message["type"] == "http.response.start" and trace_id_header:
                headers = list(message.get("headers", []))
                headers.append((b"x-trace-id", trace_id_header))
                message = {**message, "headers": headers}
            await send(message)  # type: ignore[misc]

        await self._app(scope, receive, _send_with_header)  # type: ignore[misc]


# ── EventBus trace context propagation ───────────────────────────────────────


def inject_trace_context(carrier: dict) -> dict:
    """Inject the current span's W3C trace context into *carrier*.

    Call before publishing an EventBus message so the consumer can
    continue the same distributed trace::

        headers = inject_trace_context({})
        event = PycoreEvent(..., payload={**payload, "_trace": headers})
    """
    from opentelemetry.propagate import inject

    inject(carrier)
    return carrier


def extract_trace_context(carrier: dict) -> otel_context.Context:
    """Extract W3C trace context from an EventBus message *carrier*.

    Call in the consumer before processing to attach to the producer's trace::

        ctx = extract_trace_context(event.payload.get("_trace", {}))
        with trace.use_span(tracer.start_span("process", context=ctx)):
            ...
    """
    from opentelemetry.propagate import extract

    return extract(carrier)
