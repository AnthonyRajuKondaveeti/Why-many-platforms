"""Structured JSON logging for all PyCore services.

Architecture
────────────
configure_logging() sets up structlog to process all log records — both those
emitted by structlog loggers AND those from stdlib logging (third-party
libraries) — through the same JSON pipeline.

Every log line contains:
  timestamp     ISO-8601 UTC
  level         debug | info | warning | error | critical
  service       service name passed to configure_logging()
  logger        Python module name (from stdlib logger name)
  trace_id      Hex trace ID from the active OTel span (empty string if none)
  span_id       Hex span ID from the active OTel span (empty string if none)
  org_id        Tenant ID from structlog contextvars (set by auth middleware)
  event         The log message
  ...           Any extra keyword arguments

PII scrubber
────────────
At INFO level and above, these fields are removed from every log record:

  sender_name           — real name of a social-media message sender
  sender_platform_id    — platform-specific user ID
  access_token          — OAuth access token
  refresh_token         — OAuth refresh token

At DEBUG level the fields are preserved so developers can diagnose
OAuth flows and platform API calls in local/staging environments.

Log format
──────────
JSON to stdout — one JSON object per line, ready for Loki/Datadog scraping.

No print()
──────────
The ruff T201 rule (added to pyproject.toml) fails CI on any print() call.
Use get_logger(__name__).info("...") everywhere.

Usage
─────
    # Service startup (main.py):
    from shared.observability.logging import configure_logging
    configure_logging(service_name="social-api", level="INFO")

    # Any module:
    from shared.observability.logging import get_logger
    logger = get_logger(__name__)
    logger.info("account.connected", org_id=str(org_id), platform="twitter")

    # Per-request org context (call once per request, e.g. in auth middleware):
    from shared.observability.logging import bind_request_context
    bind_request_context(org_id=str(claims.org_id), request_id=str(uuid4()))
"""

from __future__ import annotations

import logging
import re
import sys
from typing import Any

import structlog

# ── PII field definitions ─────────────────────────────────────────────────────

_PII_FIELDS: frozenset[str] = frozenset({
    "sender_name",
    "sender_platform_id",
    "access_token",
    "refresh_token",
})

# Matches secret values embedded in URL query strings or log message text.
# Covers access_token=, client_secret=, refresh_token= regardless of case.
# Min 8 chars to avoid false-positives on short debug values.
_SECRET_PARAM_RE = re.compile(
    r"(?i)(access_token|client_secret|refresh_token)=([A-Za-z0-9._~+/=%\-]{8,})",
)

# ── Custom structlog processors ───────────────────────────────────────────────


def _url_secret_scrubber(
    logger: Any,
    method: str,
    event_dict: dict[str, Any],
) -> dict[str, Any]:
    """Redact secret values embedded in URL query strings or message text.

    _pii_scrubber removes named fields; this catches patterns like
    ``access_token=IGAA...`` that appear inside string values — most
    commonly httpx request-log lines that include the full URL.

    Runs unconditionally at every log level so that DEBUG output in
    staging never exposes live tokens.
    """
    for key in list(event_dict):
        val = event_dict[key]
        if isinstance(val, str) and _SECRET_PARAM_RE.search(val):
            event_dict[key] = _SECRET_PARAM_RE.sub(r"\1=[REDACTED]", val)
    return event_dict


def _pii_scrubber(
    logger: Any,
    method: str,
    event_dict: dict[str, Any],
) -> dict[str, Any]:
    """Remove PII fields from log records at INFO level and above.

    At DEBUG level, fields are preserved so developers can diagnose OAuth
    flows and platform integration issues in non-production environments.

    Removing (not redacting) the field so downstream log aggregation cannot
    accidentally index the value. If you need to confirm a field was present,
    add a companion boolean field (e.g. ``has_access_token=True``).
    """
    if method == "debug":
        return event_dict  # debug: full context for developers

    for field in _PII_FIELDS:
        event_dict.pop(field, None)

    return event_dict


def _add_trace_context(
    logger: Any,
    method: str,
    event_dict: dict[str, Any],
) -> dict[str, Any]:
    """Inject trace_id and span_id from the active OpenTelemetry span.

    Gracefully no-ops if OTel is not configured (sets empty strings) so
    logging works correctly in unit tests without a running tracer.
    """
    try:
        from opentelemetry import trace as otel_trace

        span = otel_trace.get_current_span()
        ctx = span.get_span_context()
        if ctx.is_valid:
            event_dict.setdefault("trace_id", format(ctx.trace_id, "032x"))
            event_dict.setdefault("span_id", format(ctx.span_id, "016x"))
        else:
            event_dict.setdefault("trace_id", "")
            event_dict.setdefault("span_id", "")
    except Exception:
        event_dict.setdefault("trace_id", "")
        event_dict.setdefault("span_id", "")

    return event_dict


# ── Public setup functions ────────────────────────────────────────────────────

_SERVICE_NAME: str = ""


def configure_logging(service_name: str, level: str = "INFO") -> None:
    """Configure structlog + stdlib logging. Call ONCE at service startup.

    After this call:
    - structlog loggers output JSON via get_logger(__name__)
    - stdlib loggers (including third-party libraries) also output JSON
    - All records include trace_id, span_id, service name, and org_id (if set)
    - PII fields are stripped at INFO level and above

    Args:
        service_name: Embedded in every log line as the "service" field.
        level:        Minimum log level string (DEBUG/INFO/WARNING/ERROR).

    This function is idempotent — calling it a second time reconfigures
    everything in place (useful in tests that need a fresh log config).
    """
    global _SERVICE_NAME
    _SERVICE_NAME = service_name

    log_level = getattr(logging, level.upper(), logging.INFO)

    # ── Shared processor chain (used by both structlog and stdlib bridge) ──────

    shared_processors: list[Any] = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        _add_trace_context,
        _url_secret_scrubber,   # scrub tokens from URL strings before field removal
        _pii_scrubber,          # remove named PII fields at INFO+
        structlog.processors.StackInfoRenderer(),
        structlog.processors.ExceptionRenderer(),
    ]

    # ── Configure structlog itself ────────────────────────────────────────────
    # wrap_for_formatter passes the processed event dict to ProcessorFormatter
    # on the stdlib handler, which renders it as JSON.

    structlog.configure(
        processors=[
            *shared_processors,
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        wrapper_class=structlog.stdlib.BoundLogger,
        context_class=dict,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )

    # ── Configure stdlib root logger ──────────────────────────────────────────
    # ProcessorFormatter bridges stdlib LogRecord → structlog processors → JSON.

    def _add_service(
        logger: Any, method: str, event_dict: dict[str, Any]
    ) -> dict[str, Any]:
        event_dict.setdefault("service", _SERVICE_NAME)
        return event_dict

    formatter = structlog.stdlib.ProcessorFormatter(
        foreign_pre_chain=[
            *shared_processors,
            _add_service,
        ],
        processors=[
            _add_service,
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            structlog.processors.JSONRenderer(),
        ],
    )

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(formatter)

    root_logger = logging.getLogger()
    root_logger.handlers.clear()
    root_logger.addHandler(handler)
    root_logger.setLevel(log_level)

    # Silence noisy third-party loggers that are not useful in production.
    logging.getLogger("uvicorn.access").setLevel(logging.WARNING)
    logging.getLogger("sqlalchemy.engine").setLevel(logging.WARNING)
    # httpx/httpcore log full request URLs at INFO, which exposes any token
    # passed as a query parameter.  WARNING+ is sufficient (connection errors,
    # timeouts) — the connector logs its own success/failure at INFO anyway.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)


def get_logger(name: str) -> logging.Logger:
    """Return a stdlib Logger that outputs JSON through the structlog pipeline.

    Drop-in replacement for logging.getLogger() — all existing call sites
    continue to work without modification.

    Keyword-argument structured logging works when the logger is used with
    structlog's bound-logger pattern, but plain string logging also works::

        logger = get_logger(__name__)
        logger.info("account.connected")          # simple message
        logger.warning("rate.limited %s", count)  # stdlib % formatting
    """
    return logging.getLogger(name)


# ── Per-request context binding ───────────────────────────────────────────────


def bind_request_context(**kwargs: str) -> None:
    """Bind key=value pairs to the current async context.

    Bound values appear in every log line emitted within the same async
    context (request, task, etc.) without passing them explicitly.

    Call once per request inside an auth/logging middleware::

        bind_request_context(org_id=str(claims.org_id), request_id=request_id)

    Clear the context on request teardown with clear_request_context().
    """
    structlog.contextvars.bind_contextvars(**kwargs)


def clear_request_context() -> None:
    """Clear all bound contextvars for the current async context.

    Call in middleware teardown (after request completes) to prevent
    context leaking between requests on the same event-loop task.
    """
    structlog.contextvars.clear_contextvars()
