"""social-api — FastAPI application factory.

Startup order (inside lifespan):
  1. configure_tracing()    → sets global OTel TracerProvider, wires auto-instrumentation
  2. configure_logging()    → structlog JSON pipeline, uses tracer for trace_id
  3. init_db()              → creates SQLAlchemy async engine, warms connection pool
  4. Redis pool             → aioredis pool stored on app.state.redis
  5. EventBus               → Redis Streams bus stored on app.state.event_bus
  6. PrometheusMiddleware   → records http_request_duration_seconds per request
  7. TraceIdMiddleware      → injects X-Trace-Id into every response
  8. health router          → /health/live, /health/ready  (no /api/v1 prefix)
  9. oauth router           → /api/v1/oauth/*  (NO global JWT — callback is browser redirect)
 10. business routers       → /api/v1/...      (global JWT dependency on all of these)
 11. /metrics mount         → Prometheus exposition endpoint (internal scrape only)

JWT global dependency
─────────────────────
All business routers (posts, inbox, leads, analytics, ai, accounts) have a
global ``dependencies=[Depends(get_current_claims)]`` so every route on those
routers requires a valid Bearer token without repeating the dependency in each
route function.

The oauth_router is intentionally EXCLUDED from this global dependency because
the callback endpoint (GET /oauth/callback/instagram) is a browser redirect
from Instagram and carries no Bearer token.
"""

from __future__ import annotations

import logging
import os
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path

# Load .env before any module reads os.environ (covers EnvProvider, SecretProvider, etc.)
try:
    from dotenv import load_dotenv
    load_dotenv(Path(__file__).resolve().parent.parent.parent / ".env")
except ImportError:
    pass

import redis.asyncio as aioredis
from fastapi import Depends, FastAPI
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import make_asgi_app

from services.social_api.config import Settings
from services.social_api.routers import (
    accounts_router,
    ai_suggestions_router,
    analytics_router,
    health_router,
    inbox_router,
    leads_router,
    oauth_router,
    posts_router,
)
from shared.auth.middleware import get_current_claims
from shared.core.eventbus.factory import get_event_bus
from shared.db.session import init_db
from shared.observability.logging import configure_logging
from shared.observability.metrics import PrometheusMiddleware
from shared.observability.tracing import TraceIdMiddleware, configure_tracing

logger = logging.getLogger(__name__)

settings = Settings()

# ── Observability — configure at import time so every log line has context ────
#
# configure_tracing must come BEFORE configure_logging so the logging
# add_trace_context processor can read from the active OTel tracer.

configure_tracing(
    service_name="social-api",
    otlp_endpoint=os.environ.get("JAEGER_ENDPOINT", ""),
)
configure_logging(
    service_name="social-api",
    level=os.environ.get("LOG_LEVEL", "INFO"),
)


# ── Lifespan (startup / shutdown) ─────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """Manage application lifecycle: open connections on startup, close on shutdown."""

    # ── Startup ───────────────────────────────────────────────────────────────

    # 1. Database — warm the async connection pool
    await init_db(
        database_url=settings.database_url,
        pool_size=settings.database_pool_size,
        echo=False,
    )
    logger.info("social-api: database pool ready")

    # 2. Redis — async connection pool (used for OAuth state, caching)
    redis_client = aioredis.from_url(
        settings.redis_url,
        encoding="utf-8",
        decode_responses=False,  # Keep bytes for state payload
        max_connections=20,
    )
    await redis_client.ping()  # Fail fast if Redis is unreachable
    app.state.redis = redis_client
    logger.info("social-api: redis connected")

    # 3. EventBus — Redis Streams backend
    event_bus = await get_event_bus(redis_url=settings.redis_url)
    app.state.event_bus = event_bus
    logger.info("social-api: event bus ready")

    # 4. Settings on app state (used by routers for config access)
    app.state.settings = settings

    # ── Yield to application ──────────────────────────────────────────────────
    yield

    # ── Shutdown ──────────────────────────────────────────────────────────────

    # Close EventBus connections
    try:
        from shared.core.eventbus.factory import close_event_bus
        await close_event_bus()
        logger.info("social-api: event bus closed")
    except Exception as exc:
        logger.warning("social-api: event bus close error: %s", type(exc).__name__)

    # Close Redis pool
    try:
        await redis_client.aclose()
        logger.info("social-api: redis closed")
    except Exception as exc:
        logger.warning("social-api: redis close error: %s", type(exc).__name__)


# ── Application factory ───────────────────────────────────────────────────────

def create_app() -> FastAPI:
    app = FastAPI(
        title="PyCore Social API",
        version="1.0.0",
        docs_url="/api/v1/docs",
        openapi_url="/api/v1/openapi.json",
        lifespan=lifespan,
    )

    # ── Middleware (outermost first — LIFO execution order) ───────────────────

    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.cors_origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    # Records http_request_duration_seconds for every request.
    app.add_middleware(PrometheusMiddleware, service_name="social-api")

    # Injects X-Trace-Id response header from the current OTel span.
    app.add_middleware(TraceIdMiddleware)

    # ── Health probes (no /api/v1 prefix — stable across API version changes) ─
    app.include_router(health_router.router)

    # ── OAuth router (NO global JWT — callback is a public browser redirect) ──
    app.include_router(oauth_router.router, prefix="/api/v1")

    # ── Business routers — all require a valid JWT ────────────────────────────
    # The global dependencies=[Depends(get_current_claims)] applies JWT
    # validation to every route on these routers without repeating the
    # dependency in each route function. RBAC is still applied per-endpoint
    # via require_permission() where finer-grained control is needed.
    _jwt = [Depends(get_current_claims)]

    app.include_router(
        accounts_router.router,
        prefix="/api/v1",
        dependencies=_jwt,
    )
    app.include_router(
        posts_router.router,
        prefix="/api/v1",
        dependencies=_jwt,
    )
    app.include_router(
        inbox_router.router,
        prefix="/api/v1",
        dependencies=_jwt,
    )
    app.include_router(
        leads_router.router,
        prefix="/api/v1",
        dependencies=_jwt,
    )
    app.include_router(
        analytics_router.router,
        prefix="/api/v1",
        dependencies=_jwt,
    )
    app.include_router(
        ai_suggestions_router.router,
        prefix="/api/v1",
        dependencies=_jwt,
    )

    # ── Prometheus metrics endpoint ───────────────────────────────────────────
    # Mounted as a sub-application so it bypasses FastAPI middleware (no auth
    # needed — /metrics is scraped internally by Prometheus, not exposed
    # to the public internet).
    app.mount("/metrics", make_asgi_app())

    return app


app = create_app()
