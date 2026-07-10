"""social-webhook — FastAPI application factory.

Startup order (inside lifespan):
  1. configure_tracing()        → sets global OTel TracerProvider
  2. configure_logging()        → structlog JSON pipeline
  3. Redis pool                 → aioredis pool stored on app.state.redis
  4. EventBus                   → Redis Streams bus stored on app.state.event_bus
  5. HMAC secrets               → cached on app.state.instagram_app_secret /
                                   meta_webhook_verify_token / telegram_webhook_secret
  6. BYPASSRLS check            → refuses to start in production if the connecting
                                   role cannot bypass FORCE ROW LEVEL SECURITY
  7. Routers                    → /webhooks/meta, /webhooks/instagram,
                                   /webhooks/telegram, /webhooks/linkedin

Resilience notes
────────────────
  • Redis ping at startup — fail fast if Redis is unreachable.
  • HMAC secret is cached once at startup; never fetched per-request.
  • All endpoint exceptions are caught; the service never returns 5xx.

Phase 2 notes
─────────────
  • Load instagram_app_secret from SecretProvider instead of settings.
  • Resolve org_id from platform_user_id in the meta router.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import redis.asyncio as aioredis
from fastapi import FastAPI
from prometheus_client import make_asgi_app
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from services.social_webhook.routers import instagram, linkedin, meta, telegram
from services.social_webhook.settings import Settings
from shared.core.eventbus.factory import close_event_bus, get_event_bus
from shared.db.rls import assert_bypassrls
from shared.middleware.rate_limit import RateLimitMiddleware
from shared.middleware.security_headers import SecurityHeadersMiddleware
from shared.observability.logging import configure_logging
from shared.observability.metrics import PrometheusMiddleware
from shared.observability.tracing import TraceIdMiddleware, configure_tracing

logger = logging.getLogger(__name__)

settings = Settings()  # type: ignore[call-arg]


# ── Lifespan ──────────────────────────────────────────────────────────────────


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """Open connections on startup, close on shutdown."""

    # ── Startup ───────────────────────────────────────────────────────────────

    configure_tracing(service_name="social-webhook")
    configure_logging(service_name="social-webhook", level=settings.log_level)

    # Redis — fail fast if unreachable
    redis_client: aioredis.Redis = aioredis.from_url(  # type: ignore[no-untyped-call]
        settings.redis_url,
        decode_responses=False,
        max_connections=20,
    )
    await redis_client.ping()
    app.state.redis = redis_client

    # EventBus — share the same Redis connection (event_bus_url may differ in prod)
    event_bus_redis: aioredis.Redis = aioredis.from_url(  # type: ignore[no-untyped-call]
        settings.event_bus_url,
        decode_responses=False,
        max_connections=10,
    )
    event_bus = get_event_bus(redis_client=event_bus_redis)
    app.state.event_bus = event_bus

    # Cache HMAC secret at startup — never fetch per request.
    # Phase 2: load from SecretProvider. For now, use settings.
    app.state.instagram_app_secret = settings.instagram_app_secret
    app.state.facebook_app_secret = settings.facebook_app_secret or settings.instagram_app_secret
    app.state.meta_webhook_verify_token = settings.meta_webhook_verify_token
    app.state.telegram_webhook_secret = settings.telegram_webhook_secret
    app.state.linkedin_webhook_secret = settings.linkedin_webhook_secret

    app.state.settings = settings

    # ── Persistent DB factory (org_id resolution + webhook buffer) ───────────
    # Stored on app.state so request handlers can look up org_id from
    # connected_accounts.platform_user_id and fall back to webhook_buffer on
    # Redis outage.  Pool of 2 is enough — lookups are fast key-value reads.
    _db_engine = create_async_engine(
        settings.database_url,
        pool_size=2,
        max_overflow=0,
        connect_args={"statement_cache_size": 0, "prepared_statement_cache_size": 0},
    )
    _db_factory = async_sessionmaker(_db_engine, expire_on_commit=False)
    app.state.db_factory = _db_factory
    app.state.db_engine = _db_engine

    # ── BYPASSRLS startup check ───────────────────────────────────────────────
    # The webhook service must be able to SELECT connected_accounts cross-tenant
    # (_resolve_org_id) and INSERT into webhook_buffer.  Both tables have FORCE
    # ROW LEVEL SECURITY, so the connecting role needs BYPASSRLS (migration 018).
    # If the DB is unreachable at startup we log a warning — the hot Redis path
    # still works without DB.
    try:
        async with _db_factory() as _check_session:
            await assert_bypassrls(
                _check_session,
                "social-webhook",
                environment=settings.environment,
            )
    except RuntimeError:
        raise  # production with missing BYPASSRLS — refuse to start
    except Exception as _exc:
        logger.warning(
            "social-webhook: bypassrls startup check skipped "
            "(DB unreachable at startup) error=%s",
            type(_exc).__name__,
        )

    # ── Yield to application ──────────────────────────────────────────────────
    yield

    # ── Shutdown ──────────────────────────────────────────────────────────────

    try:
        await close_event_bus(event_bus)
    except Exception as exc:
        import logging  # noqa: PLC0415
        logging.getLogger(__name__).warning(
            "social-webhook: event bus close error=%s", type(exc).__name__
        )

    try:
        await event_bus_redis.aclose()
    except Exception:
        pass

    try:
        await redis_client.aclose()
    except Exception:
        pass

    try:
        await _db_engine.dispose()
    except Exception:
        pass


# ── Application factory ───────────────────────────────────────────────────────


def create_app() -> FastAPI:
    app = FastAPI(
        title="PyCore Social Webhook",
        version="1.0.0",
        docs_url="/docs",
        openapi_url="/openapi.json",
        lifespan=lifespan,
    )

    app.add_middleware(SecurityHeadersMiddleware)

    # 300 req / 60 s per IP — generous limit for legitimate webhook providers
    # (Meta can send bursts); health probes excluded.
    app.add_middleware(
        RateLimitMiddleware,
        max_requests=300,
        window_seconds=60,
        key_prefix="rl:webhook",
        excluded_paths=("/health", "/metrics"),
    )

    app.add_middleware(PrometheusMiddleware, service_name="social-webhook")
    app.add_middleware(TraceIdMiddleware)

    app.include_router(meta.router, prefix="/webhooks")
    app.include_router(instagram.router, prefix="/webhooks")
    app.include_router(telegram.router, prefix="/webhooks")
    app.include_router(linkedin.router, prefix="/webhooks")

    @app.get("/health", include_in_schema=False)
    async def health() -> dict:
        return {"status": "ok"}

    # Prometheus metrics — internal scrape only, not public.
    app.mount("/metrics", make_asgi_app())

    return app


app = create_app()
