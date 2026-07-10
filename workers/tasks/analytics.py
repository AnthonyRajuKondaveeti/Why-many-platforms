"""workers.tasks.analytics — Periodic analytics pull for published posts.

Queue: analytics_queue  (concurrency=2, prefetch=1)

pull_platform_analytics  (beat, every 4 hours — see workers.celery.beat)
    For every active tenant, fetches all posts with status='published' that
    were published within the last 30 days and have a platform_post_id. Calls
    the platform connector for each post and upserts engagement metrics into
    post_analytics.

Upsert key: (post_id, fetched_at::date)
    One row per post per calendar day. Running the task twice on the same day
    refreshes the metrics in-place rather than creating a duplicate row. See
    migration 011 for the unique expression index that makes this possible.

Rate-limit handling
───────────────────
When the connector returns error_code='rate_limited' for a post, the remaining
posts for that org are skipped for this run (rate_limited flag per org). The
task still returns success — no exception is raised. The beat fires again in
4 hours naturally. skipped count includes the rate-limited post itself.

Token handling
──────────────
Tokens are decrypted outside the DB session to avoid holding a connection
during the secrets API round-trip (same pattern as publishing.py). Snapshots
capture all required fields while the session is open; the session is then
closed before any IO-bound work begins.

Per-platform analytics support
───────────────────────────────
_get_connector() previously only handled 'instagram', raising ValueError for
every other platform — the connector call for any other platform's post would
have raised uncaught inside this loop. Instagram, Facebook, and LinkedIn all
have real fetch_analytics() implementations and are wired in. Telegram and
WhatsApp connectors are also wired in even though their fetch_analytics()
always returns error_code="not_supported" (no public engagement API on either
platform) — that's a normal, handled connector failure, not a crash. X and
YouTube connectors have no fetch_analytics() method at all; _get_connector()
returns None for those two platforms, and the caller checks for None before
ever calling fetch_analytics(), skipping the post with a log line instead of
risking an AttributeError.
"""

from __future__ import annotations

import asyncio
import logging
import os
from datetime import UTC, datetime, timedelta
from uuid import UUID

import redis.asyncio as aioredis
from sqlalchemy import select, text
from sqlalchemy.orm import joinedload

from shared.db.enums import PostStatus
from shared.db.rls import set_rls_context
from shared.db.session import get_async_session, init_db, is_db_initialized
from workers.celery.app import celery_app
from workers.celery.async_setup import run_async
from workers.celery.base import CeleryBaseTask

logger = logging.getLogger(__name__)

# ── Module-level constants ────────────────────────────────────────────────────

_ANALYTICS_WINDOW_DAYS = 30  # Posts older than this are not polled
_LIMIT_PER_ORG = 200         # Safety cap on posts per org per run

# ON CONFLICT uses a parenthesised cast expression — matches the unique index
# uq_post_analytics_post_date ON post_analytics (post_id, (fetched_at::date))
_UPSERT_SQL = """
INSERT INTO post_analytics
    (id, org_id, post_id, platform,
     impressions, reach, likes, comments, shares, saves,
     fetched_at)
VALUES
    (gen_random_uuid(), :org_id, :post_id, :platform,
     :impressions, :reach, :likes, :comments, :shares, :saves,
     now())
ON CONFLICT (post_id, (fetched_at::date))
DO UPDATE SET
    impressions = EXCLUDED.impressions,
    reach       = EXCLUDED.reach,
    likes       = EXCLUDED.likes,
    comments    = EXCLUDED.comments,
    shares      = EXCLUDED.shares,
    saves       = EXCLUDED.saves,
    fetched_at  = EXCLUDED.fetched_at
"""

# ── One-time DB init (per process, idempotent) ────────────────────────────────

def _init_db() -> None:
    if not is_db_initialized():
        init_db(database_url=os.environ["DATABASE_URL"], use_null_pool=True)


def _redis_url() -> str:
    return os.environ.get(
        "REDIS_URL",
        os.environ.get("CELERY_BROKER_URL", "redis://localhost:6379/1"),
    )


# ── Beat task ─────────────────────────────────────────────────────────────────

@celery_app.task(
    bind=True,
    base=CeleryBaseTask,
    name="workers.tasks.analytics.pull_platform_analytics",
    queue="analytics_queue",
    max_retries=0,
    ignore_result=True,
    acks_late=True,
    reject_on_worker_lost=True,
)
def pull_platform_analytics(self: CeleryBaseTask) -> dict:  # type: ignore[override]
    """Beat: fetch engagement metrics for all recently-published posts."""
    return run_async(_pull_analytics_async())


async def _pull_analytics_async() -> dict:
    _init_db()

    window_start = datetime.now(UTC) - timedelta(days=_ANALYTICS_WINDOW_DAYS)

    redis = aioredis.from_url(_redis_url(), decode_responses=False)

    from shared.config.secrets import get_secret_provider            # noqa: PLC0415
    from shared.security.token_encryption import (                   # noqa: PLC0415
        TokenDecryptionError,
        decrypt_token,
    )
    from shared.connectors.base import TokenPair                     # noqa: PLC0415

    secret_provider = get_secret_provider()

    total_fetched = 0
    total_skipped = 0
    org_count = 0

    try:
        # tenants has no RLS — readable without an org_id context.
        async with get_async_session() as session:
            result = await session.execute(
                text("SELECT id FROM tenants WHERE is_active = TRUE")
            )
            org_ids: list[UUID] = [row[0] for row in result.fetchall()]

        for org_id in org_ids:
            org_count += 1
            rate_limited = False

            # ── Collect qualifying posts for this tenant ───────────────────────
            async with get_async_session() as session:
                await set_rls_context(session, org_id)

                from services.social_api.models.post_model import Post  # noqa: PLC0415

                result = await session.execute(
                    select(Post)
                    .options(joinedload(Post.connected_account))
                    .where(
                        Post.status == PostStatus.PUBLISHED.value,
                        Post.published_at >= window_start,
                        Post.platform_post_id.isnot(None),
                    )
                    .order_by(Post.published_at.desc())
                    .limit(_LIMIT_PER_ORG)
                )
                posts = result.unique().scalars().all()
                snapshots = [
                    snap
                    for p in posts
                    if (snap := _analytics_snapshot(p)) is not None
                ]

            # ── Fetch analytics for each post ─────────────────────────────────
            upsert_rows: list[dict] = []
            emit_queue: list[tuple] = []

            for snap in snapshots:
                if rate_limited:
                    total_skipped += 1
                    continue

                try:
                    access_token = await decrypt_token(
                        snap["access_token_enc"], secret_provider
                    )
                except TokenDecryptionError:
                    logger.warning(
                        "analytics: token decryption failed — skipping post. "
                        "post_id=%s org_id=%s",
                        snap["post_id"], org_id,
                    )
                    total_skipped += 1
                    continue

                token_pair = TokenPair(
                    access_token=access_token,
                    platform_user_id=snap["platform_user_id"],
                    refresh_token=None,
                    expires_at=snap["expires_at"],
                    scopes=snap["scopes"],
                    platform_username=snap["platform_username"],
                )

                connector = _get_connector(snap["platform"], secret_provider)
                if connector is None:
                    logger.info(
                        "analytics: platform has no analytics support — skipping post. "
                        "post_id=%s platform=%s",
                        snap["post_id"], snap["platform"],
                    )
                    total_skipped += 1
                    continue

                connector_result = await connector.fetch_analytics(
                    snap["account_id"], token_pair, snap["platform_post_id"]
                )

                if not connector_result.success:
                    if connector_result.error_code == "rate_limited":
                        logger.warning(
                            "analytics: rate limited by platform — skipping "
                            "remaining posts for org. org_id=%s platform=%s "
                            "retry_after=%s",
                            org_id, snap["platform"], connector_result.retry_after,
                        )
                        rate_limited = True
                    else:
                        logger.warning(
                            "analytics: connector error — skipping post. "
                            "post_id=%s error=%s",
                            snap["post_id"], connector_result.error_code,
                        )
                    total_skipped += 1
                    continue

                analytics = connector_result.data
                upsert_rows.append({
                    "org_id": str(org_id),
                    "post_id": str(snap["post_id"]),
                    "platform": snap["platform"],
                    "impressions": analytics.impressions,
                    "reach": analytics.reach,
                    "likes": analytics.likes,
                    "comments": analytics.comments,
                    "shares": analytics.shares,
                    "saves": analytics.saves,
                })
                emit_queue.append((snap["post_id"], org_id, snap["platform"]))
                total_fetched += 1

            # ── Batch upsert for this org in a single session ──────────────────
            if upsert_rows:
                async with get_async_session() as session:
                    await set_rls_context(session, org_id)
                    for params in upsert_rows:
                        await session.execute(text(_UPSERT_SQL), params)

            for post_id_val, oid, platform in emit_queue:
                await _emit_analytics_synced(redis, post_id_val, oid, platform)

    finally:
        await redis.aclose()

    logger.info(
        "pull_platform_analytics: fetched=%d skipped=%d org_count=%d",
        total_fetched, total_skipped, org_count,
    )
    return {"fetched": total_fetched, "skipped": total_skipped, "org_count": org_count}


# ── Private helpers ───────────────────────────────────────────────────────────

def _analytics_snapshot(post: object) -> dict | None:
    """Capture all fields needed from post + account before the session closes."""
    account = post.connected_account  # type: ignore[attr-defined]
    if account is None:
        return None
    platform_str: str = (
        account.platform.value  # type: ignore[attr-defined]
        if hasattr(account.platform, "value")  # type: ignore[attr-defined]
        else account.platform  # type: ignore[attr-defined]
    )
    return {
        "post_id": post.id,  # type: ignore[attr-defined]
        "platform_post_id": post.platform_post_id,  # type: ignore[attr-defined]
        "platform": platform_str,
        "account_id": account.id,  # type: ignore[attr-defined]
        "access_token_enc": bytes(account.access_token_enc),  # type: ignore[attr-defined]
        "platform_user_id": account.platform_user_id,  # type: ignore[attr-defined]
        "expires_at": account.expires_at,  # type: ignore[attr-defined]
        "scopes": account.scopes or [],  # type: ignore[attr-defined]
        "platform_username": account.platform_username,  # type: ignore[attr-defined]
    }


def _get_connector(platform: str, secret_provider: object) -> object | None:
    """Return the platform connector for *platform*, or None if that platform
    has no fetch_analytics() method at all (X, YouTube — calling it would raise
    AttributeError rather than a handled ConnectorResult). Callers must check
    for None before invoking fetch_analytics.

    Telegram and WhatsApp connectors are still returned even though their
    fetch_analytics() always responds with error_code="not_supported" — that's
    a real, gracefully-handled ConnectorResult failure the caller's existing
    "connector error — skipping post" branch already deals with correctly.
    """
    if platform == "instagram":
        from shared.connectors.instagram import InstagramConnector  # noqa: PLC0415
        return InstagramConnector(
            client_id=os.environ.get("INSTAGRAM_CLIENT_ID", ""),
            secret_provider=secret_provider,
        )
    if platform == "facebook":
        from shared.connectors.facebook import FacebookConnector  # noqa: PLC0415
        return FacebookConnector(
            client_id=os.environ.get("FACEBOOK_CLIENT_ID", ""),
            secret_provider=secret_provider,
        )
    if platform == "linkedin":
        from shared.connectors.linkedin import LinkedInConnector  # noqa: PLC0415
        return LinkedInConnector(
            client_id=os.environ.get("LINKEDIN_CLIENT_ID", ""),
            secret_provider=secret_provider,
        )
    if platform == "telegram":
        from shared.connectors.telegram import TelegramConnector  # noqa: PLC0415
        return TelegramConnector()
    if platform == "whatsapp":
        from shared.connectors.whatsapp import WhatsAppConnector  # noqa: PLC0415
        return WhatsAppConnector()
    if platform in ("x", "youtube"):
        # Neither connector implements fetch_analytics() at all.
        return None
    raise ValueError(f"Unsupported platform: {platform!r}")


async def _emit_analytics_synced(
    redis: aioredis.Redis,
    post_id: object,
    org_id: UUID,
    platform: str,
) -> None:
    """Publish social.analytics.synced event — non-fatal if the bus is degraded."""
    try:
        from shared.eventbus.factory import get_event_bus          # noqa: PLC0415
        from shared.eventbus.schemas import (                       # noqa: PLC0415
            TOPIC_ANALYTICS_SYNCED,
            PycoreEvent,
        )

        bus = get_event_bus(redis_client=redis)
        await bus.publish(
            TOPIC_ANALYTICS_SYNCED,
            PycoreEvent(
                event_type=TOPIC_ANALYTICS_SYNCED,
                org_id=str(org_id),
                payload={
                    "post_id": str(post_id),
                    "platform": platform,
                    "synced_at": datetime.now(UTC).isoformat(),
                },
            ),
            partition_key=str(org_id),
        )
    except Exception as exc:
        logger.error(
            "analytics: TOPIC_ANALYTICS_SYNCED event failed post_id=%s error=%s",
            post_id, type(exc).__name__,
        )
