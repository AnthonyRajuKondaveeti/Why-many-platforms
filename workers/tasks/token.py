"""workers.tasks.token — OAuth token refresh tasks.

Queue: token_refresh_queue (concurrency=2, prefetch=1)

Task: refresh_expiring_tokens
─────────────────────────────
Runs every 30 minutes (registered in workers.celery.beat).

Algorithm per account:
  1. Query connected_accounts cross-tenant (BYPASSRLS required — migration 020
     grants this to pycore_token) to discover distinct org_ids with expiring tokens.
  2. Per org: set RLS context, query ConnectedAccount WHERE
     expires_at <= NOW() + 1h AND is_active = True, LIMIT 100.
  3. For each account: acquire Redis lock ``token:refresh:{id}`` NX EX 120s
     (prevents double-refresh in concurrent workers).
  4. Decrypt access token, call connector.refresh_token(), encrypt new tokens,
     upsert back to DB.
  5. On API error: increment Redis counter ``token:refresh:fails:{id}``.
     On 3+ consecutive failures: set is_active=False, publish TOPIC_TOKEN_EXPIRED.
  6. On success: delete failure counter.

Security rules
──────────────
• Tokens are decrypted in memory, never logged.
• Redis lock prevents concurrent refresh of the same token.
• Failure counter persists across task runs (TTL=7d to auto-expire).
• TOPIC_TOKEN_EXPIRED event is idempotent — publishing it twice is safe.
• task_acks_late + task_reject_on_worker_lost prevent silent message loss.

BYPASSRLS dependency
────────────────────
connected_accounts has FORCE ROW LEVEL SECURITY.  The initial cross-tenant
org discovery query in _async_refresh() runs with no app.current_org_id set,
so without BYPASSRLS it returns 0 rows and the sweep silently does nothing.
Migration 020 grants BYPASSRLS to pycore_token (the production DB role for
this worker).  The startup assertion in workers/celery/async_setup.py refuses
to serve tasks in production when the connecting role lacks BYPASSRLS.
"""

from __future__ import annotations

import asyncio
import logging
import os
from datetime import UTC, datetime, timedelta
from uuid import UUID

import redis.asyncio as aioredis
from celery import shared_task
from sqlalchemy import select, update

from shared.config.secrets import get_secret_provider
from shared.connectors.base import TokenPair
from shared.connectors.instagram import InstagramConnector
from shared.connectors.youtube import YoutubeConnector
from shared.db.rls import set_rls_context
from shared.db.session import get_async_session, init_db, is_db_initialized
from shared.eventbus.factory import get_event_bus
from workers.celery.async_setup import run_async
from shared.eventbus.schemas import TOPIC_TOKEN_EXPIRED, PycoreEvent
from shared.security.token_encryption import TokenDecryptionError, decrypt_token, encrypt_token

logger = logging.getLogger(__name__)

# ── Constants ─────────────────────────────────────────────────────────────────

_REFRESH_WINDOW_HOURS = 1          # Refresh tokens expiring within 1 hour
_LOCK_TTL_SECONDS = 120            # Redis lock TTL per account
_MAX_FAILURES = 3                  # Deactivate after this many consecutive failures
_FAILURE_KEY_TTL = 7 * 86400       # 7 days — failure counters auto-expire
_BATCH_LIMIT = 100                 # Accounts per org per run

# Platforms whose tokens never expire and must never enter the refresh sweep.
# Telegram uses static bot tokens; WhatsApp uses permanent System User tokens.
_PLATFORMS_WITHOUT_EXPIRY: frozenset[str] = frozenset({"telegram", "whatsapp"})


def _lock_key(account_id: UUID) -> str:
    return f"token:refresh:{account_id}"


def _fail_key(account_id: UUID) -> str:
    return f"token:refresh:fails:{account_id}"


# ── Celery task ───────────────────────────────────────────────────────────────

@shared_task(
    name="workers.tasks.token.refresh_expiring_tokens",
    queue="token_refresh_queue",
    bind=True,
    acks_late=True,
    reject_on_worker_lost=True,
    max_retries=0,            # Beat-driven: no retry, next run in 30 min
    default_retry_delay=300,
)
def refresh_expiring_tokens(self) -> dict:  # type: ignore[no-untyped-def]
    """Proactively refresh OAuth tokens expiring within the next hour.

    Runs synchronously (Celery is sync); async work is dispatched via run_async()
    which reuses the persistent worker event loop when available.
    Returns a summary dict for observability.
    """
    # Guard: worker_process_init already set up a persistent pool (pool_size=3).
    # Only initialise NullPool in beat / test contexts where no persistent loop exists.
    if not is_db_initialized():
        init_db(database_url=os.environ["DATABASE_URL"], use_null_pool=True)
    logger.info("token_refresh: starting sweep")
    summary = run_async(_async_refresh())
    logger.info(
        "token_refresh: sweep complete refreshed=%d failed=%d deactivated=%d",
        summary["refreshed"],
        summary["failed"],
        summary["deactivated"],
    )
    return summary


# ── Async implementation ──────────────────────────────────────────────────────

async def _async_refresh() -> dict:
    """Async core of the token refresh sweep."""
    redis_url = os.environ["REDIS_URL"]
    redis = aioredis.from_url(redis_url, decode_responses=False)
    secret_provider = get_secret_provider()
    event_bus = get_event_bus(redis_client=redis)  # reuse existing pool; no extra connection

    summary = {"refreshed": 0, "failed": 0, "deactivated": 0, "skipped_locked": 0}

    try:
        # Cross-tenant discovery: no set_rls_context() — BYPASSRLS required.
        # pycore_token has BYPASSRLS via migration 020 (mirrors pycore_recovery via 019).
        from services.social_api.models.account_model import ConnectedAccount  # noqa: PLC0415

        cutoff = datetime.now(UTC) + timedelta(hours=_REFRESH_WINDOW_HOURS)
        async with get_async_session() as session:
            result = await session.execute(
                select(ConnectedAccount.org_id)
                .where(
                    ConnectedAccount.is_active == True,  # noqa: E712
                    ConnectedAccount.expires_at <= cutoff,
                    ConnectedAccount.platform.notin_(_PLATFORMS_WITHOUT_EXPIRY),
                )
                .distinct()
            )
            org_ids: list[UUID] = list(result.scalars().all())

        for org_id in org_ids:
            await _refresh_org(
                org_id=org_id,
                redis=redis,
                secret_provider=secret_provider,
                event_bus=event_bus,
                summary=summary,
            )

    finally:
        await redis.aclose()  # closes the event_bus connection too — shared pool

    return summary


async def _refresh_org(
    org_id: UUID,
    redis: aioredis.Redis,
    secret_provider,
    event_bus,
    summary: dict,
) -> None:
    """Refresh all expiring accounts for a single org."""
    from services.social_api.models.account_model import ConnectedAccount  # noqa: PLC0415

    cutoff = datetime.now(UTC) + timedelta(hours=_REFRESH_WINDOW_HOURS)

    async with get_async_session() as session:
        await set_rls_context(session, org_id)

        result = await session.execute(
            select(ConnectedAccount)
            .where(
                ConnectedAccount.org_id == org_id,
                ConnectedAccount.is_active == True,  # noqa: E712
                ConnectedAccount.expires_at <= cutoff,
                ConnectedAccount.platform.notin_(_PLATFORMS_WITHOUT_EXPIRY),
            )
            .limit(_BATCH_LIMIT)
        )
        accounts = result.scalars().all()

    for account in accounts:
        await _refresh_account(
            account=account,
            org_id=org_id,
            redis=redis,
            secret_provider=secret_provider,
            event_bus=event_bus,
            summary=summary,
        )


async def _refresh_account(
    account,
    org_id: UUID,
    redis: aioredis.Redis,
    secret_provider,
    event_bus,
    summary: dict,
) -> None:
    """Refresh a single account's token with distributed locking."""
    account_id: UUID = account.id
    platform: str = (
        account.platform.value if hasattr(account.platform, "value") else account.platform
    )

    # Acquire Redis lock — NX EX prevents double-refresh in concurrent workers
    lock_key = _lock_key(account_id)
    acquired = await redis.set(lock_key, b"1", nx=True, ex=_LOCK_TTL_SECONDS)
    if not acquired:
        logger.debug("token_refresh: lock busy, skipping account_id=%s", account_id)
        summary["skipped_locked"] += 1
        return

    try:
        await _do_refresh(
            account=account,
            account_id=account_id,
            org_id=org_id,
            platform=platform,
            redis=redis,
            secret_provider=secret_provider,
            event_bus=event_bus,
            summary=summary,
        )
    finally:
        # Always release the lock — even on exception
        await redis.delete(lock_key)


async def _do_refresh(
    account,
    account_id: UUID,
    org_id: UUID,
    platform: str,
    redis: aioredis.Redis,
    secret_provider,
    event_bus,
    summary: dict,
) -> None:
    """Inner refresh logic for one account (lock already held)."""
    from services.social_api.models.account_model import ConnectedAccount  # noqa: PLC0415

    # Step 1: Decrypt current tokens
    try:
        access_token = await decrypt_token(account.access_token_enc, secret_provider)
    except TokenDecryptionError:
        logger.error(
            "token_refresh: decrypt failed account_id=%s — marking inactive",
            account_id,
        )
        await _deactivate_account(account_id, org_id, "decrypt_failed", redis, event_bus, summary)
        return

    current_pair = TokenPair(
        access_token=access_token,
        platform_user_id=account.platform_user_id,
        platform_username=account.platform_username,
        expires_at=account.expires_at,
        scopes=account.scopes or [],
    )

    # Step 2: Refresh via the appropriate connector
    if platform == "instagram":
        connector = InstagramConnector(
            client_id=os.environ.get("INSTAGRAM_CLIENT_ID", ""),
            secret_provider=secret_provider,
        )
        result = await connector.refresh_token(current_pair)
    elif platform == "youtube":
        try:
            refresh_token_str = await decrypt_token(account.refresh_token_enc, secret_provider)
        except TokenDecryptionError:
            logger.error(
                "token_refresh: refresh_token decrypt failed account_id=%s — marking inactive",
                account_id,
            )
            await _deactivate_account(account_id, org_id, "decrypt_failed", redis, event_bus, summary)
            return
        if refresh_token_str == "__no_refresh_token__":
            logger.warning(
                "token_refresh: youtube account_id=%s has no refresh token — marking inactive",
                account_id,
            )
            await _deactivate_account(account_id, org_id, "no_refresh_token", redis, event_bus, summary)
            return
        connector = YoutubeConnector(
            client_id=os.environ.get("YOUTUBE_CLIENT_ID", ""),
            secret_provider=secret_provider,
        )
        result = await connector.refresh_token(refresh_token_str)
    elif platform == "facebook":
        from shared.connectors.facebook import FacebookConnector  # noqa: PLC0415
        connector = FacebookConnector(
            client_id=os.environ.get("FACEBOOK_CLIENT_ID", ""),
            secret_provider=secret_provider,
        )
        result = await connector.refresh_token(current_pair)
    elif platform == "x":
        # XConnector.refresh_token takes the raw refresh_token string (not TokenPair)
        try:
            refresh_token_str = await decrypt_token(account.refresh_token_enc, secret_provider)
        except TokenDecryptionError:
            logger.error(
                "token_refresh: refresh_token decrypt failed account_id=%s — marking inactive",
                account_id,
            )
            await _deactivate_account(account_id, org_id, "decrypt_failed", redis, event_bus, summary)
            return
        from shared.connectors.x import XConnector  # noqa: PLC0415
        connector = XConnector(
            client_id=os.environ.get("X_CLIENT_ID", ""),
            secret_provider=secret_provider,
        )
        result = await connector.refresh_token(refresh_token_str)
    elif platform == "linkedin":
        # LinkedInConnector.refresh_token reads current_token_pair.refresh_token
        try:
            refresh_token_str = await decrypt_token(account.refresh_token_enc, secret_provider)
        except TokenDecryptionError:
            logger.error(
                "token_refresh: refresh_token decrypt failed account_id=%s — marking inactive",
                account_id,
            )
            await _deactivate_account(account_id, org_id, "decrypt_failed", redis, event_bus, summary)
            return
        current_pair = TokenPair(
            access_token=current_pair.access_token,
            refresh_token=refresh_token_str,
            platform_user_id=current_pair.platform_user_id,
            platform_username=current_pair.platform_username,
            expires_at=current_pair.expires_at,
            scopes=current_pair.scopes,
        )
        from shared.connectors.linkedin import LinkedInConnector  # noqa: PLC0415
        connector = LinkedInConnector(
            client_id=os.environ.get("LINKEDIN_CLIENT_ID", ""),
            secret_provider=secret_provider,
        )
        result = await connector.refresh_token(current_pair)
    else:
        logger.warning(
            "token_refresh: no connector for platform=%s account_id=%s", platform, account_id
        )
        return

    if not result.success:
        fail_count = await _increment_failure(account_id, redis)
        logger.warning(
            "token_refresh: refresh failed account_id=%s error=%s consecutive_failures=%d",
            account_id, result.error_code, fail_count,
        )
        summary["failed"] += 1

        if fail_count >= _MAX_FAILURES:
            logger.error(
                "token_refresh: %d consecutive failures — deactivating account_id=%s",
                fail_count, account_id,
            )
            await _deactivate_account(
                account_id, org_id, result.error_code or "refresh_failed",
                redis, event_bus, summary,
            )
        return

    # Step 3: Encrypt new tokens
    new_pair = result.data
    assert new_pair is not None

    new_access_enc = await encrypt_token(new_pair.access_token, secret_provider)
    new_refresh_enc = (
        await encrypt_token(new_pair.refresh_token, secret_provider)
        if new_pair.refresh_token
        else account.refresh_token_enc  # Retain existing if no new refresh token
    )

    # Step 4: Upsert new tokens into DB
    async with get_async_session() as session:
        await set_rls_context(session, org_id)
        await session.execute(
            update(ConnectedAccount)
            .where(
                ConnectedAccount.id == account_id,
                ConnectedAccount.org_id == org_id,
            )
            .values(
                access_token_enc=new_access_enc,
                refresh_token_enc=new_refresh_enc,
                expires_at=new_pair.expires_at,
            )
        )
        await session.commit()

    # Step 5: Clear failure counter on success
    await redis.delete(_fail_key(account_id))
    summary["refreshed"] += 1

    logger.info(
        "token_refresh: refreshed account_id=%s platform=%s expires_at=%s",
        account_id, platform, new_pair.expires_at,
    )


async def _increment_failure(account_id: UUID, redis: aioredis.Redis) -> int:
    """Increment and return the consecutive failure counter for an account."""
    fail_key = _fail_key(account_id)
    count = await redis.incr(fail_key)
    # Reset TTL on each increment so the counter self-expires after 7 days of silence
    await redis.expire(fail_key, _FAILURE_KEY_TTL)
    return int(count)


async def _deactivate_account(
    account_id: UUID,
    org_id: UUID,
    reason: str,
    redis: aioredis.Redis,
    event_bus,
    summary: dict,
) -> None:
    """Set is_active=False and publish TOPIC_TOKEN_EXPIRED."""
    from services.social_api.models.account_model import ConnectedAccount  # noqa: PLC0415

    async with get_async_session() as session:
        await set_rls_context(session, org_id)
        await session.execute(
            update(ConnectedAccount)
            .where(
                ConnectedAccount.id == account_id,
                ConnectedAccount.org_id == org_id,
            )
            .values(is_active=False)
        )
        await session.commit()

    # Publish synchronously in on_failure — logged as fallback if EventBus degraded
    try:
        await event_bus.publish(
            TOPIC_TOKEN_EXPIRED,
            PycoreEvent(
                event_type=TOPIC_TOKEN_EXPIRED,
                org_id=str(org_id),
                payload={
                    "account_id": str(account_id),
                    "reason": reason,
                    "deactivated_at": datetime.now(UTC).isoformat(),
                },
            ),
            partition_key=str(org_id),
        )
    except Exception as exc:
        # DLQ alert fires here — log at ERROR so alertmanager picks it up
        logger.error(
            "token_refresh: TOPIC_TOKEN_EXPIRED publish failed account_id=%s error=%s reason=%s",
            account_id, type(exc).__name__, reason,
        )

    # Clear failure counter — account is now inactive
    await redis.delete(_fail_key(account_id))
    summary["deactivated"] += 1

    logger.warning(
        "token_refresh: account deactivated account_id=%s reason=%s org_id=%s",
        account_id, reason, org_id,
    )
