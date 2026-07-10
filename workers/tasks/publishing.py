"""workers.tasks.publishing — Post scheduling beat and publish worker.

Queue: publishing_queue  (concurrency=4, prefetch=1)

Three tasks live here:

schedule_due_posts  (beat, every 30 s)
    Scans all tenants for posts where status='scheduled' AND
    scheduled_for IS NOT NULL AND scheduled_for <= NOW(), then dispatches
    one publish_post task per post.  Uses FOR UPDATE SKIP LOCKED so
    concurrent beat instances (if any) never dispatch the same post twice.
    Posts with status='scheduled' AND scheduled_for IS NULL are a data
    anomaly (the column is NULL only for draft/immediate posts per the Post
    model comment); a CHECK constraint (migration 021) prevents new violations
    and backfills any existing ones to NOW().

publish_post  (worker)
    The single execution path for all outbound publishing — original posts
    and agent replies.  Dispatched either by the beat (scheduled posts) or
    directly by the inbox reply endpoint (immediate replies).

recover_stuck_publishing_posts  (beat, every 5 min)
    Sweeps for posts stuck in status='publishing' longer than
    STUCK_PUBLISHING_THRESHOLD_SECONDS (default: 2 × _LOCK_TTL_SECONDS = 10 min).
    A post gets stuck when the worker is SIGKILL'd after setting PUBLISHING but
    before writing PUBLISHED/FAILED.  The Redis NX lock prevents a re-queued task
    from re-entering, and the beat skips non-SCHEDULED posts — so without this
    sweep the post is stranded forever.

    Guard: before resetting, the sweep confirms the Redis lock is gone.  If the
    lock is still held the worker is alive but slow — leave it alone.

    Risk: a crash in the window between a successful platform API call and the
    PUBLISHED DB write means the recovery sweep re-queues a post that was already
    published.  The Redis NX lock (still within 300 s) prevents an immediate
    double-publish; after the lock expires the beat dispatches a new publish
    attempt.  Most platforms reject duplicate content with an error that becomes a
    permanent failure, but operators should monitor for this via post.failed events
    with error_code='duplicate_content'.

Double-publish guard  (three layers)
────────────────────
1. FOR UPDATE SKIP LOCKED in schedule_due_posts: only one beat row wins.
2. Redis NX lock (lock:publish:{post_id}, EX 300): only one worker runs
   for a given post at a time.  Released in a `finally` block so a crashed
   worker does not hold the lock indefinitely; EX 300 is the ultimate
   safety net.
3. Status re-check after lock acquisition: abort if status changed from
   'scheduled' between the beat dispatch and the worker execution.

PUBLISHING is the point of no return — set atomically before any platform
API call so a restart of the worker (OOM, SIGKILL) leaves the post in a
deterministic state for the recovery sweep (not in this piece).

Retry / failure policy
──────────────────────
• Transient failure (rate_limit, network, platform 5xx):
    increment retry_count, set scheduled_for = NOW() + backoff,
    set status='scheduled', raise self.retry(countdown=backoff).
    Backoff ladder: 60 s, 300 s, 1800 s (indexed by new retry_count - 1).
    Celery re-queues the task; the beat also picks it up naturally after
    scheduled_for passes — whichever fires first wins the Redis lock.

• Unauthorized (revoked token):
    set status='failed', mark account.is_active=False immediately,
    emit social.post.failed.

• Permanent (retry_count >= 3 or unrecoverable error):
    set status='failed', emit social.post.failed, raise RuntimeError →
    CeleryBaseTask.on_failure fires a task.dlq infrastructure event.

DB role requirement
───────────────────
schedule_due_posts queries the tenants table (no RLS) to get all org IDs,
then issues one per-org query under RLS context.  The worker DB role does
NOT need BYPASSRLS for this pattern — it only ever reads its own org slice.
The tenants table itself has no RLS policy, so it is visible without an
org_id context.
"""

from __future__ import annotations

import logging
import os
from datetime import UTC, datetime, timedelta
from uuid import UUID

import asyncio

import redis.asyncio as aioredis
from sqlalchemy import select, text, update

from shared.db.enums import PostStatus, PostType
from shared.db.rls import set_rls_context
from shared.db.session import get_async_session, init_db, is_db_initialized
from workers.celery.app import celery_app
from workers.celery.async_setup import run_async
from workers.celery.base import CeleryBaseTask

logger = logging.getLogger(__name__)

# ── Module-level constants ────────────────────────────────────────────────────

_LIMIT_PER_TICK = 50          # Max posts dispatched per beat tick
_LOCK_TTL_SECONDS = 300       # Redis lock TTL (EX); crash-safe upper bound
_RETRY_BACKOFFS = (60, 300, 1800)   # Seconds: 1 min, 5 min, 30 min

# Minimum age before a PUBLISHING post is considered stuck.
# Default = 2× the lock TTL so we're certain the Redis lock has expired.
# Raise this if platform API calls routinely take > 5 min (slow media uploads).
_STUCK_PUBLISHING_THRESHOLD_SECONDS = int(
    os.environ.get("STUCK_PUBLISHING_THRESHOLD_SECONDS", str(_LOCK_TTL_SECONDS * 2))
)

# ── One-time DB init (per process, idempotent) ────────────────────────────────

def _init_db() -> None:
    if not is_db_initialized():
        init_db(database_url=os.environ["DATABASE_URL"], use_null_pool=True)


def _redis_url() -> str:
    return os.environ.get("REDIS_URL", os.environ.get("CELERY_BROKER_URL", "redis://localhost:6379/1"))


# ── Beat task: schedule_due_posts ─────────────────────────────────────────────

@celery_app.task(
    bind=True,
    base=CeleryBaseTask,
    name="workers.tasks.publishing.schedule_due_posts",
    queue="publishing_queue",
    max_retries=0,
    ignore_result=True,
    acks_late=True,
    reject_on_worker_lost=True,
)
def schedule_due_posts(self: CeleryBaseTask) -> dict:  # type: ignore[override]
    """Beat: dispatch publish_post for every post that is due right now.

    Runs every 30 seconds (registered in workers.celery.beat).
    Uses FOR UPDATE SKIP LOCKED so two beat instances cannot dispatch the
    same post; the Redis lock in publish_post is the second safety net.
    """
    return run_async(_schedule_due_posts_async())


async def _schedule_due_posts_async() -> dict:
    _init_db()
    now = datetime.now(UTC)
    dispatched = 0

    # tenants has no RLS — readable without org_id context.
    async with get_async_session() as session:
        result = await session.execute(
            text("SELECT id FROM tenants WHERE is_active = TRUE")
        )
        org_ids: list[UUID] = [row[0] for row in result.fetchall()]

    for org_id in org_ids:
        async with get_async_session() as session:
            await set_rls_context(session, org_id)

            from services.social_api.models.post_model import Post  # noqa: PLC0415

            result = await session.execute(
                select(Post.id)
                .where(
                    Post.status == PostStatus.SCHEDULED.value,
                    Post.scheduled_for <= now,
                    # NULL scheduled_for with status='scheduled' is a data
                    # anomaly; migration 021 backfills and adds a CHECK
                    # constraint to prevent new violations.
                )
                .order_by(Post.scheduled_for.asc())
                .limit(_LIMIT_PER_TICK)
                .with_for_update(skip_locked=True)
            )
            post_ids = list(result.scalars().all())
        # session committed here — FOR UPDATE locks released before dispatching

        for post_id in post_ids:
            publish_post.apply_async(
                kwargs={"post_id": str(post_id), "org_id": str(org_id)},
                queue="publishing_queue",
            )
            dispatched += 1

    logger.info(
        "schedule_due_posts: dispatched=%d org_count=%d tick=%s",
        dispatched, len(org_ids), now.isoformat(),
    )
    return {"dispatched": dispatched, "org_count": len(org_ids)}


# ── Beat task: recover_stuck_publishing_posts ─────────────────────────────────

@celery_app.task(
    bind=True,
    base=CeleryBaseTask,
    name="workers.tasks.publishing.recover_stuck_publishing_posts",
    queue="publishing_queue",
    max_retries=0,
    ignore_result=True,
    acks_late=True,
    reject_on_worker_lost=True,
)
def recover_stuck_publishing_posts(self: CeleryBaseTask) -> dict:  # type: ignore[override]
    """Beat: reset PUBLISHING posts that have been stuck longer than the threshold.

    Runs every 5 minutes.  For each org, finds posts where:
      - status = 'publishing'
      - published_at IS NULL   (not already completed out-of-band)
      - updated_at < NOW() - STUCK_PUBLISHING_THRESHOLD_SECONDS

    Before resetting, checks that the Redis lock is gone.  If the lock is
    present the worker is alive (just slow) — leave it alone.

    See module docstring for the double-publish risk during the crash-between-
    API-call-and-PUBLISHED-write window.
    """
    return run_async(_async_recover_stuck_publishing())


async def _async_recover_stuck_publishing() -> dict:
    _init_db()
    threshold = timedelta(seconds=_STUCK_PUBLISHING_THRESHOLD_SECONDS)
    cutoff = datetime.now(UTC) - threshold
    recovered = 0
    skipped_locked = 0

    redis = aioredis.from_url(_redis_url(), decode_responses=False)
    try:
        # tenants has no RLS — readable without org_id context.
        async with get_async_session() as session:
            result = await session.execute(
                text("SELECT id FROM tenants WHERE is_active = TRUE")
            )
            org_ids: list[UUID] = [row[0] for row in result.fetchall()]

        for org_id in org_ids:
            from services.social_api.models.post_model import Post  # noqa: PLC0415

            async with get_async_session() as session:
                await set_rls_context(session, org_id)

                result = await session.execute(
                    select(Post.id)
                    .where(
                        Post.status == PostStatus.PUBLISHING.value,
                        Post.published_at.is_(None),
                        Post.updated_at < cutoff,
                    )
                    # SKIP LOCKED: don't block behind an active publish_post session
                    # that is currently updating the same row.
                    .with_for_update(skip_locked=True)
                )
                stuck_ids = list(result.scalars().all())

            for post_id in stuck_ids:
                lock_key = f"lock:publish:{post_id}".encode()
                if await redis.exists(lock_key):
                    # The Redis lock is held — worker is alive, just slow.
                    # Do not reset; check again on the next recovery sweep.
                    logger.info(
                        "recover_stuck_publishing: lock still held — skipping. "
                        "post_id=%s org_id=%s",
                        post_id, org_id,
                    )
                    skipped_locked += 1
                    continue

                # Lock is gone. Reset to SCHEDULED so the beat re-dispatches.
                # WHERE clause re-checks status and published_at to guard against
                # a race where publish_post finished between our SELECT and this UPDATE.
                async with get_async_session() as session:
                    await set_rls_context(session, org_id)
                    await session.execute(
                        update(Post)
                        .where(
                            Post.id == post_id,
                            Post.status == PostStatus.PUBLISHING.value,
                            Post.published_at.is_(None),
                        )
                        .values(
                            status=PostStatus.SCHEDULED.value,
                            scheduled_for=datetime.now(UTC),
                            last_error="recovered_from_stuck_publishing",
                            updated_at=datetime.now(UTC),
                        )
                    )
                    await session.commit()

                logger.warning(
                    "recover_stuck_publishing: reset post to SCHEDULED. "
                    "post_id=%s org_id=%s stuck_since≈%s threshold=%ds",
                    post_id, org_id, cutoff.isoformat(),
                    _STUCK_PUBLISHING_THRESHOLD_SECONDS,
                )
                recovered += 1
    finally:
        await redis.aclose()

    if recovered:
        logger.warning(
            "recover_stuck_publishing: recovered=%d skipped_locked=%d "
            "threshold=%ds",
            recovered, skipped_locked, _STUCK_PUBLISHING_THRESHOLD_SECONDS,
        )
    else:
        logger.debug(
            "recover_stuck_publishing: no stuck posts found. "
            "skipped_locked=%d threshold=%ds",
            skipped_locked, _STUCK_PUBLISHING_THRESHOLD_SECONDS,
        )

    return {"recovered": recovered, "skipped_locked": skipped_locked}


# ── Worker task: publish_post ─────────────────────────────────────────────────

@celery_app.task(
    bind=True,
    base=CeleryBaseTask,
    name="workers.tasks.publishing.publish_post",
    queue="publishing_queue",
    max_retries=3,
    acks_late=True,
    reject_on_worker_lost=True,
)
def publish_post(self: CeleryBaseTask, *, post_id: str, org_id: str) -> dict:  # type: ignore[override]
    """Publish a post (original or reply) to its target social platform.

    See module docstring for the three-layer double-publish guard and the
    full retry / failure policy.
    """
    return run_async(_publish_post_async(self, post_id=post_id, org_id=org_id))


async def _publish_post_async(
    task: CeleryBaseTask,
    *,
    post_id: str,
    org_id: str,
) -> dict:
    from shared.connectors.circuit_breaker import CircuitBreakerOpen, RedisCircuitBreaker  # noqa: PLC0415
    from shared.connectors.rate_limiter import RateLimitExceeded, RedisRateLimiter  # noqa: PLC0415

    _init_db()
    redis = aioredis.from_url(_redis_url(), decode_responses=False)
    lock_key = f"lock:publish:{post_id}".encode()
    lock_acquired = False
    cb: RedisCircuitBreaker | None = None

    try:
        # ── Layer 2: Redis NX lock ────────────────────────────────────────────
        lock_acquired = bool(
            await redis.set(lock_key, b"1", nx=True, ex=_LOCK_TTL_SECONDS)
        )
        if not lock_acquired:
            logger.info(
                "publish_post: lock busy — another worker is handling this post. post_id=%s",
                post_id,
            )
            return {"status": "skipped_locked", "post_id": post_id}

        # ── Re-fetch post + account; validate; set status=publishing ──────────
        from services.social_api.models.post_model import Post  # noqa: PLC0415
        from services.social_api.models.account_model import ConnectedAccount  # noqa: PLC0415

        async with get_async_session() as session:
            await set_rls_context(session, org_id)

            post = (
                await session.execute(
                    select(Post).where(
                        Post.id == UUID(post_id),
                        Post.org_id == UUID(org_id),
                    )
                )
            ).scalar_one_or_none()

            if post is None:
                logger.warning(
                    "publish_post: post not found. post_id=%s org_id=%s", post_id, org_id
                )
                return {"status": "not_found", "post_id": post_id}

            # ── Layer 3: Status re-check ──────────────────────────────────────
            status_val: str = (
                post.status.value if hasattr(post.status, "value") else post.status
            )
            if status_val != PostStatus.SCHEDULED.value:
                logger.info(
                    "publish_post: status='%s' — skipping. post_id=%s",
                    status_val, post_id,
                )
                return {"status": f"skipped_{status_val}", "post_id": post_id}

            if post.connected_account_id is None:
                await session.execute(
                    update(Post)
                    .where(Post.id == UUID(post_id))
                    .values(status=PostStatus.FAILED.value, last_error="no_connected_account")
                )
                await session.commit()
                return {"status": "failed_no_account", "post_id": post_id}

            account = (
                await session.execute(
                    select(ConnectedAccount).where(
                        ConnectedAccount.id == post.connected_account_id
                    )
                )
            ).scalar_one_or_none()

            if account is None:
                await session.execute(
                    update(Post)
                    .where(Post.id == UUID(post_id))
                    .values(status=PostStatus.FAILED.value, last_error="connected_account_deleted")
                )
                await session.commit()
                return {"status": "failed_no_account", "post_id": post_id}

            # ── Circuit breaker check (before point of no return) ─────────────
            # Build the breaker here where we know the platform.
            # CircuitBreakerOpen is NOT a task failure — reschedule silently.
            _platform_for_cb: str = (
                account.platform.value
                if hasattr(account.platform, "value")
                else account.platform
            )
            cb = RedisCircuitBreaker(redis, _platform_for_cb, org_id)
            try:
                await cb.check()
            except CircuitBreakerOpen as exc:
                await session.execute(
                    update(Post)
                    .where(Post.id == UUID(post_id))
                    .values(
                        status=PostStatus.SCHEDULED.value,
                        scheduled_for=datetime.now(UTC) + timedelta(seconds=exc.retry_after),
                        last_error="circuit_breaker_open",
                    )
                )
                await session.commit()
                logger.warning(
                    "publish_post: circuit breaker OPEN — rescheduled without "
                    "consuming a retry. post_id=%s connector=%s retry_after=%ds",
                    post_id, _platform_for_cb, exc.retry_after,
                )
                return {
                    "status": "circuit_breaker_open",
                    "post_id": post_id,
                    "retry_after": exc.retry_after,
                }

            # ── Rate limiter check (after circuit breaker, before no-return) ────
            # Consumes one token from the per-platform, per-org bucket.
            # RateLimitExceeded is NOT a task failure — reschedule silently.
            try:
                await RedisRateLimiter(redis).acquire(_platform_for_cb, org_id)
            except RateLimitExceeded as exc:
                await session.execute(
                    update(Post)
                    .where(Post.id == UUID(post_id))
                    .values(
                        status=PostStatus.SCHEDULED.value,
                        scheduled_for=datetime.now(UTC) + timedelta(seconds=exc.retry_after),
                        last_error="rate_limit_exceeded",
                    )
                )
                await session.commit()
                logger.warning(
                    "publish_post: rate limit exceeded — rescheduled without "
                    "consuming a retry. post_id=%s platform=%s retry_after=%ds",
                    post_id, _platform_for_cb, exc.retry_after,
                )
                return {
                    "status": "rate_limited",
                    "post_id": post_id,
                    "retry_after": exc.retry_after,
                }

            # ── Point of no return ────────────────────────────────────────────
            # updated_at is set explicitly because core UPDATE() constructs
            # bypass SQLAlchemy's ORM-level onupdate hook.  The recovery sweep
            # in recover_stuck_publishing_posts relies on updated_at being
            # accurate to identify posts that have been stuck in PUBLISHING
            # longer than STUCK_PUBLISHING_THRESHOLD_SECONDS.
            await session.execute(
                update(Post)
                .where(Post.id == UUID(post_id))
                .values(
                    status=PostStatus.PUBLISHING.value,
                    updated_at=datetime.now(UTC),
                )
            )
            snap = _snapshot(post, account)
            await session.commit()

        # ── Decrypt tokens (outside session — avoids holding a connection
        #    during a secrets API round-trip) ──────────────────────────────────
        from shared.config.secrets import get_secret_provider  # noqa: PLC0415
        from shared.security.token_encryption import TokenDecryptionError, decrypt_token  # noqa: PLC0415
        from shared.connectors.base import TokenPair  # noqa: PLC0415

        secret_provider = get_secret_provider()

        try:
            access_token = await decrypt_token(snap["access_token_enc"], secret_provider)
        except TokenDecryptionError:
            logger.error(
                "publish_post: access token decryption failed. post_id=%s", post_id
            )
            async with get_async_session() as s:
                await set_rls_context(s, org_id)
                await s.execute(
                    update(Post)
                    .where(Post.id == UUID(post_id))
                    .values(
                        status=PostStatus.FAILED.value,
                        last_error="token_decryption_failed",
                        retry_count=snap["retry_count"],
                    )
                )
                await s.commit()
            await _emit_failed(redis, post_id, org_id, snap["platform"], "token_decryption_failed")
            return {"status": "failed_decrypt", "post_id": post_id}

        refresh_token: str | None = None
        if snap["refresh_token_enc"]:
            try:
                refresh_token = await decrypt_token(snap["refresh_token_enc"], secret_provider)
            except TokenDecryptionError:
                pass  # Non-fatal — proceed with access token only

        token_pair = TokenPair(
            access_token=access_token,
            platform_user_id=snap["platform_user_id"],
            refresh_token=refresh_token,
            expires_at=snap["expires_at"],
            scopes=snap["scopes"],
            platform_username=snap["platform_username"],
        )

        # ── Call platform connector ───────────────────────────────────────────
        connector = _get_connector(snap["platform"], secret_provider)

        if snap["post_type"] == PostType.REPLY.value:
            platform_opts: dict = snap["platform_options"]
            msg_type: str = platform_opts.get("message_type", "comment")
            if msg_type == "dm":
                recipient_id: str | None = platform_opts.get("recipient_id")
                if not recipient_id:
                    connector_result = _synthetic_error(
                        "missing_recipient_id", "DM reply has no recipient_id in platform_options"
                    )
                else:
                    connector_result = await connector.send_dm(
                        snap["account_id"],
                        token_pair,
                        recipient_id,
                        snap["body"],
                    )
            elif snap["thread_id"]:
                connector_result = await connector.reply(
                    snap["account_id"],
                    token_pair,
                    snap["thread_id"],
                    snap["body"],
                )
            else:
                connector_result = _synthetic_error(
                    "missing_thread_id", "comment reply has no thread_id"
                )
        else:
            from shared.connectors.base import PublishRequest  # noqa: PLC0415

            connector_result = await connector.publish_post(
                snap["account_id"],
                token_pair,
                PublishRequest(
                    content=snap["body"],
                    media_urls=snap["media_urls"],
                    scheduled_at=snap["scheduled_for"],
                ),
            )

        # ── Handle result ─────────────────────────────────────────────────────
        if connector_result.success:
            platform_post_id, published_at = _extract_result(
                connector_result, snap["post_type"]
            )
            async with get_async_session() as s:
                await set_rls_context(s, org_id)
                await s.execute(
                    update(Post)
                    .where(Post.id == UUID(post_id))
                    .values(
                        status=PostStatus.PUBLISHED.value,
                        platform_post_id=platform_post_id,
                        published_at=published_at,
                    )
                )
                await s.commit()

            # For comment replies: mark the comment ID in Redis so the webhook
            # echo handler can skip it.  The echo arrives after the API response,
            # so this key is always set before the echo reaches the handler.
            # TTL=300s is well above any realistic webhook delivery delay.
            if (
                snap["post_type"] == PostType.REPLY.value
                and platform_post_id
                and snap.get("platform_options", {}).get("message_type", "comment") == "comment"
            ):
                try:
                    _echo_key = f"outbound:{snap['platform']}:{org_id}:{platform_post_id}"
                    await redis.set(_echo_key.encode(), b"1", ex=300)
                except Exception as _redis_exc:
                    logger.warning(
                        "publish_post: echo filter key not set post_id=%s error=%s",
                        post_id, type(_redis_exc).__name__,
                    )

            if cb is not None:
                await cb.record_success()
            await _emit_published(redis, post_id, org_id, snap["platform"], platform_post_id)
            logger.info(
                "publish_post: published. post_id=%s platform=%s platform_post_id=%s",
                post_id, snap["platform"], platform_post_id,
            )
            return {
                "status": "published",
                "post_id": post_id,
                "platform_post_id": platform_post_id,
            }

        # ── Failure ───────────────────────────────────────────────────────────
        error_code = connector_result.error_code or "unknown"
        error_msg = (connector_result.error_message or error_code)[:500]
        new_retry_count = snap["retry_count"] + 1

        # Update circuit breaker before branching on error type.
        # record_failure() is a no-op for non-health error codes (auth, rate-limit, etc.)
        if cb is not None:
            await cb.record_failure(error_code)

        logger.warning(
            "publish_post: connector failed. post_id=%s error=%s retry_count=%d",
            post_id, error_code, new_retry_count,
        )

        if error_code == "unauthorized":
            # Platform revoked the token — deactivate the account immediately.
            async with get_async_session() as s:
                await set_rls_context(s, org_id)
                await s.execute(
                    update(Post)
                    .where(Post.id == UUID(post_id))
                    .values(
                        status=PostStatus.FAILED.value,
                        last_error=error_msg,
                        retry_count=new_retry_count,
                    )
                )
                await s.execute(
                    update(ConnectedAccount)
                    .where(ConnectedAccount.id == snap["account_id_uuid"])
                    .values(is_active=False)
                )
                await s.commit()
            await _emit_failed(redis, post_id, org_id, snap["platform"], "unauthorized")
            logger.error(
                "publish_post: token revoked — account deactivated. "
                "post_id=%s account_id=%s",
                post_id, snap["account_id"],
            )
            return {"status": "failed_unauthorized", "post_id": post_id}

        if new_retry_count >= 3:
            # All retries exhausted — permanent failure.
            async with get_async_session() as s:
                await set_rls_context(s, org_id)
                await s.execute(
                    update(Post)
                    .where(Post.id == UUID(post_id))
                    .values(
                        status=PostStatus.FAILED.value,
                        last_error=error_msg,
                        retry_count=new_retry_count,
                    )
                )
                await s.commit()
            await _emit_failed(redis, post_id, org_id, snap["platform"], error_msg)
            logger.error(
                "publish_post: permanent failure after %d retries. post_id=%s error=%s",
                new_retry_count, post_id, error_code,
            )
            # Raise so CeleryBaseTask.on_failure fires a task.dlq infrastructure event.
            raise RuntimeError(
                f"publish_post: {error_code} after {new_retry_count} retries"
            )

        # Transient failure — back to SCHEDULED with exponential backoff.
        # Setting scheduled_for = NOW() + backoff prevents the beat from
        # picking up the post before the backoff expires.
        backoff = int(
            connector_result.retry_after
            or _RETRY_BACKOFFS[min(new_retry_count - 1, len(_RETRY_BACKOFFS) - 1)]
        )
        async with get_async_session() as s:
            await set_rls_context(s, org_id)
            await s.execute(
                update(Post)
                .where(Post.id == UUID(post_id))
                .values(
                    status=PostStatus.SCHEDULED.value,
                    last_error=error_msg,
                    retry_count=new_retry_count,
                    scheduled_for=datetime.now(UTC) + timedelta(seconds=backoff),
                )
            )
            await s.commit()

        logger.warning(
            "publish_post: transient failure — rescheduled via beat. "
            "post_id=%s retry_count=%d backoff=%ds error=%s",
            post_id, new_retry_count, backoff, error_code,
        )
        # Return instead of raising task.retry(): scheduled_for is already set in the
        # DB so the beat picks up the post after the backoff window. Raising retry here
        # too would cause both the Celery retry AND the beat to dispatch at the same
        # time (dual-scheduling), wasting one broker slot and Redis lock cycle.
        return {
            "status": "rescheduled",
            "post_id": post_id,
            "retry_count": new_retry_count,
            "backoff": backoff,
        }

    finally:
        if lock_acquired:
            await redis.delete(lock_key)
        await redis.aclose()


# ── Private helpers ───────────────────────────────────────────────────────────

def _snapshot(post: object, account: object) -> dict:
    """Capture all fields needed from post + account after the session closes.

    expire_on_commit=False means attributes survive the commit, but we
    snapshot explicitly to make the dependency on session state obvious.
    """
    return {
        "body": post.body,  # type: ignore[attr-defined]
        "media_urls": (
            post.media_urls  # type: ignore[attr-defined]
            if isinstance(post.media_urls, list)  # type: ignore[attr-defined]
            else []
        ),
        "scheduled_for": post.scheduled_for,  # type: ignore[attr-defined]
        "thread_id": post.thread_id,  # type: ignore[attr-defined]
        "post_type": (
            post.post_type.value  # type: ignore[attr-defined]
            if hasattr(post.post_type, "value")  # type: ignore[attr-defined]
            else post.post_type  # type: ignore[attr-defined]
        ),
        "platform": (
            account.platform.value  # type: ignore[attr-defined]
            if hasattr(account.platform, "value")  # type: ignore[attr-defined]
            else account.platform  # type: ignore[attr-defined]
        ),
        "account_id": str(account.id),  # type: ignore[attr-defined]
        "account_id_uuid": account.id,  # type: ignore[attr-defined]
        "access_token_enc": bytes(account.access_token_enc),  # type: ignore[attr-defined]
        "refresh_token_enc": (
            bytes(account.refresh_token_enc)  # type: ignore[attr-defined]
            if account.refresh_token_enc  # type: ignore[attr-defined]
            else None
        ),
        "platform_user_id": account.platform_user_id,  # type: ignore[attr-defined]
        "expires_at": account.expires_at,  # type: ignore[attr-defined]
        "scopes": account.scopes or [],  # type: ignore[attr-defined]
        "platform_username": account.platform_username,  # type: ignore[attr-defined]
        "retry_count": post.retry_count or 0,  # type: ignore[attr-defined]
        "platform_options": post.platform_options or {},  # type: ignore[attr-defined]
    }


def _get_connector(platform: str, secret_provider: object) -> object:
    """Return the platform connector for *platform*."""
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
    if platform == "telegram":
        from shared.connectors.telegram import TelegramConnector  # noqa: PLC0415
        return TelegramConnector()
    if platform == "youtube":
        from shared.connectors.youtube import YoutubeConnector  # noqa: PLC0415
        return YoutubeConnector(
            client_id=os.environ.get("YOUTUBE_CLIENT_ID", ""),
            secret_provider=secret_provider,
        )
    if platform == "x":
        from shared.connectors.x import XConnector  # noqa: PLC0415
        return XConnector(
            client_id=os.environ.get("X_CLIENT_ID", ""),
            secret_provider=secret_provider,
        )
    if platform == "linkedin":
        from shared.connectors.linkedin import LinkedInConnector  # noqa: PLC0415
        return LinkedInConnector(
            client_id=os.environ.get("LINKEDIN_CLIENT_ID", ""),
            secret_provider=secret_provider,
        )
    if platform == "whatsapp":
        from shared.connectors.whatsapp import WhatsAppConnector  # noqa: PLC0415
        return WhatsAppConnector()
    raise ValueError(f"Unsupported platform: {platform!r}")


def _synthetic_error(error_code: str, error_message: str) -> object:
    """Return a failed ConnectorResult without touching the platform API."""
    from shared.connectors.base import ConnectorResult  # noqa: PLC0415
    return ConnectorResult(
        success=False,
        data=None,
        error_code=error_code,
        error_message=error_message,
        retry_after=None,
    )


def _extract_result(
    connector_result: object, post_type: str
) -> tuple[str | None, datetime]:
    """Extract (platform_post_id, published_at) from a successful ConnectorResult."""
    now = datetime.now(UTC)
    if post_type == PostType.REPLY.value:
        # connector.reply() returns ConnectorResult[str] where str = platform reply ID
        data = connector_result.data  # type: ignore[attr-defined]
        return (str(data) if data else None), now
    data = connector_result.data  # type: ignore[attr-defined]
    if data is None:
        return None, now
    return data.platform_post_id, (data.published_at or now)


async def _emit_published(
    redis: aioredis.Redis,
    post_id: str,
    org_id: str,
    platform: str,
    platform_post_id: str | None,
) -> None:
    """Publish social.post.published — non-fatal if EventBus is degraded."""
    try:
        from shared.eventbus.factory import get_event_bus  # noqa: PLC0415
        from shared.eventbus.schemas import TOPIC_POST_PUBLISHED, PycoreEvent  # noqa: PLC0415

        bus = get_event_bus(redis_client=redis)
        await bus.publish(
            TOPIC_POST_PUBLISHED,
            PycoreEvent(
                event_type=TOPIC_POST_PUBLISHED,
                org_id=org_id,
                payload={
                    "org_id": org_id,
                    "post_id": post_id,
                    "platform": platform,
                    "platform_post_id": platform_post_id,
                    "published_at": datetime.now(UTC).isoformat(),
                },
            ),
            partition_key=org_id,
        )
    except Exception as exc:
        logger.error(
            "publish_post: TOPIC_POST_PUBLISHED event failed post_id=%s error=%s",
            post_id, type(exc).__name__,
        )


async def _emit_failed(
    redis: aioredis.Redis,
    post_id: str,
    org_id: str,
    platform: str,
    reason: str,
) -> None:
    """Publish social.post.failed — non-fatal if EventBus is degraded."""
    try:
        from shared.eventbus.factory import get_event_bus  # noqa: PLC0415
        from shared.eventbus.schemas import TOPIC_POST_FAILED, PycoreEvent  # noqa: PLC0415

        bus = get_event_bus(redis_client=redis)
        await bus.publish(
            TOPIC_POST_FAILED,
            PycoreEvent(
                event_type=TOPIC_POST_FAILED,
                org_id=org_id,
                payload={
                    "post_id": post_id,
                    "platform": platform,
                    "reason": reason,
                    "failed_at": datetime.now(UTC).isoformat(),
                },
            ),
            partition_key=org_id,
        )
    except Exception as exc:
        logger.error(
            "publish_post: TOPIC_POST_FAILED event failed post_id=%s error=%s",
            post_id, type(exc).__name__,
        )
