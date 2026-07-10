"""workers.tasks.youtube_poll — Poll YouTube channels for new comments.

Queue: inbox_queue  (concurrency=8, prefetch=4)

poll_youtube_comments  (beat, every 10 minutes — see workers.celery.beat)
    For every active YouTube connected account, fetches recent comment threads
    for the authenticated channel from the last 15 minutes. New comments are
    upserted into inbox_messages and conversations.

Idempotency
───────────
inbox_messages has a unique constraint on (org_id, platform, platform_message_id).
Re-inserting a known comment silently does nothing (ON CONFLICT DO NOTHING).

Rate-limit handling
───────────────────
YouTube Data API v3 has a daily quota of 10,000 units. commentThreads.list
costs 1 unit per call. When quota is exceeded (403 quotaExceeded), remaining
accounts are skipped until the next poll cycle.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import UTC, datetime, timedelta

import redis.asyncio as aioredis
from sqlalchemy import text

from shared.db.rls import set_rls_context
from shared.db.session import get_async_session, init_db, is_db_initialized
from workers.celery.app import celery_app
from workers.celery.async_setup import run_async
from workers.celery.base import CeleryBaseTask

logger = logging.getLogger(__name__)

_COMMENT_LOOKBACK_MINUTES = 15


def _init_db() -> None:
    if not is_db_initialized():
        init_db(database_url=os.environ["DATABASE_URL"], use_null_pool=True)


def _redis_url() -> str:
    return os.environ.get(
        "REDIS_URL",
        os.environ.get("CELERY_BROKER_URL", "redis://localhost:6379/1"),
    )


@celery_app.task(
    bind=True,
    base=CeleryBaseTask,
    name="workers.tasks.youtube_poll.poll_youtube_comments",
    queue="inbox_queue",
    max_retries=0,
    ignore_result=True,
    acks_late=True,
    reject_on_worker_lost=True,
)
def poll_youtube_comments(self: CeleryBaseTask) -> dict:  # type: ignore[override]
    """Beat: poll YouTube channels for new comments."""
    return run_async(_poll_async())


async def _poll_async() -> dict:
    _init_db()

    redis = aioredis.from_url(_redis_url(), decode_responses=False)

    from shared.config.secrets import get_secret_provider            # noqa: PLC0415
    from shared.security.token_encryption import (                   # noqa: PLC0415
        TokenDecryptionError,
        decrypt_token,
    )
    from shared.connectors.youtube import YoutubeConnector           # noqa: PLC0415
    from shared.eventbus.factory import get_event_bus                # noqa: PLC0415
    from shared.eventbus.schemas import TOPIC_INBOX_NEW_MESSAGE, PycoreEvent  # noqa: PLC0415

    secret_provider = get_secret_provider()
    event_bus = get_event_bus(redis_client=redis)
    since = datetime.now(UTC) - timedelta(minutes=_COMMENT_LOOKBACK_MINUTES)

    total_new = 0
    total_skipped = 0

    try:
        # Cross-tenant enumeration via `tenants` (no RLS; pycore_app has a
        # SELECT grant on it per migration 022), then a per-org query with RLS
        # context explicitly set. connected_accounts has FORCE ROW LEVEL
        # SECURITY and the pycore_app role (which this worker connects as) has
        # no BYPASSRLS grant — a query with no app.current_org_id set matches
        # zero rows for every org, so this task previously polled nothing at
        # all (see docs/audit/2026-Q3-audit.md, Flow 5).
        async with get_async_session() as session:
            org_result = await session.execute(
                text("SELECT id FROM tenants WHERE is_active = TRUE")
            )
            org_ids = [row[0] for row in org_result.fetchall()]

        accounts = []
        for org_id in org_ids:
            async with get_async_session() as session:
                await set_rls_context(session, org_id)
                result = await session.execute(
                    text(
                        "SELECT id, org_id, platform_user_id, platform_username, "
                        "       access_token_enc, refresh_token_enc, expires_at "
                        "FROM connected_accounts "
                        "WHERE org_id = :org_id "
                        "  AND platform = 'youtube' "
                        "  AND is_active = TRUE"
                    ),
                    {"org_id": str(org_id)},
                )
                accounts.extend(result.fetchall())

        for row in accounts:
            account_id, org_id, channel_id, channel_name, token_enc, refresh_enc, expires_at = row

            try:
                access_token = await decrypt_token(bytes(token_enc), secret_provider)
            except TokenDecryptionError:
                logger.warning("youtube_poll: token decryption failed account_id=%s", account_id)
                total_skipped += 1
                continue

            connector = YoutubeConnector(
                client_id=os.environ.get("YOUTUBE_CLIENT_ID", ""),
                secret_provider=secret_provider,
            )

            # Refresh token if expiring within 5 minutes
            if expires_at and expires_at.replace(tzinfo=UTC) < datetime.now(UTC) + timedelta(minutes=5):
                try:
                    raw_refresh = await decrypt_token(bytes(refresh_enc), secret_provider)
                    if raw_refresh and raw_refresh != "__no_refresh_token__":
                        refresh_result = await connector.refresh_token(raw_refresh)
                        if refresh_result.success and refresh_result.data:
                            new_pair = refresh_result.data
                            access_token = new_pair.access_token
                            from shared.security.token_encryption import encrypt_token  # noqa: PLC0415
                            new_enc = await encrypt_token(new_pair.access_token, secret_provider)
                            async with get_async_session() as upd_session:
                                await set_rls_context(upd_session, org_id)
                                await upd_session.execute(
                                    text(
                                        "UPDATE connected_accounts "
                                        "SET access_token_enc = :enc, expires_at = :exp "
                                        "WHERE id = :aid"
                                    ),
                                    {"enc": new_enc, "exp": new_pair.expires_at, "aid": account_id},
                                )
                                await upd_session.commit()
                except Exception as exc:
                    logger.warning("youtube_poll: inline token refresh failed account_id=%s error=%s", account_id, type(exc).__name__)

            result = await connector.fetch_comment_threads(
                channel_id=channel_id,
                access_token=access_token,
                since=since,
            )

            if not result.success:
                if result.error_code == "rate_limited":
                    logger.warning("youtube_poll: quota exceeded account_id=%s", account_id)
                    total_skipped += 1
                    break  # quota is shared across all accounts — stop polling
                logger.warning(
                    "youtube_poll: fetch failed account_id=%s error=%s",
                    account_id, result.error_code,
                )
                total_skipped += 1
                continue

            for comment in (result.data or []):
                new_row = await _upsert_comment(
                    org_id=org_id,
                    channel_id=channel_id,
                    comment=comment,
                )
                if new_row is not None:
                    db_id, created_at = new_row
                    total_new += 1
                    await _emit(
                        event_bus=event_bus,
                        org_id=str(org_id),
                        db_id=str(db_id),
                        comment=comment,
                        created_at=created_at.isoformat(),
                    )
                    try:
                        from workers.tasks.ai import score_and_suggest_task  # noqa: PLC0415
                        score_and_suggest_task.apply_async(
                            kwargs={"org_id": str(org_id), "message_id": str(db_id)},
                            queue="ai_queue",
                        )
                    except Exception as exc:
                        logger.warning(
                            "youtube_poll: ai_dispatch_failed message_id=%s error=%s",
                            db_id, type(exc).__name__,
                        )

    finally:
        await redis.aclose()

    logger.info("youtube_poll: finished new=%d skipped=%d", total_new, total_skipped)
    return {"new": total_new, "skipped": total_skipped}


async def _upsert_comment(org_id: object, channel_id: str, comment: dict) -> tuple | None:
    async with get_async_session() as session:
        await set_rls_context(session, org_id)

        sender_id = comment.get("author_channel_id") or comment.get("author_name", "")
        sender_name = comment.get("author_name", "")
        body = comment.get("text", "")
        comment_id = comment.get("id", "")
        thread_id = comment.get("thread_id", comment_id)
        video_id = comment.get("video_id", "")

        conv_row = (await session.execute(
            text("""
                INSERT INTO conversations
                  (id, org_id, platform, contact_platform_id, contact_name,
                   last_message_at, last_message_body, last_message_direction, unread_count)
                VALUES
                  (gen_random_uuid(), CAST(:oid AS UUID), 'youtube', :sid, :sname,
                   now(), :body, 'inbound', 0)
                ON CONFLICT (org_id, platform, contact_platform_id) DO UPDATE SET
                  last_message_at         = EXCLUDED.last_message_at,
                  last_message_body       = EXCLUDED.last_message_body,
                  last_message_direction  = 'inbound',
                  updated_at              = now()
                RETURNING id
            """),
            {
                "oid": str(org_id),
                "sid": sender_id,
                "sname": sender_name or sender_id,
                "body": body[:500],
            },
        )).fetchone()
        conv_id = str(conv_row[0]) if conv_row else None

        insert_result = await session.execute(
            text("""
                INSERT INTO inbox_messages
                  (org_id, platform, message_type, status, platform_message_id,
                   sender_platform_id, sender_name, body, conversation_id, metadata)
                VALUES
                  (:org_id, 'youtube', 'comment', 'unread', :cid,
                   :sender_id, :sender_name, :body,
                   CAST(:conv_id AS UUID), CAST(:meta AS jsonb))
                ON CONFLICT DO NOTHING
                RETURNING id, created_at
            """),
            {
                "org_id": str(org_id),
                "cid": comment_id,
                "sender_id": sender_id,
                "sender_name": sender_name or sender_id,
                "body": body,
                "conv_id": conv_id,
                "meta": json.dumps({
                    "thread_id": thread_id,
                    "video_id": video_id,
                    "channel_id": channel_id,
                    "message_type": "comment",
                }),
            },
        )
        new_row = insert_result.fetchone()
        if new_row is not None:
            await session.execute(
                text("UPDATE conversations SET unread_count = unread_count + 1, updated_at = now() WHERE id = CAST(:cid AS UUID)"),
                {"cid": conv_id},
            )
        await session.commit()

    return (new_row[0], new_row[1]) if new_row is not None else None


async def _emit(
    event_bus: object,
    org_id: str,
    db_id: str,
    comment: dict,
    created_at: str,
) -> None:
    from shared.eventbus.schemas import TOPIC_INBOX_NEW_MESSAGE, PycoreEvent  # noqa: PLC0415

    try:
        await event_bus.publish(  # type: ignore[attr-defined]
            TOPIC_INBOX_NEW_MESSAGE,
            PycoreEvent(
                event_type=TOPIC_INBOX_NEW_MESSAGE,
                org_id=org_id,
                payload={
                    "id": db_id,
                    "platform": "youtube",
                    "platform_message_id": comment.get("id", ""),
                    "sender_name": comment.get("author_name", ""),
                    "sender_platform_id": comment.get("author_channel_id", ""),
                    "body": comment.get("text", ""),
                    "status": "unread",
                    "created_at": created_at,
                    "metadata": {
                        "message_type": "comment",
                        "thread_id": comment.get("thread_id", ""),
                        "video_id": comment.get("video_id", ""),
                    },
                },
            ),
            partition_key="ws-fanout",
        )
    except Exception as exc:
        logger.warning(
            "youtube_poll: ws publish failed comment_id=%s error=%s",
            comment.get("id"), type(exc).__name__,
        )
