"""workers.tasks.linkedin_poll — Poll LinkedIn org page posts for new comments.

Queue: inbox_queue  (concurrency=8, prefetch=4)

poll_linkedin_comments  (beat, every 10 minutes — see workers.celery.beat)
    For every active LinkedIn org-page connected account
    (platform_user_id starts with "urn:li:organization:"), fetches the 20 most
    recent UGC posts and their comments from the last 15 minutes. New comments
    are upserted into inbox_messages and conversations.

Why polling instead of webhooks
────────────────────────────────
LinkedIn's Organization Social Action Notification webhooks require the
Marketing Developer Platform partner programme. Regular OAuth apps must poll
/v2/socialActions/{postUrn}/comments. This task provides near-real-time
comment ingestion without partner status.

Idempotency
───────────
inbox_messages has a unique constraint on (org_id, platform, platform_message_id).
Re-inserting a known comment silently does nothing (ON CONFLICT DO NOTHING).

Rate-limit handling
───────────────────
When the connector returns rate_limited for a given account, all remaining
posts for that account are skipped. The beat fires again in 10 minutes.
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

_ORG_URN_PREFIX = "urn:li:organization:"
_COMMENT_LOOKBACK_MINUTES = 15
_MAX_POSTS_PER_ACCOUNT = 20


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
    name="workers.tasks.linkedin_poll.poll_linkedin_comments",
    queue="inbox_queue",
    max_retries=0,
    ignore_result=True,
    acks_late=True,
    reject_on_worker_lost=True,
)
def poll_linkedin_comments(self: CeleryBaseTask) -> dict:  # type: ignore[override]
    """Beat: poll LinkedIn org page posts for new comments."""
    return run_async(_poll_async())


async def _poll_async() -> dict:
    _init_db()

    redis = aioredis.from_url(_redis_url(), decode_responses=False)

    from shared.config.secrets import get_secret_provider            # noqa: PLC0415
    from shared.security.token_encryption import (                   # noqa: PLC0415
        TokenDecryptionError,
        decrypt_token,
    )
    from shared.connectors.base import TokenPair                     # noqa: PLC0415
    from shared.connectors.linkedin import LinkedInConnector         # noqa: PLC0415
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
                        "       access_token_enc, refresh_token_enc, expires_at, scopes "
                        "FROM connected_accounts "
                        "WHERE org_id = :org_id "
                        "  AND platform = 'linkedin' "
                        "  AND is_active = TRUE "
                        "  AND platform_user_id LIKE :prefix",
                    ),
                    {"org_id": str(org_id), "prefix": f"{_ORG_URN_PREFIX}%"},
                )
                accounts.extend(result.fetchall())

        for row in accounts:
            account_id, org_id, org_urn, org_name, token_enc, _, expires_at, scopes = row

            try:
                access_token = await decrypt_token(bytes(token_enc), secret_provider)
            except TokenDecryptionError:
                logger.warning(
                    "linkedin_poll: token decryption failed account_id=%s", account_id
                )
                total_skipped += 1
                continue

            connector = LinkedInConnector(
                client_id=os.environ.get("LINKEDIN_CLIENT_ID", ""),
                secret_provider=secret_provider,
            )
            token_pair = TokenPair(
                access_token=access_token,
                platform_user_id=org_urn,
                refresh_token=None,
                expires_at=expires_at,
                scopes=scopes or [],
                platform_username=org_name,
            )

            # Fetch recent posts for this org.
            posts_result = await connector.fetch_recent_posts_for_author(
                author_urn=org_urn,
                access_token=access_token,
                count=_MAX_POSTS_PER_ACCOUNT,
            )
            if not posts_result.success:
                if posts_result.error_code == "rate_limited":
                    logger.warning(
                        "linkedin_poll: rate limited account_id=%s", account_id
                    )
                    total_skipped += 1
                    continue
                logger.warning(
                    "linkedin_poll: fetch_posts failed account_id=%s error=%s",
                    account_id, posts_result.error_code,
                )
                total_skipped += 1
                continue

            post_urns = posts_result.data or []
            rate_limited = False

            for post_urn in post_urns:
                if rate_limited:
                    break

                comments_result = await connector.fetch_comments(
                    account_id=str(account_id),
                    token_pair=token_pair,
                    post_id=post_urn,
                    since=since,
                )

                if not comments_result.success:
                    if comments_result.error_code == "rate_limited":
                        rate_limited = True
                        logger.warning(
                            "linkedin_poll: rate limited on comments account_id=%s post_urn=%s",
                            account_id, post_urn,
                        )
                    continue

                for comment in (comments_result.data or []):
                    new_row = await _upsert_comment(
                        session_org_id=org_id,
                        org_urn=org_urn,
                        post_urn=post_urn,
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
                            post_urn=post_urn,
                            created_at=created_at.isoformat(),
                        )

    finally:
        await redis.aclose()

    logger.info(
        "linkedin_poll: finished new=%d skipped=%d", total_new, total_skipped
    )
    return {"new": total_new, "skipped": total_skipped}


async def _upsert_comment(
    session_org_id: object,
    org_urn: str,
    post_urn: str,
    comment: object,
) -> tuple | None:
    """Upsert a single LinkedIn comment into inbox_messages + conversations."""
    from shared.connectors.base import InboxMessage  # noqa: PLC0415

    msg: InboxMessage = comment  # type: ignore[assignment]
    org_id = session_org_id

    async with get_async_session() as session:
        await set_rls_context(session, org_id)
        conv_row = (await session.execute(
            text("""
                INSERT INTO conversations
                  (id, org_id, platform, contact_platform_id, contact_name,
                   last_message_at, last_message_body, last_message_direction, unread_count)
                VALUES
                  (gen_random_uuid(), CAST(:oid AS UUID), 'linkedin', :sid, :sname,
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
                "sid": msg.sender_platform_id,
                "sname": msg.sender_name or msg.sender_platform_id,
                "body": (msg.content or "")[:500],
            },
        )).fetchone()
        conv_id = str(conv_row[0]) if conv_row else None

        insert_result = await session.execute(
            text("""
                INSERT INTO inbox_messages
                  (org_id, platform, message_type, status, platform_message_id,
                   sender_platform_id, sender_name, body, conversation_id, metadata)
                VALUES
                  (:org_id, 'linkedin', 'comment', 'unread', :cid,
                   :sender_id, :sender_name, :body,
                   CAST(:conv_id AS UUID), CAST(:meta AS jsonb))
                ON CONFLICT DO NOTHING
                RETURNING id, created_at
            """),
            {
                "org_id": str(org_id),
                "cid": msg.platform_message_id,
                "sender_id": msg.sender_platform_id,
                "sender_name": msg.sender_name or msg.sender_platform_id,
                "body": msg.content or "",
                "conv_id": conv_id,
                "meta": json.dumps({
                    "post_urn": post_urn,
                    "org_urn": org_urn,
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
    comment: object,
    post_urn: str,
    created_at: str,
) -> None:
    from shared.connectors.base import InboxMessage  # noqa: PLC0415
    from shared.eventbus.schemas import TOPIC_INBOX_NEW_MESSAGE, PycoreEvent  # noqa: PLC0415

    msg: InboxMessage = comment  # type: ignore[assignment]
    try:
        await event_bus.publish(  # type: ignore[attr-defined]
            TOPIC_INBOX_NEW_MESSAGE,
            PycoreEvent(
                event_type=TOPIC_INBOX_NEW_MESSAGE,
                org_id=org_id,
                payload={
                    "id": db_id,
                    "platform": "linkedin",
                    "platform_message_id": msg.platform_message_id,
                    "sender_name": msg.sender_name or msg.sender_platform_id,
                    "sender_platform_id": msg.sender_platform_id,
                    "body": msg.content or "",
                    "status": "unread",
                    "created_at": created_at,
                    "metadata": {"message_type": "comment", "post_urn": post_urn},
                },
            ),
            partition_key="ws-fanout",
        )
    except Exception as exc:
        logger.warning(
            "linkedin_poll: ws publish failed msg_id=%s error=%s",
            msg.platform_message_id, type(exc).__name__,
        )
