"""inbox_service — DB query logic for the unified inbox router."""

from __future__ import annotations

import logging
import uuid
from datetime import datetime

from fastapi import HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

logger = logging.getLogger(__name__)


async def list_messages(
    *,
    session: AsyncSession,
    org_id: uuid.UUID,
    platform: str | None = None,
    status: str | None = None,
    thread_id: str | None = None,
    before: str | None = None,
    limit: int = 50,
):
    """Return (rows, next_cursor) for the legacy inbox list endpoint.

    Echo filtering now happens at write time (oauth_router / post_service),
    so no additional read-side exclusions are needed here.
    """
    from services.social_api.models.inbox_model import InboxMessage  # noqa: PLC0415

    stmt = (
        select(InboxMessage)
        .where(InboxMessage.org_id == org_id)
        .order_by(InboxMessage.created_at.desc())
    )

    if platform is not None:
        stmt = stmt.where(InboxMessage.platform == platform)
    if status is not None:
        stmt = stmt.where(InboxMessage.status == status)
    if thread_id is not None:
        stmt = stmt.where(
            InboxMessage.metadata_["thread_id"].as_string() == thread_id
        )
    if before is not None:
        before_dt = datetime.fromisoformat(before)
        stmt = stmt.where(InboxMessage.created_at < before_dt)

    stmt = stmt.limit(limit + 1)
    result = await session.execute(stmt)
    rows = list(result.scalars().all())

    next_cursor: str | None = None
    if len(rows) > limit:
        extra = rows.pop()
        next_cursor = extra.created_at.isoformat()

    return rows, next_cursor


async def get_message(
    *,
    session: AsyncSession,
    org_id: uuid.UUID,
    message_id: uuid.UUID,
):
    """Return a single inbox message belonging to org_id, or None."""
    from services.social_api.models.inbox_model import InboxMessage  # noqa: PLC0415

    result = await session.execute(
        select(InboxMessage).where(
            InboxMessage.id == message_id,
            InboxMessage.org_id == org_id,
        )
    )
    return result.scalar_one_or_none()


async def set_message_status(
    *,
    session: AsyncSession,
    org_id: uuid.UUID,
    message_id: uuid.UUID,
    status: str,
):
    """Update the status of a single inbox message and return the updated row."""
    from sqlalchemy import text  # noqa: PLC0415
    from services.social_api.models.inbox_model import InboxMessage  # noqa: PLC0415

    result = await session.execute(
        select(InboxMessage)
        .where(InboxMessage.id == message_id, InboxMessage.org_id == org_id)
        .with_for_update()
    )
    message = result.scalar_one_or_none()
    if message is None:
        raise HTTPException(status_code=404, detail="Message not found")

    was_unread = (str(message.status) == "unread")
    message.status = status
    await session.flush()

    # Decrement conversation unread_count when a message moves out of unread.
    # The reply path resets the whole count to 0 — this handles read/snooze.
    if was_unread and status in ("read", "snoozed") and message.conversation_id:
        await session.execute(
            text("""
                UPDATE conversations
                SET unread_count = GREATEST(0, unread_count - 1),
                    updated_at   = now()
                WHERE id = CAST(:conv_id AS UUID)
            """),
            {"conv_id": str(message.conversation_id)},
        )

    logger.info(
        "inbox_service: status updated message_id=%s status=%s org_id=%s",
        message_id, status, org_id,
    )
    return message
