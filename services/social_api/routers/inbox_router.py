"""inbox_router — Unified inbox endpoints.

Endpoints
─────────
  GET   /social/inbox                   List inbox messages (cursor-paginated).
  PATCH /social/inbox/{message_id}/status  Update read/snoozed status.

Auth model
──────────
Both endpoints require Permission.READ_INBOX.
OWNER, ADMIN, AGENT, and ANALYST all carry READ_INBOX.

Security
────────
• RLS is set via set_rls_context so cross-tenant reads are blocked at the DB.
• PATCH status only allows "read" and "snoozed" — no status escalation.
• No token or credential fields are exposed in any response model.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, ConfigDict
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from shared.auth.middleware import JWTClaims, get_authed_session
from shared.auth.rbac import Permission, require_permission

logger = logging.getLogger(__name__)

router = APIRouter(tags=["inbox"])


# ── Response / request models ─────────────────────────────────────────────────

class InboxMessageOut(BaseModel):
    """Serialised inbox message — no PII token fields."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    platform: str
    platform_message_id: str
    sender_name: str | None
    body: str | None
    status: str
    created_at: datetime
    metadata: dict | None = None


class InboxListResponse(BaseModel):
    messages: list[InboxMessageOut]
    next_cursor: str | None


class StatusUpdateRequest(BaseModel):
    status: Literal["read", "snoozed"]


# ── GET /social/inbox ─────────────────────────────────────────────────────────

@router.get("/social/inbox", response_model=InboxListResponse)
async def list_inbox_messages(
    platform: str | None = Query(None),
    status: str | None = Query(None),
    thread_id: str | None = Query(None),
    before: str | None = Query(
        None,
        description="Cursor: ISO-8601 created_at of the last seen message",
    ),
    limit: int = Query(50, ge=1, le=100),
    claims: JWTClaims = Depends(require_permission(Permission.READ_INBOX)),
    session: AsyncSession = Depends(get_authed_session),
) -> InboxListResponse:
    """Return a cursor-paginated list of inbox messages for the authed org.

    Cursor pagination uses ``created_at`` DESC.  Pass the ``next_cursor``
    from the previous response as the ``before`` query parameter to fetch the
    next page.

    RLS on ``inbox_messages`` guarantees that only rows belonging to the
    caller's ``org_id`` are ever returned — the explicit org_id filter below
    is an extra defence-in-depth check.
    """
    from services.social_api.models.inbox_model import InboxMessage  # noqa: PLC0415

    stmt = (
        select(InboxMessage)
        .where(InboxMessage.org_id == claims.org_id)
        .order_by(InboxMessage.created_at.desc())
    )

    if platform is not None:
        stmt = stmt.where(InboxMessage.platform == platform)

    if status is not None:
        stmt = stmt.where(InboxMessage.status == status)

    if thread_id is not None:
        # thread_id lives in the metadata_ JSONB column
        stmt = stmt.where(
            InboxMessage.metadata_["thread_id"].as_string() == thread_id
        )

    if before is not None:
        # Cursor: fetch rows strictly older than the cursor timestamp
        before_dt = datetime.fromisoformat(before)
        stmt = stmt.where(InboxMessage.created_at < before_dt)

    # Fetch one extra row to detect whether another page exists
    stmt = stmt.limit(limit + 1)

    result = await session.execute(stmt)
    rows = list(result.scalars().all())

    next_cursor: str | None = None
    if len(rows) > limit:
        # Pop the sentinel row and derive the cursor from its created_at
        extra = rows.pop()
        next_cursor = extra.created_at.isoformat()

    messages = [
        InboxMessageOut(
            id=row.id,
            platform=(
                row.platform.value if hasattr(row.platform, "value") else row.platform
            ),
            platform_message_id=row.platform_message_id,
            sender_name=row.sender_name,
            body=row.body,
            status=(
                row.status.value if hasattr(row.status, "value") else row.status
            ),
            created_at=row.created_at,
            metadata=row.metadata_,
        )
        for row in rows
    ]

    logger.info(
        "inbox: listed messages org_id=%s count=%d has_more=%s",
        claims.org_id,
        len(messages),
        next_cursor is not None,
    )

    return InboxListResponse(messages=messages, next_cursor=next_cursor)


# ── PATCH /social/inbox/{message_id}/status ───────────────────────────────────

@router.patch("/social/inbox/{message_id}/status", response_model=InboxMessageOut)
async def update_message_status(
    message_id: UUID,
    body: StatusUpdateRequest,
    claims: JWTClaims = Depends(require_permission(Permission.READ_INBOX)),
    session: AsyncSession = Depends(get_authed_session),
) -> InboxMessageOut:
    """Mark an inbox message as read or snoozed.

    RLS ensures the message belongs to the caller's org — we still filter by
    org_id explicitly for defence-in-depth.  Returns 404 if the message does
    not exist or does not belong to this org.
    """
    from services.social_api.models.inbox_model import InboxMessage  # noqa: PLC0415

    # Fetch the row first so we can return the full updated object
    result = await session.execute(
        select(InboxMessage).where(
            InboxMessage.id == message_id,
            InboxMessage.org_id == claims.org_id,
        )
    )
    message = result.scalar_one_or_none()

    if message is None:
        raise HTTPException(status_code=404, detail="Message not found")

    # Apply the status update
    await session.execute(
        update(InboxMessage)
        .where(InboxMessage.id == message_id)
        .values(status=body.status)
    )
    await session.flush()

    # Refresh the in-memory object so it reflects the new status
    await session.refresh(message)

    logger.info(
        "inbox: status updated message_id=%s status=%s org_id=%s user_id=%s",
        message_id,
        body.status,
        claims.org_id,
        claims.user_id,
    )

    return InboxMessageOut(
        id=message.id,
        platform=(
            message.platform.value
            if hasattr(message.platform, "value")
            else message.platform
        ),
        platform_message_id=message.platform_message_id,
        sender_name=message.sender_name,
        body=message.body,
        status=body.status,  # use the requested value — refresh may be async
        created_at=message.created_at,
        metadata=message.metadata_,
    )
