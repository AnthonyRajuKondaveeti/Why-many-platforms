"""conversation_router — Pre-grouped conversation endpoints.

Endpoints
─────────
  GET /social/conversations                       List conversations (cursor-paginated).
  GET /social/conversations/{id}/messages         Messages for one conversation.

Both endpoints require Permission.READ_INBOX.
Echo rows and grouping logic live entirely in the backend — the frontend
receives clean, deduplicated conversation data ready to render.
"""

from __future__ import annotations

import logging
from datetime import datetime
from uuid import UUID

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, ConfigDict
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from shared.auth.middleware import JWTClaims, get_authed_session
from shared.auth.rbac import Permission, require_permission

logger = logging.getLogger(__name__)

router = APIRouter(tags=["conversations"])


# ── Response models ───────────────────────────────────────────────────────────

class ConversationOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    platform: str
    contact_platform_id: str
    contact_name: str | None
    last_message_at: datetime
    last_message_body: str | None
    last_message_direction: str   # "inbound" | "outbound"
    unread_count: int


class ConversationListResponse(BaseModel):
    conversations: list[ConversationOut]
    next_cursor: str | None


class MessageOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    platform: str
    platform_message_id: str
    sender_name: str | None
    body: str | None
    status: str
    created_at: datetime
    direction: str   # "inbound" | "outbound"
    metadata: dict | None = None

    # Outbound-only: mirrors the linked posts row (see migration 027) so the
    # UI can show whether a sent reply actually delivered. NULL for inbound
    # messages, and for outbound ones sent before this field existed.
    delivery_status: str | None = None   # scheduled | publishing | published | failed | cancelled
    platform_post_id: str | None = None
    delivery_error: str | None = None


class ConversationMessagesResponse(BaseModel):
    messages: list[MessageOut]
    next_cursor: str | None


# ── GET /social/conversations ─────────────────────────────────────────────────

@router.get("/social/conversations", response_model=ConversationListResponse)
async def list_conversations(
    platform: str | None = Query(None),
    before: str | None = Query(None, description="ISO-8601 last_message_at cursor"),
    limit: int = Query(50, ge=1, le=100),
    claims: JWTClaims = Depends(require_permission(Permission.READ_INBOX)),
    session: AsyncSession = Depends(get_authed_session),
) -> ConversationListResponse:
    """Return cursor-paginated conversations for the authed org, newest first."""
    from services.social_api.models.conversation_model import Conversation  # noqa: PLC0415

    stmt = (
        select(Conversation)
        .where(Conversation.org_id == claims.org_id)
        .order_by(Conversation.last_message_at.desc())
    )
    if platform:
        stmt = stmt.where(Conversation.platform == platform)
    if before:
        stmt = stmt.where(Conversation.last_message_at < datetime.fromisoformat(before))

    stmt = stmt.limit(limit + 1)
    rows = list((await session.execute(stmt)).scalars().all())

    next_cursor: str | None = None
    if len(rows) > limit:
        extra = rows.pop()
        next_cursor = extra.last_message_at.isoformat()

    conversations = [
        ConversationOut(
            id=r.id,
            platform=r.platform.value if hasattr(r.platform, "value") else r.platform,
            contact_platform_id=r.contact_platform_id,
            contact_name=r.contact_name,
            last_message_at=r.last_message_at,
            last_message_body=r.last_message_body,
            last_message_direction=r.last_message_direction,
            unread_count=r.unread_count,
        )
        for r in rows
    ]

    logger.info(
        "conversations: listed org_id=%s count=%d has_more=%s",
        claims.org_id, len(conversations), next_cursor is not None,
    )
    return ConversationListResponse(conversations=conversations, next_cursor=next_cursor)


# ── GET /social/conversations/{id}/messages ───────────────────────────────────

@router.get(
    "/social/conversations/{conversation_id}/messages",
    response_model=ConversationMessagesResponse,
)
async def list_conversation_messages(
    conversation_id: UUID,
    before: str | None = Query(None, description="ISO-8601 created_at cursor"),
    limit: int = Query(100, ge=1, le=200),
    claims: JWTClaims = Depends(require_permission(Permission.READ_INBOX)),
    session: AsyncSession = Depends(get_authed_session),
) -> ConversationMessagesResponse:
    """Return all messages for a single conversation, oldest first."""
    from services.social_api.models.conversation_model import Conversation  # noqa: PLC0415
    from services.social_api.models.inbox_model import InboxMessage  # noqa: PLC0415
    from services.social_api.models.post_model import Post  # noqa: PLC0415

    # Verify the conversation belongs to this org (RLS + explicit check).
    conv = (await session.execute(
        select(Conversation).where(
            Conversation.id == conversation_id,
            Conversation.org_id == claims.org_id,
        )
    )).scalar_one_or_none()
    if conv is None:
        from fastapi import HTTPException
        raise HTTPException(status_code=404, detail="Conversation not found")

    # Outer join to the linked post (outbound messages only) so the response
    # can carry live delivery status without a second round-trip per message.
    stmt = (
        select(InboxMessage, Post)
        .outerjoin(Post, InboxMessage.post_id == Post.id)
        .where(InboxMessage.conversation_id == conversation_id)
        .order_by(InboxMessage.created_at.asc())
    )
    if before:
        stmt = stmt.where(InboxMessage.created_at < datetime.fromisoformat(before))
    stmt = stmt.limit(limit + 1)

    rows = list((await session.execute(stmt)).all())

    next_cursor: str | None = None
    if len(rows) > limit:
        extra_msg, _extra_post = rows.pop()
        next_cursor = extra_msg.created_at.isoformat()

    messages = [
        MessageOut(
            id=r.id,
            platform=r.platform.value if hasattr(r.platform, "value") else r.platform,
            platform_message_id=r.platform_message_id,
            sender_name=r.sender_name,
            body=r.body,
            status=r.status.value if hasattr(r.status, "value") else r.status,
            created_at=r.created_at,
            direction=(
                "outbound"
                if (r.metadata_ or {}).get("direction") == "outbound"
                else "inbound"
            ),
            metadata=r.metadata_,
            delivery_status=(
                post.status.value if post is not None and hasattr(post.status, "value") else post.status
            ) if post is not None else None,
            platform_post_id=post.platform_post_id if post is not None else None,
            delivery_error=post.last_error if post is not None else None,
        )
        for r, post in rows
    ]

    return ConversationMessagesResponse(messages=messages, next_cursor=next_cursor)
