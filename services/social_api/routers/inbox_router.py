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

import asyncio
import logging
import os
from datetime import datetime
from typing import Literal
from uuid import UUID

from celery import Celery
from fastapi import APIRouter, Depends, Query, Request
from pydantic import BaseModel, ConfigDict
from sqlalchemy.ext.asyncio import AsyncSession

from services.social_api.services import inbox_service, post_service
from shared.auth.middleware import JWTClaims, get_authed_session
from shared.auth.rbac import Permission, require_permission

# Minimal Celery sender — only needs the broker URL, not the full workers app.
# social-api does NOT import the workers package; it just pushes task messages.
_celery_sender = Celery(
    broker=os.environ.get("CELERY_BROKER_URL", "redis://redis:6379/1"),
)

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
    sender_platform_id: str | None = None
    body: str | None
    status: str
    created_at: datetime
    metadata: dict | None = None
    # Top-level direction so the frontend does not need to inspect metadata.
    # "inbound"  — message received from a contact.
    # "outbound" — reply sent by the account owner (stored by post_service).
    direction: str = "inbound"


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
    rows, next_cursor = await inbox_service.list_messages(
        session=session,
        org_id=claims.org_id,
        platform=platform,
        status=status,
        thread_id=thread_id,
        before=before,
        limit=limit,
    )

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
            sender_platform_id=row.sender_platform_id,
            metadata=row.metadata_,
            direction=(
                "outbound"
                if (row.metadata_ or {}).get("direction") == "outbound"
                else "inbound"
            ),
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
    message = await inbox_service.set_message_status(
        session=session,
        org_id=claims.org_id,
        message_id=message_id,
        status=body.status,
    )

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


# ── POST /social/inbox/{message_id}/reply ─────────────────────────────────────


class ReplyRequest(BaseModel):
    content: str


class ReplyResponse(BaseModel):
    post_id: UUID
    status: str


@router.post(
    "/social/inbox/{message_id}/reply",
    response_model=ReplyResponse,
    status_code=201,
)
async def reply_to_message(
    message_id: UUID,
    body: ReplyRequest,
    request: Request,
    claims: JWTClaims = Depends(require_permission(Permission.REPLY)),
    session: AsyncSession = Depends(get_authed_session),
) -> ReplyResponse:
    """Compose and immediately queue a reply to an inbox message.

    Creates a posts row (post_type=reply, status=scheduled) and marks the
    source inbox message as "replied" — both in a single transaction.

    The post is then dispatched directly to publishing_queue so it is
    published without waiting for the Celery beat's next polling cycle.
    This gives replies sub-second queue latency rather than up-to-60-second
    beat latency.

    The reply goes through the identical publishing pipeline as a scheduled
    post: the same Celery task, the same circuit breakers, the same DLQ.
    There is no separate "fast path" code — only a direct dispatch vs. beat.

    Returns HTTP 404 if the message does not exist or does not belong to
    the caller's org (RLS defence-in-depth).
    """
    post = await post_service.create_reply(
        session=session,
        event_bus=request.app.state.event_bus,
        org_id=claims.org_id,
        message_id=message_id,
        content=body.content,
    )

    # Commit now, before dispatching to Celery. get_authed_session only commits
    # on dependency teardown (after this handler returns) — dispatching first
    # let the Celery worker query for post.id before the INSERT was actually
    # committed, racing it to a false "post not found" (confirmed in prod: the
    # worker looked up the row 9ms after the task was received and missed it).
    await session.commit()

    # Dispatch immediately to publishing_queue — bypasses beat polling delay.
    # Wrapped in asyncio.to_thread because send_task is a blocking Redis LPUSH.
    try:
        await asyncio.to_thread(
            _celery_sender.send_task,
            "workers.tasks.publishing.publish_post",
            kwargs={"post_id": str(post.id), "org_id": str(claims.org_id)},
            queue="publishing_queue",
        )
        logger.info(
            "inbox: reply queued post_id=%s message_id=%s org_id=%s",
            post.id,
            message_id,
            claims.org_id,
        )
    except Exception as exc:
        # Dispatch failure is non-fatal: the post is committed in status=scheduled
        # so the Celery beat will pick it up on its next poll (at most ~60s delay).
        logger.error(
            "inbox: celery dispatch failed post_id=%s error=%s "
            "(beat will retry via scheduled poll)",
            post.id,
            type(exc).__name__,
        )

    return ReplyResponse(post_id=post.id, status="queued")
