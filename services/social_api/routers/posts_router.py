"""posts_router — Post composer API (Phase 3A-1).

Endpoints
─────────
  POST   /social/posts              Create a post (always status=scheduled).
  PATCH  /social/posts/{id}         Edit content / schedule while mutable.
  DELETE /social/posts/{id}         Cancel a post (sets status=cancelled).
  GET    /social/posts              List posts with optional filters.

Auth model
──────────
All endpoints require Permission.SCHEDULE_POST.
OWNER and ADMIN carry this permission; AGENT and ANALYST do not.

State machine (enforced in post_service)
────────────────────────────────────────
  SCHEDULED → PUBLISHING → PUBLISHED
                       ↘ FAILED
  SCHEDULED → CANCELLED

Every post is created directly in SCHEDULED — there is no DRAFT intermediate,
because nothing ever promotes a DRAFT row (the Celery beat only queries
status='scheduled'). A future scheduled_for just means the beat won't pick
the row up until it's due.

PATCH and DELETE are rejected with HTTP 409 once status leaves {DRAFT, SCHEDULED}
(DRAFT is still accepted defensively for rows created outside this API, e.g.
via the posts table's column default).

Idempotency / double-publish guard
───────────────────────────────────
The PUBLISHING status acts as a distributed lock in the Celery worker:
the worker issues UPDATE … WHERE status='scheduled' returning the row, and
only proceeds if it got exactly one row back.  This service layer never
sets status=PUBLISHING — it only manages the pre-publish states.

EventBus
────────
A social.post.scheduled event is published after every successful state
change (create, update, cancel).  Publishing is non-fatal: if the bus is
degraded the HTTP response still succeeds and the error is logged.
"""

from __future__ import annotations

import logging
import uuid
from datetime import datetime
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, ConfigDict

from services.social_api.services import post_service
from shared.auth.middleware import JWTClaims, get_authed_session
from shared.auth.rbac import Permission, require_permission
from sqlalchemy.ext.asyncio import AsyncSession

logger = logging.getLogger(__name__)

router = APIRouter(tags=["posts"])


# ── Pydantic models ───────────────────────────────────────────────────────────

class CreatePostRequest(BaseModel):
    account_id: uuid.UUID
    content: str
    media_urls: list[str] | None = None
    scheduled_for: datetime | None = None
    platform_specific_options: dict[str, Any] | None = None


class UpdatePostRequest(BaseModel):
    content: str | None = None
    media_urls: list[str] | None = None
    scheduled_for: datetime | None = None
    platform_specific_options: dict[str, Any] | None = None


class PostResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    org_id: uuid.UUID
    connected_account_id: uuid.UUID | None
    platform: str
    post_type: str
    status: str
    body: str
    media_urls: list[Any] | None
    platform_options: dict[str, Any] | None
    thread_id: str | None
    in_reply_to_message_id: uuid.UUID | None
    scheduled_for: datetime | None
    published_at: datetime | None
    platform_post_id: str | None
    retry_count: int
    created_at: datetime
    updated_at: datetime


class PostListResponse(BaseModel):
    posts: list[PostResponse]
    next_cursor: str | None


# ── Helpers ───────────────────────────────────────────────────────────────────

def _to_response(post: Any) -> PostResponse:
    return PostResponse(
        id=post.id,
        org_id=post.org_id,
        connected_account_id=post.connected_account_id,
        platform=post.platform.value if hasattr(post.platform, "value") else post.platform,
        post_type=post.post_type.value if hasattr(post.post_type, "value") else post.post_type,
        status=post.status.value if hasattr(post.status, "value") else post.status,
        body=post.body,
        media_urls=post.media_urls,
        platform_options=post.platform_options,
        thread_id=post.thread_id,
        in_reply_to_message_id=post.in_reply_to_message_id,
        scheduled_for=post.scheduled_for,
        published_at=post.published_at,
        platform_post_id=post.platform_post_id,
        retry_count=post.retry_count,
        created_at=post.created_at,
        updated_at=post.updated_at,
    )


# ── POST /social/posts ────────────────────────────────────────────────────────

@router.post("/social/posts", response_model=PostResponse, status_code=201)
async def create_post(
    body: CreatePostRequest,
    request: Request,
    claims: JWTClaims = Depends(require_permission(Permission.SCHEDULE_POST)),
    session: AsyncSession = Depends(get_authed_session),
) -> PostResponse:
    """Create a post. Always created as status=scheduled.

    - ``scheduled_for`` absent or null → stamped to now() (publish immediately).
    - ``scheduled_for`` set            → stored as-is; the Celery beat queues it
      once that time is due.
    """
    post = await post_service.create_post(
        session=session,
        event_bus=request.app.state.event_bus,
        org_id=claims.org_id,
        account_id=body.account_id,
        content=body.content,
        media_urls=body.media_urls,
        scheduled_for=body.scheduled_for,
        platform_options=body.platform_specific_options,
    )
    return _to_response(post)


# ── PATCH /social/posts/{post_id} ─────────────────────────────────────────────

@router.patch("/social/posts/{post_id}", response_model=PostResponse)
async def update_post(
    post_id: uuid.UUID,
    body: UpdatePostRequest,
    request: Request,
    claims: JWTClaims = Depends(require_permission(Permission.SCHEDULE_POST)),
    session: AsyncSession = Depends(get_authed_session),
) -> PostResponse:
    """Edit content or schedule while status is draft or scheduled.

    Only fields present in the request body are updated.  Sending
    ``{"scheduled_for": null}`` clears the scheduled time, stamps it to now(),
    and (re)sets status=scheduled (immediate queue).  Sending a concrete
    ``scheduled_for`` keeps/moves the post to status=scheduled for that future
    time.  Omitting ``scheduled_for`` entirely leaves both the time and status
    unchanged.

    Returns HTTP 409 if the post has already entered publishing or beyond.
    """
    fields_set = body.model_fields_set
    updates: dict[str, Any] = {}

    if "content" in fields_set:
        updates["body"] = body.content
    if "media_urls" in fields_set:
        updates["media_urls"] = body.media_urls
    if "scheduled_for" in fields_set:
        updates["scheduled_for"] = body.scheduled_for
    if "platform_specific_options" in fields_set:
        updates["platform_options"] = body.platform_specific_options

    if not updates:
        # Nothing to change — fetch and return current state without a commit.
        from sqlalchemy import select  # noqa: PLC0415
        from services.social_api.models.post_model import Post  # noqa: PLC0415

        result = await session.execute(
            select(Post).where(Post.id == post_id, Post.org_id == claims.org_id)
        )
        post = result.scalar_one_or_none()
        if post is None:
            raise HTTPException(status_code=404, detail="Post not found")
        return _to_response(post)

    post = await post_service.update_post(
        session=session,
        event_bus=request.app.state.event_bus,
        post_id=post_id,
        org_id=claims.org_id,
        updates=updates,
    )
    return _to_response(post)


# ── DELETE /social/posts/{post_id} ────────────────────────────────────────────

@router.delete("/social/posts/{post_id}", response_model=PostResponse)
async def cancel_post(
    post_id: uuid.UUID,
    request: Request,
    claims: JWTClaims = Depends(require_permission(Permission.SCHEDULE_POST)),
    session: AsyncSession = Depends(get_authed_session),
) -> PostResponse:
    """Cancel a scheduled or draft post (sets status=cancelled).

    Returns HTTP 409 if the post is already in publishing, published, failed,
    or cancelled state.  Returns the updated post on success.
    """
    post = await post_service.cancel_post(
        session=session,
        event_bus=request.app.state.event_bus,
        post_id=post_id,
        org_id=claims.org_id,
    )
    return _to_response(post)


# ── GET /social/posts ─────────────────────────────────────────────────────────

@router.get("/social/posts", response_model=PostListResponse)
async def list_posts(
    status: str | None = Query(None, description="Filter by post status"),
    account_id: uuid.UUID | None = Query(None, description="Filter by connected account"),
    from_date: datetime | None = Query(None, description="Filter posts created at or after this ISO-8601 datetime"),
    to_date: datetime | None = Query(None, description="Filter posts created at or before this ISO-8601 datetime"),
    limit: int = Query(50, ge=1, le=100),
    before: str | None = Query(None, description="Cursor: ISO-8601 created_at of the last seen post"),
    claims: JWTClaims = Depends(require_permission(Permission.SCHEDULE_POST)),
    session: AsyncSession = Depends(get_authed_session),
) -> PostListResponse:
    """Return a cursor-paginated list of posts for the authenticated org.

    RLS on the posts table guarantees only rows belonging to the caller's
    org_id are visible.  The explicit org_id filter below is defence-in-depth.
    Pass the returned next_cursor as the ``before`` parameter for the next page.
    """
    posts, next_cursor = await post_service.list_posts(
        session=session,
        org_id=claims.org_id,
        status=status,
        account_id=account_id,
        from_date=from_date,
        to_date=to_date,
        limit=limit,
        before=before,
    )

    logger.info(
        "posts: listed count=%d org_id=%s",
        len(posts),
        claims.org_id,
    )

    return PostListResponse(
        posts=[_to_response(p) for p in posts],
        next_cursor=next_cursor,
    )
