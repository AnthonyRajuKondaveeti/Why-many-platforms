"""post_service — Business logic for composing, scheduling, and cancelling posts.

State machine enforced here:
  SCHEDULED → PUBLISHING → PUBLISHED
                       ↘ FAILED
  SCHEDULED → CANCELLED  (via DELETE endpoint)

Every post is created directly in SCHEDULED (with scheduled_for either the
caller's future timestamp or now() for immediate publish) — there is no DRAFT
intermediate, because nothing ever promotes a DRAFT row: the Celery beat
(schedule_due_posts) only queries status='scheduled'. DRAFT remains a valid
enum value (and the posts table's column default) for rows created outside
this service, but create_post/update_post never assign it.

The "never publish twice" guarantee is upheld by treating PUBLISHING as a
distributed lock: the Celery worker sets status=PUBLISHING in a single
UPDATE … WHERE status='scheduled' before touching any platform API.  This
service only manages the pre-publish states (SCHEDULED / CANCELLED).
"""

from __future__ import annotations

import logging
import uuid
from datetime import UTC, datetime
from typing import Any

from fastapi import HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from services.social_api.models.post_model import Post
from shared.db.enums import MessageStatus, PostStatus, PostType

logger = logging.getLogger(__name__)

_MUTABLE_STATUSES = {PostStatus.DRAFT, PostStatus.SCHEDULED}


async def _get_post_for_org(
    session: AsyncSession,
    post_id: uuid.UUID,
    org_id: uuid.UUID,
) -> Post:
    """Return a post that belongs to org_id, or raise 404."""
    result = await session.execute(
        select(Post).where(Post.id == post_id, Post.org_id == org_id)
    )
    post = result.scalar_one_or_none()
    if post is None:
        raise HTTPException(status_code=404, detail="Post not found")
    return post


async def _emit_status_event(
    event_bus: Any,
    *,
    post_id: uuid.UUID,
    org_id: uuid.UUID,
    platform: str,
    new_status: str,
    scheduled_for_iso: str | None,
) -> None:
    """Publish social.post.scheduled event — non-fatal if the bus is degraded."""
    try:
        from shared.eventbus.schemas import PycoreEvent, TOPIC_POST_SCHEDULED  # noqa: PLC0415

        await event_bus.publish(
            TOPIC_POST_SCHEDULED,
            PycoreEvent(
                event_type=TOPIC_POST_SCHEDULED,
                org_id=str(org_id),
                payload={
                    "post_id": str(post_id),
                    "new_status": new_status,
                    "platform": platform,
                    "scheduled_for": scheduled_for_iso,
                },
            ),
            partition_key=str(org_id),
        )
    except Exception as exc:
        logger.error(
            "posts: status event publish failed post_id=%s status=%s error=%s",
            post_id,
            new_status,
            type(exc).__name__,
        )


def _platform_str(post: Post) -> str:
    return post.platform.value if hasattr(post.platform, "value") else str(post.platform)


async def create_post(
    *,
    session: AsyncSession,
    event_bus: Any,
    org_id: uuid.UUID,
    account_id: uuid.UUID,
    content: str,
    media_urls: list[str] | None,
    scheduled_for: Any,
    platform_options: dict[str, Any] | None,
) -> Post:
    """Create a new post.

    Every post is created directly in status SCHEDULED — there is no DRAFT
    intermediate to promote later, because the Celery beat (schedule_due_posts,
    workers/tasks/publishing.py) only ever queries status='scheduled'; a
    DRAFT row would sit forever with nothing to transition it.

    - scheduled_for=None → scheduled_for stamped to now() (immediate "publish
      now"; also required by migration 021's
      chk_posts_scheduled_for_required_when_scheduled CHECK constraint, which
      forbids status='scheduled' with a NULL scheduled_for)
    - scheduled_for set  → stored as-is; the beat picks it up once it's due
    """
    from services.social_api.models.account_model import ConnectedAccount  # noqa: PLC0415

    result = await session.execute(
        select(ConnectedAccount).where(
            ConnectedAccount.id == account_id,
            ConnectedAccount.org_id == org_id,
        )
    )
    account = result.scalar_one_or_none()
    if account is None:
        raise HTTPException(status_code=404, detail="Account not found")

    status = PostStatus.SCHEDULED
    effective_scheduled_for = scheduled_for if scheduled_for is not None else datetime.now(UTC)

    post = Post(
        org_id=org_id,
        connected_account_id=account.id,
        platform=account.platform,
        status=status,
        body=content,
        media_urls=media_urls,
        scheduled_for=effective_scheduled_for,
        platform_options=platform_options,
    )
    session.add(post)
    await session.flush()
    await session.refresh(post)

    # Capture values before commit (expire_on_commit=False so this is safe,
    # but we capture them to be explicit in the event payload).
    post_id = post.id
    platform = _platform_str(post)
    scheduled_iso = post.scheduled_for.isoformat() if post.scheduled_for else None

    logger.info(
        "posts: created post_id=%s status=%s org_id=%s",
        post_id,
        status.value,
        org_id,
    )

    await _emit_status_event(
        event_bus,
        post_id=post_id,
        org_id=org_id,
        platform=platform,
        new_status=status.value,
        scheduled_for_iso=scheduled_iso,
    )

    return post


async def update_post(
    *,
    session: AsyncSession,
    event_bus: Any,
    post_id: uuid.UUID,
    org_id: uuid.UUID,
    updates: dict[str, Any],
) -> Post:
    """Apply a partial update to a DRAFT or SCHEDULED post.

    ``updates`` is a dict of column-name → new-value for the fields that were
    explicitly included in the PATCH body.  Fields absent from the dict are
    left unchanged.

    If 'scheduled_for' is in updates, status stays/becomes SCHEDULED (there is
    no DRAFT intermediate — see create_post's docstring for why):
      - None  → scheduled_for stamped to now() (publish immediately)
      - value → stored as-is (publish at that time)
    """
    post = await _get_post_for_org(session, post_id, org_id)

    current_status = PostStatus(post.status) if isinstance(post.status, str) else post.status
    if current_status not in _MUTABLE_STATUSES:
        raise HTTPException(
            status_code=409,
            detail=f"Cannot edit a post with status '{current_status.value}'",
        )

    for field, value in updates.items():
        setattr(post, field, value)

    if "scheduled_for" in updates:
        post.status = PostStatus.SCHEDULED
        if updates["scheduled_for"] is None:
            # Same invariant as create_post: a SCHEDULED row must carry a
            # concrete scheduled_for (migration 021's CHECK constraint).
            post.scheduled_for = datetime.now(UTC)

    await session.flush()
    await session.refresh(post)

    final_status = PostStatus(post.status) if isinstance(post.status, str) else post.status
    platform = _platform_str(post)
    scheduled_iso = post.scheduled_for.isoformat() if post.scheduled_for else None

    logger.info(
        "posts: updated post_id=%s status=%s org_id=%s",
        post_id,
        final_status.value,
        org_id,
    )

    await _emit_status_event(
        event_bus,
        post_id=post_id,
        org_id=org_id,
        platform=platform,
        new_status=final_status.value,
        scheduled_for_iso=scheduled_iso,
    )

    return post


async def cancel_post(
    *,
    session: AsyncSession,
    event_bus: Any,
    post_id: uuid.UUID,
    org_id: uuid.UUID,
) -> Post:
    """Cancel a DRAFT or SCHEDULED post by setting status=CANCELLED."""
    post = await _get_post_for_org(session, post_id, org_id)

    current_status = PostStatus(post.status) if isinstance(post.status, str) else post.status
    if current_status not in _MUTABLE_STATUSES:
        raise HTTPException(
            status_code=409,
            detail=f"Cannot cancel a post with status '{current_status.value}'",
        )

    post.status = PostStatus.CANCELLED
    await session.flush()
    await session.refresh(post)

    platform = _platform_str(post)
    scheduled_iso = post.scheduled_for.isoformat() if post.scheduled_for else None

    logger.info("posts: cancelled post_id=%s org_id=%s", post_id, org_id)

    await _emit_status_event(
        event_bus,
        post_id=post_id,
        org_id=org_id,
        platform=platform,
        new_status=PostStatus.CANCELLED.value,
        scheduled_for_iso=scheduled_iso,
    )

    return post


async def create_reply(
    *,
    session: AsyncSession,
    event_bus: Any,
    org_id: uuid.UUID,
    message_id: uuid.UUID,
    content: str,
) -> Post:
    """Create a reply post from an inbox message and mark the message as replied.

    Looks up the InboxMessage to get platform, connected_account_id, and
    thread_id.  Both the new Post row and the status update on InboxMessage
    are committed in a single transaction so they succeed or fail together.
    """
    from services.social_api.models.inbox_model import InboxMessage  # noqa: PLC0415

    result = await session.execute(
        select(InboxMessage).where(
            InboxMessage.id == message_id,
            InboxMessage.org_id == org_id,
        )
    )
    message = result.scalar_one_or_none()
    if message is None:
        from fastapi import HTTPException  # noqa: PLC0415
        raise HTTPException(status_code=404, detail="Message not found")

    msg_type: str = (
        message.message_type.value
        if hasattr(message.message_type, "value")
        else message.message_type
    )
    thread_id: str | None = (message.metadata_ or {}).get("thread_id")
    # For comment replies the thread_id is the comment ID itself:
    #   Instagram → POST /{comment_id}/replies
    #   Facebook  → POST /{comment_id}/comments
    # platform_message_id stores the comment ID; use it when metadata has no thread_id.
    if thread_id is None and msg_type == "comment":
        thread_id = message.platform_message_id
    reply_platform_options: dict = {"message_type": msg_type}
    if msg_type == "dm" and message.sender_platform_id:
        reply_platform_options["recipient_id"] = message.sender_platform_id

    # Resolve connected_account_id — older messages may not have it linked.
    account_id = message.connected_account_id
    if account_id is None:
        from services.social_api.models.account_model import ConnectedAccount  # noqa: PLC0415
        acc_result = await session.execute(
            select(ConnectedAccount).where(
                ConnectedAccount.org_id == org_id,
                ConnectedAccount.platform == message.platform,
                ConnectedAccount.is_active.is_(True),
            ).limit(1)
        )
        acc = acc_result.scalar_one_or_none()
        if acc is not None:
            account_id = acc.id

    post = Post(
        org_id=org_id,
        connected_account_id=account_id,
        platform=message.platform,
        post_type=PostType.REPLY,
        status=PostStatus.SCHEDULED,
        # Immediate send, not a future schedule — but status=SCHEDULED requires
        # a non-NULL scheduled_for (migration 021's check constraint). Using
        # "now" also means the beat's scheduled_for<=now() poll can pick this
        # up as a genuine fallback if the direct celery dispatch below fails,
        # matching what inbox_router.py's reply_to_message already documents.
        scheduled_for=datetime.now(UTC),
        body=content,
        thread_id=thread_id,
        in_reply_to_message_id=message.id,
        platform_options=reply_platform_options,
    )
    session.add(post)
    # Flush now so post.id (server-generated) is available below for the
    # outbound InboxMessage's post_id FK — don't rely on the next raw
    # session.execute() call to autoflush it implicitly.
    await session.flush()

    # Update the conversation's last-message snapshot and reset unread count.
    from sqlalchemy import text as _sa_text  # noqa: PLC0415
    conv_row = (await session.execute(
        _sa_text("""
            UPDATE conversations SET
                last_message_at        = now(),
                last_message_body      = :body,
                last_message_direction = 'outbound',
                unread_count           = 0,
                updated_at             = now()
            WHERE org_id = CAST(:oid AS UUID)
              AND platform = :platform
              AND contact_platform_id = :contact_id
            RETURNING id
        """),
        {
            "body": content[:500],
            "oid": str(org_id),
            "platform": message.platform.value if hasattr(message.platform, "value") else message.platform,
            "contact_id": message.sender_platform_id or "",
        },
    )).fetchone()
    conv_id = conv_row[0] if conv_row else None

    # Save outbound copy to inbox so the thread shows sent messages.
    outbound = InboxMessage(
        org_id=org_id,
        connected_account_id=account_id,
        platform=message.platform,
        message_type=msg_type,
        status="read",
        platform_message_id=f"out:{uuid.uuid4()}",
        sender_platform_id=message.sender_platform_id,
        sender_name="You",
        body=content,
        conversation_id=conv_id,
        post_id=post.id,
        metadata_={"thread_id": thread_id, "direction": "outbound"},
    )
    session.add(outbound)

    # Mark the source message as replied in the same transaction.
    message.status = MessageStatus.REPLIED

    await session.flush()
    await session.refresh(post)
    await session.refresh(outbound)

    post_id = post.id
    platform = _platform_str(post)
    scheduled_iso: str | None = None  # reply posts publish immediately

    # Capture outbound fields before commit (expire_on_commit safety).
    outbound_id = str(outbound.id)
    outbound_pmid = outbound.platform_message_id
    outbound_created_at = outbound.created_at.isoformat() if outbound.created_at else None
    outbound_sender_pid = str(outbound.sender_platform_id) if outbound.sender_platform_id else None

    logger.info(
        "posts: reply created post_id=%s message_id=%s org_id=%s",
        post_id,
        message_id,
        org_id,
    )

    # Push the outbound message to ws-server so the frontend updates in real-time.
    try:
        from shared.eventbus.schemas import PycoreEvent, TOPIC_INBOX_NEW_MESSAGE  # noqa: PLC0415
        await event_bus.publish(
            TOPIC_INBOX_NEW_MESSAGE,
            PycoreEvent(
                event_type=TOPIC_INBOX_NEW_MESSAGE,
                org_id=str(org_id),
                payload={
                    "id": outbound_id,
                    "platform": platform,
                    "platform_message_id": outbound_pmid,
                    "sender_name": "You",
                    "sender_platform_id": outbound_sender_pid,
                    "body": content,
                    "status": "read",
                    "created_at": outbound_created_at,
                    "metadata": {"thread_id": thread_id, "direction": "outbound"},
                },
            ),
            partition_key="ws-fanout",
        )
    except Exception as exc:
        logger.warning(
            "posts: ws event publish failed post_id=%s error=%s",
            post_id,
            type(exc).__name__,
        )

    await _emit_status_event(
        event_bus,
        post_id=post_id,
        org_id=org_id,
        platform=platform,
        new_status=PostStatus.SCHEDULED.value,
        scheduled_for_iso=scheduled_iso,
    )

    return post


async def list_posts(
    *,
    session: AsyncSession,
    org_id: uuid.UUID,
    status: str | None,
    account_id: uuid.UUID | None,
    from_date: Any,
    to_date: Any,
    limit: int,
    before: str | None,
) -> tuple[list[Post], str | None]:
    """Return (posts, next_cursor) using cursor pagination on created_at DESC."""
    from datetime import datetime as _dt  # noqa: PLC0415

    stmt = select(Post).where(Post.org_id == org_id)

    if status is not None:
        stmt = stmt.where(Post.status == status)
    if account_id is not None:
        stmt = stmt.where(Post.connected_account_id == account_id)
    if from_date is not None:
        stmt = stmt.where(Post.created_at >= from_date)
    if to_date is not None:
        stmt = stmt.where(Post.created_at <= to_date)
    if before is not None:
        stmt = stmt.where(Post.created_at < _dt.fromisoformat(before))

    stmt = stmt.order_by(Post.created_at.desc()).limit(limit + 1)
    result = await session.execute(stmt)
    posts = list(result.scalars().all())

    next_cursor: str | None = None
    if len(posts) > limit:
        extra = posts.pop()
        next_cursor = extra.created_at.isoformat()

    return posts, next_cursor
