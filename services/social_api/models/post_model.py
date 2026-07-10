"""Post — scheduled or published social media content.

State machine:
  DRAFT → SCHEDULED → PUBLISHING → PUBLISHED
                               ↘ FAILED

The retry_count SmallInteger increments on each publishing attempt.
The Celery task worker checks retry_count < max_retries (configurable,
default 3) before attempting a re-publish. After max retries the status
moves to FAILED and a PostFailedEvent is emitted on the event bus.

published_at is NULL until the platform API confirms successful delivery.
It is distinct from scheduled_for: a post scheduled for 09:00 may not
actually be published until 09:02 after API round-trip. Both columns are
stored for analytics (latency = published_at - scheduled_for).

media_urls is a JSONB array of CDN URLs (already uploaded to object storage
before the post is created). The platform connector reads this array and
attaches media during publishing.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from services.social_api.models.account_model import ConnectedAccount

import sqlalchemy as sa
from sqlalchemy import ForeignKey, SmallInteger, Text
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from shared.db.base import Base, TimestampMixin, UUIDPrimaryKeyMixin
from shared.db.enums import PlatformType, PostStatus, PostType


class Post(Base, UUIDPrimaryKeyMixin, TimestampMixin):
    __tablename__ = "posts"

    org_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        nullable=False,
        index=True,
        comment="Tenant that owns this post.",
    )
    connected_account_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("connected_accounts.id", ondelete="SET NULL"),
        nullable=True,
        comment="Account used to publish. NULL if the account was later deleted.",
    )
    platform: Mapped[str] = mapped_column(
        sa.Enum(PlatformType, name="platform_type", create_type=False, values_callable=lambda x: [e.value for e in x]),
        nullable=False,
        comment="Target platform. Denormalised from connected_account for query convenience.",
    )
    status: Mapped[str] = mapped_column(
        sa.Enum(PostStatus, name="post_status", create_type=False, values_callable=lambda x: [e.value for e in x]),
        nullable=False,
        server_default=sa.text("'draft'"),
        comment="draft | scheduled | publishing | published | failed",
    )

    # ── Content ──────────────────────────────────────────────────────────────
    body: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        comment="Post body text. May include hashtags and @mentions.",
    )
    media_urls: Mapped[dict[str, Any] | None] = mapped_column(
        JSONB,
        nullable=True,
        comment='JSONB array of CDN URLs: ["https://cdn.../img1.jpg", ...]. NULL = text-only post.',
    )

    post_type: Mapped[str] = mapped_column(
        sa.Enum(PostType, name="post_type", create_type=False, values_callable=lambda x: [e.value for e in x]),
        nullable=False,
        server_default=sa.text("'post'"),
        comment="post | reply — determines publishing path in the worker.",
    )
    platform_options: Mapped[dict[str, Any] | None] = mapped_column(
        JSONB,
        nullable=True,
        comment="Platform-specific options supplied at creation (e.g. first_comment, tags).",
    )

    # ── Reply routing ─────────────────────────────────────────────────────────
    thread_id: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment="Platform thread/conversation ID. Required for reply posts so the worker knows what to reply to.",
    )
    in_reply_to_message_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("inbox_messages.id", ondelete="SET NULL"),
        nullable=True,
        comment="FK to the inbox_message that triggered this reply. NULL for original posts.",
    )

    # ── Scheduling ───────────────────────────────────────────────────────────
    scheduled_for: Mapped[datetime | None] = mapped_column(
        sa.DateTime(timezone=True),
        nullable=True,
        comment="Intended publish time set by the user. NULL for immediate/draft posts.",
    )
    published_at: Mapped[datetime | None] = mapped_column(
        sa.DateTime(timezone=True),
        nullable=True,
        comment="Actual timestamp confirmed by the platform API. NULL until published.",
    )

    # ── Publishing machinery ──────────────────────────────────────────────────
    platform_post_id: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment="ID returned by the platform after successful publish. Used for analytics.",
    )
    retry_count: Mapped[int] = mapped_column(
        SmallInteger,
        nullable=False,
        server_default=sa.text("0"),
        comment="Number of publishing attempts. Worker checks < max_retries before retrying.",
    )
    last_error: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment="Last platform API error message. Populated on FAILED status.",
    )

    # ── Relationships ────────────────────────────────────────────────────────
    connected_account: Mapped[ConnectedAccount] = relationship(
        back_populates="posts",
    )
