"""InboxMessage — inbound social messages: DMs, comments, mentions, reactions.

platform_message_id is the platform's own identifier. Together with
(org_id, platform, connected_account_id) it forms a unique key used for
idempotent ingestion — the webhook receiver does INSERT ... ON CONFLICT DO
NOTHING so duplicate webhook deliveries are silently absorbed.

The message body is stored as-is. PII stripping (sender name, platform ID)
happens in the AI worker BEFORE sending to the LLM — the raw message is
preserved here for compliance and human review.

Relationships:
  - connected_account: which social account received this message
  - ai_suggestions: LLM-generated reply suggestions (0-N per message)
  - lead: the Lead record extracted from this message (0-1 per message)
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from services.social_api.models.account_model import ConnectedAccount
    from services.social_api.models.ai_suggestion_model import AiSuggestion
    from services.social_api.models.lead_model import Lead

import sqlalchemy as sa
from sqlalchemy import ForeignKey, Text
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from shared.db.base import Base, TimestampMixin, UUIDPrimaryKeyMixin
from shared.db.enums import MessageStatus, MessageType, PlatformType


class InboxMessage(Base, UUIDPrimaryKeyMixin, TimestampMixin):
    __tablename__ = "inbox_messages"

    org_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        nullable=False,
        index=True,
        comment="Tenant that received this message.",
    )
    connected_account_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("connected_accounts.id", ondelete="SET NULL"),
        nullable=True,
        comment="The social account that received this message.",
    )
    platform: Mapped[str] = mapped_column(
        sa.Enum(PlatformType, name="platform_type", create_type=False),
        nullable=False,
        comment="Source platform. Denormalised for query convenience.",
    )
    message_type: Mapped[str] = mapped_column(
        sa.Enum(MessageType, name="message_type", create_type=False),
        nullable=False,
        comment="dm | comment | mention | reaction",
    )
    status: Mapped[str] = mapped_column(
        sa.Enum(MessageStatus, name="message_status", create_type=False),
        nullable=False,
        server_default=sa.text("'unread'"),
        comment="unread | read | replied | snoozed",
    )

    # ── Deduplication ────────────────────────────────────────────────────────
    platform_message_id: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        comment="Platform's own message ID. Used with (org_id, platform) for idempotent ingestion.",
    )

    # ── Content ──────────────────────────────────────────────────────────────
    sender_platform_id: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment="Platform ID of the sender. Stored for routing; stripped before LLM calls.",
    )
    sender_name: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment="Display name of the sender. PII — stripped before LLM calls.",
    )
    body: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        comment="Raw message body. PII is preserved here; stripping happens in AI worker.",
    )
    metadata_: Mapped[dict | None] = mapped_column(
        "metadata",
        JSONB,
        nullable=True,
        comment="Platform-specific metadata (e.g. thread_id, post_id for comments).",
    )

    # ── Assignment ───────────────────────────────────────────────────────────
    assigned_to: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        nullable=True,
        comment="Internal user assigned to handle this message. NULL = unassigned.",
    )
    snoozed_until: Mapped[sa.DateTime | None] = mapped_column(
        sa.DateTime(timezone=True),
        nullable=True,
        comment="When to resurface a snoozed message. NULL unless status=snoozed.",
    )

    # ── Relationships ────────────────────────────────────────────────────────
    connected_account: Mapped[ConnectedAccount] = relationship(  # type: ignore[name-defined]
        back_populates="inbox_messages",
    )
    ai_suggestions: Mapped[list[AiSuggestion]] = relationship(  # type: ignore[name-defined]
        back_populates="message",
    )
    lead: Mapped[Lead | None] = relationship(  # type: ignore[name-defined]
        back_populates="source_message",
        uselist=False,
    )

    # ── Unique constraint for idempotent ingestion ────────────────────────────
    __table_args__ = (
        sa.UniqueConstraint(
            "org_id",
            "platform",
            "platform_message_id",
            name="uq_inbox_messages_org_platform_msg",
        ),
    )
