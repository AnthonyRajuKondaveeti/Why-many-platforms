"""Conversation — one row per (org, platform, contact) thread.

Groups InboxMessage rows so the API can return pre-built conversation lists
without client-side grouping.  The denormalised last_message_* columns make
the conversation list query a single table scan with no joins.
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING

import sqlalchemy as sa
from sqlalchemy import Text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from shared.db.base import Base, TimestampMixin, UUIDPrimaryKeyMixin
from shared.db.enums import PlatformType

if TYPE_CHECKING:
    from services.social_api.models.inbox_model import InboxMessage


class Conversation(Base, UUIDPrimaryKeyMixin, TimestampMixin):
    __tablename__ = "conversations"

    org_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        nullable=False,
        index=True,
    )
    platform: Mapped[str] = mapped_column(
        sa.Enum(PlatformType, name="platform_type", create_type=False,
                values_callable=lambda x: [e.value for e in x]),
        nullable=False,
    )
    contact_platform_id: Mapped[str] = mapped_column(Text, nullable=False)
    contact_name: Mapped[str | None] = mapped_column(Text, nullable=True)

    # Denormalised last-message snapshot — updated on every new message so the
    # conversation list endpoint never needs to join inbox_messages.
    last_message_at: Mapped[sa.DateTime] = mapped_column(
        sa.DateTime(timezone=True),
        nullable=False,
        server_default=sa.text("now()"),
    )
    last_message_body: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_message_direction: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        server_default=sa.text("'inbound'"),
    )
    unread_count: Mapped[int] = mapped_column(
        sa.Integer,
        nullable=False,
        server_default=sa.text("0"),
    )

    messages: Mapped[list[InboxMessage]] = relationship(
        "InboxMessage",
        back_populates="conversation",
        order_by="InboxMessage.created_at",
        lazy="noload",
    )

    __table_args__ = (
        sa.UniqueConstraint(
            "org_id", "platform", "contact_platform_id",
            name="uq_conversations_org_platform_contact",
        ),
    )
