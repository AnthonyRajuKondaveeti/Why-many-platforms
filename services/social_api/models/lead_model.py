"""Lead — CRM lead extracted from an inbox message.

Append-only by design (CreatedAtMixin only — no updated_at). Once a lead is
extracted from a message it is never modified; corrections create a new lead
record. This preserves the full audit trail for sales pipeline analysis.

intent_score is a SmallInteger (0-100) assigned by the AI worker based on
message sentiment, keywords, and historical conversion data. The CRM module
uses this score for prioritisation:
  0-29:  low intent (auto-archived)
  30-69: medium intent (routed to nurture queue)
  70+:   high intent (routed to sales rep immediately)

crm_id is populated after the lead is pushed to the external CRM (HubSpot,
Salesforce, etc.) via the crm-sync worker. NULL means not yet synced.

The source_message relationship links back to the inbox message that
generated this lead — used for context when the sales rep follows up.
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from services.social_api.models.inbox_model import InboxMessage

import sqlalchemy as sa
from sqlalchemy import ForeignKey, SmallInteger, Text
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from shared.db.base import Base, CreatedAtMixin, UUIDPrimaryKeyMixin
from shared.db.enums import IntentLabel, PlatformType


class Lead(Base, UUIDPrimaryKeyMixin, CreatedAtMixin):
    __tablename__ = "leads"

    org_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        nullable=False,
        index=True,
        comment="Tenant that owns this lead.",
    )
    source_message_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("inbox_messages.id", ondelete="SET NULL"),
        nullable=True,
        comment="The inbox message that generated this lead. NULL for manually created leads.",
    )
    platform: Mapped[str | None] = mapped_column(
        sa.Enum(PlatformType, name="platform_type", create_type=False, values_callable=lambda x: [e.value for e in x]),
        nullable=True,
        comment="Platform the lead originated from. NULL for manually created leads.",
    )

    # ── Contact information ──────────────────────────────────────────────────
    # These are denormalised from the source message for CRM sync convenience.
    sender_platform_id: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment="Platform ID of the lead. Used to deduplicate across messages.",
    )
    name: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment="Lead's name as captured from the platform profile.",
    )
    email: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment="Email if provided by the user during the conversation.",
    )

    # ── AI scoring ───────────────────────────────────────────────────────────
    intent_score: Mapped[int] = mapped_column(
        SmallInteger,
        nullable=False,
        server_default=sa.text("0"),
        comment="AI-assigned intent score 0-100. 70+ = high intent → routed to sales rep.",
    )
    intent_label: Mapped[str] = mapped_column(
        sa.Enum(IntentLabel, name="intent_label", create_type=False, values_callable=lambda x: [e.value for e in x]),
        nullable=False,
        server_default=sa.text("'other'"),
        comment="Classifier label: lead | support | spam | other.",
    )

    # ── CRM sync ─────────────────────────────────────────────────────────────
    crm_id: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment="External CRM record ID (HubSpot/Salesforce). NULL = not yet synced.",
    )
    crm_synced_at: Mapped[sa.DateTime | None] = mapped_column(
        sa.DateTime(timezone=True),
        nullable=True,
        comment="Timestamp of the last successful CRM sync.",
    )

    # ── Extra data ────────────────────────────────────────────────────────────
    extra: Mapped[dict[str, Any] | None] = mapped_column(
        JSONB,
        nullable=True,
        server_default=sa.text("'{}'::jsonb"),
        comment="Catch-all for platform-specific metadata (follower count, location, etc.).",
    )

    # ── Relationships ────────────────────────────────────────────────────────
    source_message: Mapped[InboxMessage | None] = relationship(
        back_populates="lead",
    )
