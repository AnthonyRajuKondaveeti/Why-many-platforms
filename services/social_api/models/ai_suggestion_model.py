"""AiSuggestion — LLM-generated reply suggestion for an inbox message.

The accepted column is the flywheel data point:
  - NULL  = not yet actioned by the agent
  - True  = agent approved (and sent)
  - False = agent rejected (discarded or edited before sending)

Accepted=True suggestions are fed back into the tenant's RAG knowledge base
to improve future suggestions. accepted=False are used for prompt refinement.
The acceptance rate per tenant is monitored — a drop below 30% for 3
consecutive days triggers a prompt quality alert (see Phase 3B).
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from services.social_api.models.inbox_model import InboxMessage

import sqlalchemy as sa
from sqlalchemy import ForeignKey, Text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from shared.db.base import Base, CreatedAtMixin, UUIDPrimaryKeyMixin


class AiSuggestion(Base, UUIDPrimaryKeyMixin, CreatedAtMixin):
    __tablename__ = "ai_suggestions"

    org_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        nullable=False,
        index=True,
    )
    message_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("inbox_messages.id", ondelete="CASCADE"),
        nullable=False,
    )
    text: Mapped[str] = mapped_column(Text, nullable=False)
    model_version: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        comment="e.g. 'claude-sonnet-4-20250514'. Stored for prompt rollback auditing.",
    )

    # ── Flywheel ─────────────────────────────────────────────────────────────
    # NULL until the agent actions the suggestion. Never set by the AI worker.
    accepted: Mapped[bool | None] = mapped_column(
        sa.Boolean,
        nullable=True,
        server_default=None,
        comment="NULL=pending, True=approved+sent, False=rejected. Drives RAG flywheel.",
    )

    # ── Relationships ────────────────────────────────────────────────────────
    message: Mapped[InboxMessage] = relationship(  # type: ignore[name-defined]
        back_populates="ai_suggestions",
    )
