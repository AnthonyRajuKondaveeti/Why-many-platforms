"""PostAnalytics — per-post engagement snapshot pulled by the analytics worker.

One row per (post_id, calendar_date). The upsert in workers.tasks.analytics
uses ON CONFLICT (post_id, (fetched_at::date)) DO UPDATE, so running the
worker twice in the same day refreshes the row rather than creating a duplicate.

platform is denormalised from ConnectedAccount for query convenience — the
analytics dashboard can filter by platform without joining posts.
"""

from __future__ import annotations

import uuid
from datetime import datetime

import sqlalchemy as sa
from sqlalchemy import ForeignKey, Integer, Text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from shared.db.base import Base, UUIDPrimaryKeyMixin


class PostAnalytics(Base, UUIDPrimaryKeyMixin):
    __tablename__ = "post_analytics"

    org_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        nullable=False,
        index=True,
        comment="Tenant that owns this analytics row.",
    )
    post_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("posts.id", ondelete="CASCADE"),
        nullable=False,
        comment="Post these metrics belong to.",
    )
    platform: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        comment="Platform slug: instagram | facebook | etc. Denormalised for filter convenience.",
    )

    # ── Engagement metrics (nullable — not all platforms return all fields) ─────
    impressions: Mapped[int | None] = mapped_column(Integer, nullable=True)
    reach: Mapped[int | None] = mapped_column(Integer, nullable=True)
    likes: Mapped[int | None] = mapped_column(Integer, nullable=True)
    comments: Mapped[int | None] = mapped_column(Integer, nullable=True)
    shares: Mapped[int | None] = mapped_column(Integer, nullable=True)
    saves: Mapped[int | None] = mapped_column(Integer, nullable=True)

    fetched_at: Mapped[datetime] = mapped_column(
        sa.DateTime(timezone=False),  # migration 011 converted to TIMESTAMP WITHOUT TIME ZONE
        nullable=False,
        server_default=sa.func.now(),
        comment="When these metrics were fetched from the platform API.",
    )
