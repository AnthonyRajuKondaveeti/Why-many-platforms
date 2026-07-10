"""ConnectedAccount — OAuth credentials for a social platform connection.

Security contract:
  - access_token_enc and refresh_token_enc are BYTEA (AES-256-GCM ciphertext).
    They must NEVER be stored as TEXT and must NEVER be nullable after the
    account is connected. Any INSERT that omits them will fail the NOT NULL
    constraint at the DB level.
  - The encryption/decryption key lives in the ENCRYPTION_KEY env var only —
    never in code, never in logs, never in the diff column of audit_log.
  - scopes is a TEXT[] array (nullable) — what the user granted at OAuth time.
    Stored as-is for permission drift detection in Phase 3B.

The expires_at column stores the access token expiry time. The background
token-refresh worker queries WHERE expires_at < NOW() + INTERVAL '5 minutes'
to proactively rotate tokens before API calls start failing.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from services.social_api.models.inbox_model import InboxMessage
    from services.social_api.models.post_model import Post

import sqlalchemy as sa
from sqlalchemy import Text
from sqlalchemy.dialects.postgresql import ARRAY, BYTEA, UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from shared.db.base import Base, TimestampMixin, UUIDPrimaryKeyMixin
from shared.db.enums import PlatformType


class ConnectedAccount(Base, UUIDPrimaryKeyMixin, TimestampMixin):
    __tablename__ = "connected_accounts"

    org_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        nullable=False,
        index=True,
        comment="Tenant that owns this account connection.",
    )
    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        nullable=False,
        comment="The internal user who performed the OAuth flow.",
    )
    platform: Mapped[str] = mapped_column(
        sa.Enum(PlatformType, name="platform_type", create_type=False, values_callable=lambda x: [e.value for e in x]),
        nullable=False,
        comment="Social platform: instagram | facebook | linkedin | x | youtube | telegram",
    )
    platform_user_id: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        comment="The platform's own user/page/channel identifier.",
    )
    platform_username: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment="Human-readable handle for display only — not used in queries.",
    )
    platform_business_id: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment=(
            "Instagram only: the Facebook-Page-linked Business Account ID, "
            "used to resolve inbound webhooks whose entry.id differs from "
            "platform_user_id (the Instagram Login ID used for API calls)."
        ),
    )

    # ── Encrypted OAuth credentials ──────────────────────────────────────────
    # BYTEA — AES-256-GCM ciphertext. NEVER store plaintext here.
    access_token_enc: Mapped[bytes] = mapped_column(
        BYTEA,
        nullable=False,
        comment="AES-256-GCM encrypted access token. NEVER TEXT, NEVER NULL.",
    )
    refresh_token_enc: Mapped[bytes] = mapped_column(
        BYTEA,
        nullable=False,
        comment="AES-256-GCM encrypted refresh token. NEVER TEXT, NEVER NULL.",
    )

    expires_at: Mapped[datetime | None] = mapped_column(
        sa.DateTime(timezone=True),
        nullable=True,
        comment="Access token expiry. NULL means non-expiring (rare).",
    )

    # ── Permissions snapshot ─────────────────────────────────────────────────
    scopes: Mapped[list[str] | None] = mapped_column(
        ARRAY(Text),
        nullable=True,
        comment="OAuth scopes granted at connection time. Used for permission drift detection.",
    )

    is_active: Mapped[bool] = mapped_column(
        sa.Boolean,
        nullable=False,
        server_default=sa.true(),
        comment="False = revoked, token refresh failed, or user disconnected.",
    )

    # ── Relationships ────────────────────────────────────────────────────────
    posts: Mapped[list[Post]] = relationship(
        back_populates="connected_account",
    )
    inbox_messages: Mapped[list[InboxMessage]] = relationship(
        back_populates="connected_account",
    )

    # ── Unique constraint ────────────────────────────────────────────────────
    __table_args__ = (
        sa.UniqueConstraint(
            "org_id",
            "platform",
            "platform_user_id",
            name="uq_connected_accounts_org_platform_user",
        ),
    )
