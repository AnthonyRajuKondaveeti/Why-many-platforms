"""AuditLog — append-only record of every write operation.

Append-only is enforced at two levels:
  1. No updated_at column (CreatedAtMixin only — signals intent).
  2. RLS in the database: SELECT and INSERT policies exist; no UPDATE or
     DELETE policy. With RLS enabled, any UPDATE or DELETE from the app
     service account affects 0 rows (invisible to the policy), making it
     a silent no-op rather than an error. For FORCE RLS contexts, it is
     an outright block.

The diff column stores a JSONB snapshot of {before: {...}, after: {...}}
for change events, or {data: {...}} for creates. Enterprise security teams
audit this table first during compliance reviews — completeness matters more
than compactness.
"""

import uuid
from typing import Any

import sqlalchemy as sa
from sqlalchemy import Text
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from shared.db.base import Base, CreatedAtMixin, UUIDPrimaryKeyMixin


class AuditLog(Base, UUIDPrimaryKeyMixin, CreatedAtMixin):
    __tablename__ = "audit_log"

    org_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        nullable=False,
        index=True,
        comment="Tenant that owns this audit entry.",
    )
    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        nullable=False,
        comment="User who performed the action.",
    )
    action: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        comment="Verb: create | update | delete | publish | reply | connect | disconnect",
    )
    entity_type: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        comment="Table/domain name: post | inbox_message | lead | connected_account",
    )
    entity_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        nullable=False,
        comment="PK of the affected row.",
    )
    diff: Mapped[dict[str, Any]] = mapped_column(
        JSONB,
        nullable=False,
        server_default=sa.text("'{}'::jsonb"),
        comment="JSONB snapshot: {before, after} for updates; {data} for creates.",
    )
