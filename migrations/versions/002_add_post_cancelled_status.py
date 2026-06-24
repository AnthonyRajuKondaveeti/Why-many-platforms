"""002_add_post_cancelled_status — Extend posts table for Phase 3A-1.

Revision ID: 002
Revises: 001
Create Date: 2026-06-04

Changes
───────
1. Add 'cancelled' to the post_status PostgreSQL enum.
   ALTER TYPE ... ADD VALUE cannot run inside an explicit transaction in
   PostgreSQL < 12, so we commit first, execute it, then re-open the
   transaction so Alembic can record the revision (same pattern as migration
   001's CONCURRENTLY indexes).

2. Add platform_options JSONB column to posts.
   Stores platform-specific options supplied by the caller at creation time
   (e.g. Instagram first_comment text, location tags).  Nullable because
   existing rows have no value.

Downgrade notes
───────────────
PostgreSQL does not support removing enum values without recreating the type.
The 'cancelled' value is intentionally left in place on downgrade — removing
it would require a full type recreation with UPDATE statements for all affected
rows, which is out of scope.  Use a manual script if rollback is required.
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

# ── Revision metadata ────────────────────────────────────────────────────────
revision = "007"
down_revision = "006"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # ── Phase 1 — non-transactional: ALTER TYPE ADD VALUE ────────────────────
    # Commit the (empty) Alembic-opened transaction so the ALTER TYPE runs
    # outside a transaction block (required for PG < 12 compatibility).
    op.execute("COMMIT")
    op.execute("ALTER TYPE post_status ADD VALUE IF NOT EXISTS 'cancelled'")
    # Re-open a transaction so Alembic can write the alembic_version row.
    op.execute("BEGIN")

    # ── Phase 2 — transactional: add column ──────────────────────────────────
    op.add_column(
        "posts",
        sa.Column(
            "platform_options",
            JSONB,
            nullable=True,
            comment="Platform-specific options supplied at creation time (e.g. first_comment, tags).",
        ),
    )


def downgrade() -> None:
    op.drop_column("posts", "platform_options")
    # 'cancelled' is intentionally left in post_status enum on downgrade.
