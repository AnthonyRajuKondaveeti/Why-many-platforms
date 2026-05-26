"""002_inbox_indexes — SUPERSEDED by 001_base_schema.

Revision ID: 002
Revises: 001
Create Date: 2026-05-25

This migration was originally a separate step that created the
inbox_messages table and its dedup/cursor indexes. All of that DDL has
been consolidated into migration 001 (the complete Phase 2 base schema).

This file is kept as a no-op stub to preserve the migration chain.
Any existing deployment that ran the old 002 would already have a newer
full schema created by the consolidated 001 above. For fresh deployments
this file does nothing.
"""

from alembic import op  # noqa: F401 — required by Alembic runner

revision = "002"
down_revision = "001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """No-op — all DDL is in migration 001."""


def downgrade() -> None:
    """No-op — downgrade of 001 handles full teardown."""
