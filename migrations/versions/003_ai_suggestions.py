"""003_ai_suggestions — SUPERSEDED by 001_base_schema.

Revision ID: 003
Revises: 002
Create Date: 2026-05-25

This migration was originally a separate step that created the posts and
ai_suggestions tables. All of that DDL has been consolidated into
migration 001 (the complete Phase 2 base schema).

This file is kept as a no-op stub to preserve the migration chain.
"""

from alembic import op  # noqa: F401 — required by Alembic runner

revision = "003"
down_revision = "002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """No-op — all DDL is in migration 001."""


def downgrade() -> None:
    """No-op — downgrade of 001 handles full teardown."""
