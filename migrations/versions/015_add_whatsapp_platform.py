"""015_add_whatsapp_platform — Add 'whatsapp' to the platform_type enum.

Revision ID: 015
Revises: 014
Create Date: 2026-06-17

ALTER TYPE ... ADD VALUE cannot be rolled back within a transaction in
PostgreSQL, but it is idempotent with IF NOT EXISTS (PG 9.3+).  Running
this migration twice is safe.
"""

from alembic import op

revision = "015"
down_revision = "014"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TYPE platform_type ADD VALUE IF NOT EXISTS 'whatsapp'")


def downgrade() -> None:
    # PostgreSQL does not support removing enum values; downgrade is intentionally
    # a no-op.  Remove rows that reference 'whatsapp' manually before reverting
    # if a clean rollback is required.
    pass
