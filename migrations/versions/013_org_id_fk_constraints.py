"""013_org_id_fk_constraints — Add FK constraints from org_id → tenants(id).

Revision ID: 013
Revises: 012
Create Date: 2026-06-15

What this migration adds
────────────────────────
Adds FOREIGN KEY constraints from org_id on the four main tenant-scoped tables
back to tenants(id). Without these constraints the database cannot enforce
referential integrity — a deleted tenant leaves orphaned rows that pass RLS
invisibly but waste space and can confuse analytics queries.

Why NOT VALID
─────────────
ADD CONSTRAINT ... NOT VALID adds the constraint definition without scanning
existing rows. This avoids:
  • A full table scan on potentially large tables (inbox_messages, leads, etc.)
  • A ShareRowExclusiveLock that blocks concurrent INSERTs for the duration

The VALIDATE CONSTRAINT step (ShareUpdateExclusiveLock — allows reads/writes)
MUST be run in a separate maintenance window after confirming existing rows are
consistent:

    ALTER TABLE inbox_messages   VALIDATE CONSTRAINT fk_inbox_messages_org;
    ALTER TABLE leads            VALIDATE CONSTRAINT fk_leads_org;
    ALTER TABLE connected_accounts VALIDATE CONSTRAINT fk_connected_accounts_org;
    ALTER TABLE posts            VALIDATE CONSTRAINT fk_posts_org;

The NOT VALID constraints are still enforced for new INSERTs and UPDATEs from
the moment this migration runs, which is the primary safety requirement.
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op


revision = "013"
down_revision = "012"
branch_labels = None
depends_on = None

# Tables that carry org_id → tenants(id) without an existing FK constraint.
_FK_PAIRS = [
    ("inbox_messages",    "fk_inbox_messages_org"),
    ("leads",             "fk_leads_org"),
    ("connected_accounts","fk_connected_accounts_org"),
    ("posts",             "fk_posts_org"),
]


def upgrade() -> None:
    conn = op.get_bind()

    for table, constraint_name in _FK_PAIRS:
        # Idempotent: skip if the constraint already exists.
        conn.execute(sa.text(f"""
            DO $$
            BEGIN
                IF NOT EXISTS (
                    SELECT 1 FROM information_schema.table_constraints
                    WHERE table_name = '{table}'
                      AND constraint_name = '{constraint_name}'
                ) THEN
                    ALTER TABLE {table}
                        ADD CONSTRAINT {constraint_name}
                        FOREIGN KEY (org_id)
                        REFERENCES tenants(id)
                        ON DELETE CASCADE
                        NOT VALID;
                END IF;
            END;
            $$
        """))


def downgrade() -> None:
    conn = op.get_bind()

    for table, constraint_name in reversed(_FK_PAIRS):
        conn.execute(sa.text(
            f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS {constraint_name}"
        ))
