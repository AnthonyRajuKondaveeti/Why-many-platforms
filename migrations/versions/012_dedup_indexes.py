"""012_dedup_indexes — Unique constraints and missing indexes for dedup and perf.

Revision ID: 012
Revises: 011
Create Date: 2026-06-15

What this migration adds
────────────────────────
1. UNIQUE INDEX on leads(source_message_id) WHERE source_message_id IS NOT NULL
   Prevents a duplicate Lead row being created from the same inbox message when
   score_and_suggest_task is retried after a partial failure (insert succeeded
   but Celery XACK never fired). The WHERE clause excludes NULL so leads that
   were not created from an inbox message (manual import, API) are unaffected.

2. UNIQUE INDEX on ai_suggestions(message_id, model_version)
   Prevents duplicate suggestion rows when the AI task is retried after inserting
   suggestions but before the XACK fires. One set of suggestions per message per
   model version.

3. INDEX on connected_accounts(expires_at) WHERE is_active = TRUE
   The token-refresh worker queries:
       WHERE expires_at < NOW() + INTERVAL '5 minutes' AND is_active = TRUE
   Without an index this is a sequential scan on every 30-second beat tick.
   Partial index keeps size small by excluding inactive accounts.

All indexes are created CONCURRENTLY so they do not block reads or writes on
production tables. Requires the COMMIT / BEGIN wrapper (established in
migrations 001 and 011).
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op


revision = "012"
down_revision = "011"
branch_labels = None
depends_on = None


def upgrade() -> None:
    conn = op.get_bind()

    # CONCURRENTLY requires auto-commit mode — commit the Alembic transaction,
    # create all indexes, then re-open a transaction for the version record.
    conn.execute(sa.text("COMMIT"))

    # 1. Unique index on leads.source_message_id (partial — excludes NULLs)
    conn.execute(sa.text(
        "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS uq_leads_source_message_id "
        "ON leads (source_message_id) WHERE source_message_id IS NOT NULL"
    ))

    # 2. Unique index on ai_suggestions(message_id, model_version)
    conn.execute(sa.text(
        "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS uq_ai_suggestions_msg_model "
        "ON ai_suggestions (message_id, model_version)"
    ))

    # 3. Partial index on connected_accounts.expires_at for active accounts
    conn.execute(sa.text(
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_connected_accounts_expires_at "
        "ON connected_accounts (expires_at) "
        "WHERE is_active = TRUE AND expires_at IS NOT NULL"
    ))

    # Re-open transaction for Alembic version table write.
    conn.execute(sa.text("BEGIN"))


def downgrade() -> None:
    conn = op.get_bind()

    conn.execute(sa.text("COMMIT"))

    conn.execute(sa.text(
        "DROP INDEX CONCURRENTLY IF EXISTS idx_connected_accounts_expires_at"
    ))
    conn.execute(sa.text(
        "DROP INDEX CONCURRENTLY IF EXISTS uq_ai_suggestions_msg_model"
    ))
    conn.execute(sa.text(
        "DROP INDEX CONCURRENTLY IF EXISTS uq_leads_source_message_id"
    ))

    conn.execute(sa.text("BEGIN"))
