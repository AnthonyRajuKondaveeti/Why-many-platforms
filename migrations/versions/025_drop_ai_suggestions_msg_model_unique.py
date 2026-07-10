"""025_drop_ai_suggestions_msg_model_unique — Remove the over-strict AI suggestions uniqueness.

Problem
───────
Migration 012 added a UNIQUE INDEX on ai_suggestions(message_id, model_version)
— "one set of suggestions per message per model version." But workers/tasks/ai.py
generates *multiple* distinct suggestion texts per message (a loop over
suggestion_texts, one INSERT per candidate reply), and migration 014 added a
second, looser UNIQUE constraint on (message_id, model_version, text) meant to
replace it — explicitly "to be upgraded to a true upsert guard" for that
multi-row design (see 014's docstring). Migration 014 never dropped 012's
index, though, so the stricter constraint still fires first: the first
suggestion per message inserts fine, every subsequent one for the same message
hits `uq_ai_suggestions_msg_model` and raises an uncaught IntegrityError
(confirmed in production — celery-ai crashes mid-loop, so no suggestions ever
reach the inbox for a message with more than one candidate reply).

Fix
───
Drop 012's over-strict index now that 014's (message_id, model_version, text)
constraint is the actual intended dedup guard. Application code's
`ON CONFLICT (id) DO NOTHING` also needs updating to target that constraint —
see the accompanying fix in workers/tasks/ai.py.

CONCURRENTLY requires autocommit (see 012's own COMMIT/BEGIN wrapper).

Revision ID: 025
Revises: 024
Create Date: 2026-07-04
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "025"
down_revision = "024"
branch_labels = None
depends_on = None


def upgrade() -> None:
    conn = op.get_bind()
    conn.execute(sa.text("COMMIT"))
    conn.execute(sa.text(
        "DROP INDEX CONCURRENTLY IF EXISTS uq_ai_suggestions_msg_model"
    ))
    conn.execute(sa.text("BEGIN"))


def downgrade() -> None:
    conn = op.get_bind()
    conn.execute(sa.text("COMMIT"))
    conn.execute(sa.text(
        "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS uq_ai_suggestions_msg_model "
        "ON ai_suggestions (message_id, model_version)"
    ))
    conn.execute(sa.text("BEGIN"))
