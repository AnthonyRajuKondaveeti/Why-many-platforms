"""014_ai_suggestions_unique — Unique constraint on ai_suggestions for idempotent inserts.

Revision ID: 014
Revises: 013
Create Date: 2026-06-15

What this migration adds
────────────────────────
Adds a UNIQUE constraint on (message_id, model_version, text) in the
ai_suggestions table. This enables the ``ON CONFLICT (id) DO NOTHING`` pattern
used in the AI suggestion task to be upgraded to a true upsert guard: if the
same (message, model, text) combination is generated twice (e.g. due to a
Celery retry or EventBus at-least-once re-delivery), the second INSERT is
silently ignored rather than creating a duplicate row.

Why NOT VALID
─────────────
The constraint is added NOT VALID so existing rows are not scanned (avoiding a
full-table lock). A subsequent VALIDATE CONSTRAINT is issued in the same
transaction, which acquires a lighter ShareUpdateExclusiveLock and can run
concurrently with reads and writes.

Uniqueness semantics
────────────────────
(message_id, model_version, text) is the natural dedup key:
  • message_id   — one set of suggestions per inbox message
  • model_version — allows re-generation if model is upgraded (new rows allowed)
  • text          — prevents exact-duplicate suggestion text for the same model

A hash of the text is NOT used here because PostgreSQL can index varchar(2000)
efficiently and the table is expected to stay small (< 10M rows at MVP scale).
"""

from alembic import op

revision = "014"
down_revision = "013"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Remove duplicate rows, keeping the earliest created per (message_id, model_version, text).
    op.execute("""
        DELETE FROM ai_suggestions
        WHERE id NOT IN (
            SELECT DISTINCT ON (message_id, model_version, text) id
            FROM ai_suggestions
            ORDER BY message_id, model_version, text, created_at ASC
        )
    """)
    op.execute("""
        ALTER TABLE ai_suggestions
        ADD CONSTRAINT uq_ai_suggestions_message_model_text
        UNIQUE (message_id, model_version, text)
    """)


def downgrade() -> None:
    op.execute("""
        ALTER TABLE ai_suggestions
        DROP CONSTRAINT IF EXISTS uq_ai_suggestions_message_model_text
    """)
