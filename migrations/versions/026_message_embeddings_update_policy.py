"""026_message_embeddings_update_policy — Add the missing UPDATE RLS policy.

Problem
───────
Migration 010 enabled FORCE ROW LEVEL SECURITY on message_embeddings and
defined SELECT/INSERT/DELETE policies, but never an UPDATE policy. The RAG
history-fetch upsert in shared/rag/pipeline.py::_fetch_history_pairs relies on
`INSERT ... ON CONFLICT (message_id) DO UPDATE SET embedding = EXCLUDED.embedding`
— whenever a message's embedding is (re)computed a second time (Celery retry,
re-triggered suggestion generation, at-least-once event redelivery), Postgres
takes the UPDATE branch, finds no permissive UPDATE policy under FORCE RLS,
and raises "new row violates row-level security policy (USING expression)".
_fetch_history_pairs catches this (logged as "rag: history query failed
... error=ProgrammingError") and falls back to empty history — the AI
suggestion still gets generated, just without prior-conversation context.

Confirmed in production: the very first embed of a message succeeds (plain
INSERT, no conflict); every subsequent embed attempt for the same message_id
hits this and silently degrades.

Fix
───
Add the missing UPDATE policy, mirroring the same org_id predicate as the
other three (see migration 010).

Revision ID: 026
Revises: 025
Create Date: 2026-07-04
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "026"
down_revision = "025"
branch_labels = None
depends_on = None

_PRED = "org_id = current_setting('app.current_org_id', true)::uuid"


def upgrade() -> None:
    op.execute(sa.text(
        f"CREATE POLICY emb_update ON message_embeddings "
        f"FOR UPDATE USING ({_PRED}) WITH CHECK ({_PRED})"
    ))


def downgrade() -> None:
    op.execute(sa.text("DROP POLICY IF EXISTS emb_update ON message_embeddings"))
