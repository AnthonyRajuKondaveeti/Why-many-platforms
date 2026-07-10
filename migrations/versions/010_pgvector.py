"""010_pgvector — pgvector extension + message_embeddings table.

Revision ID: 010
Revises: 009
Create Date: 2026-06-10

Schema
──────
message_embeddings
  id          UUID PK  gen_random_uuid()
  org_id      UUID NOT NULL (RLS)
  message_id  UUID FK → inbox_messages.id ON DELETE CASCADE
  embedding   vector(1536) — OpenAI text-embedding-3-small
  created_at  TIMESTAMPTZ DEFAULT NOW()

Index
─────
idx_embeddings_org — IVFFlat cosine index, lists=100.
The IVFFlat index is built OUTSIDE a transaction (same COMMIT/BEGIN pattern
as migration 001's CONCURRENTLY indexes). With lists=100 the index performs
best with 100*39=3900+ vectors; on an empty table it is built with zero
centroids and is populated incrementally by the embedding worker.
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "010"
down_revision = "009"
branch_labels = None
depends_on = None


def upgrade() -> None:
    conn = op.get_bind()

    # ── 1. Enable pgvector extension ──────────────────────────────────────────
    op.execute(sa.text("CREATE EXTENSION IF NOT EXISTS vector"))

    # ── 2. Create message_embeddings table ───────────────────────────────────
    op.execute(sa.text("""
        CREATE TABLE message_embeddings (
            id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            org_id      UUID NOT NULL,
            message_id  UUID NOT NULL REFERENCES inbox_messages(id) ON DELETE CASCADE,
            embedding   vector(1536),
            created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (message_id)
        )
    """))

    # ── 3. RLS ────────────────────────────────────────────────────────────────
    op.execute(sa.text(
        "ALTER TABLE message_embeddings ENABLE ROW LEVEL SECURITY"
    ))
    op.execute(sa.text(
        "ALTER TABLE message_embeddings FORCE ROW LEVEL SECURITY"
    ))

    _pred = "org_id = current_setting('app.current_org_id', true)::uuid"
    op.execute(sa.text(
        f"CREATE POLICY emb_select ON message_embeddings FOR SELECT USING ({_pred})"
    ))
    op.execute(sa.text(
        f"CREATE POLICY emb_insert ON message_embeddings FOR INSERT WITH CHECK ({_pred})"
    ))
    op.execute(sa.text(
        f"CREATE POLICY emb_delete ON message_embeddings FOR DELETE USING ({_pred})"
    ))

    # ── 4. Simple org index (transactional) ──────────────────────────────────
    op.execute(sa.text(
        "CREATE INDEX idx_embeddings_org_message "
        "ON message_embeddings (org_id, message_id)"
    ))

    # ── 5. IVFFlat cosine index — must run outside a transaction ─────────────
    conn.execute(sa.text("COMMIT"))
    conn.execute(sa.text("""
        CREATE INDEX IF NOT EXISTS idx_embeddings_org
        ON message_embeddings
        USING ivfflat (embedding vector_cosine_ops)
        WITH (lists = 100)
    """))
    conn.execute(sa.text("BEGIN"))


def downgrade() -> None:
    for policy in ("emb_select", "emb_insert", "emb_delete"):
        op.execute(sa.text(
            f"DROP POLICY IF EXISTS {policy} ON message_embeddings"
        ))
    op.drop_table("message_embeddings")
    op.execute(sa.text("DROP EXTENSION IF EXISTS vector"))
