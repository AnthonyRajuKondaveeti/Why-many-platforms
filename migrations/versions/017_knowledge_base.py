"""017_knowledge_base — kb_documents and kb_document_chunks tables.

Revision ID: 017
Revises: 016
Create Date: 2026-06-24

Two tables:

  kb_documents      — one row per uploaded file (status tracks indexing lifecycle)
  kb_document_chunks — one row per text chunk, carries the pgvector embedding

Both tables are RLS-isolated by org_id using the same SET LOCAL pattern as
the rest of the platform.

The IVFFlat index on kb_document_chunks.embedding must be created outside a
transaction (Postgres restriction on CONCURRENTLY / IVFFlat).  We COMMIT and
BEGIN around it to satisfy Alembic's transactional migration context.
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "017"
down_revision = "016"
branch_labels = None
depends_on = None


def upgrade() -> None:
    conn = op.get_bind()

    # ── kb_documents ─────────────────────────────────────────────────────────────

    op.execute(sa.text("""
        CREATE TABLE kb_documents (
            id           UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
            org_id       UUID        NOT NULL,
            name         TEXT        NOT NULL,
            file_type    TEXT        NOT NULL,
            size         BIGINT      NOT NULL DEFAULT 0,
            status       TEXT        NOT NULL DEFAULT 'processing',
            chunk_count  INTEGER     NOT NULL DEFAULT 0,
            error_msg    TEXT,
            indexed_at   TIMESTAMPTZ,
            created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
    """))

    op.execute(sa.text(
        "ALTER TABLE kb_documents ENABLE ROW LEVEL SECURITY"
    ))
    op.execute(sa.text(
        "ALTER TABLE kb_documents FORCE ROW LEVEL SECURITY"
    ))

    _pred = "org_id = current_setting('app.current_org_id', true)::uuid"
    op.execute(sa.text(
        f"CREATE POLICY kb_doc_select ON kb_documents FOR SELECT USING ({_pred})"
    ))
    op.execute(sa.text(
        f"CREATE POLICY kb_doc_insert ON kb_documents FOR INSERT WITH CHECK ({_pred})"
    ))
    op.execute(sa.text(
        f"CREATE POLICY kb_doc_update ON kb_documents FOR UPDATE USING ({_pred})"
    ))
    op.execute(sa.text(
        f"CREATE POLICY kb_doc_delete ON kb_documents FOR DELETE USING ({_pred})"
    ))

    op.execute(sa.text(
        "CREATE INDEX idx_kb_documents_org ON kb_documents (org_id)"
    ))

    # ── kb_document_chunks ────────────────────────────────────────────────────────

    op.execute(sa.text("""
        CREATE TABLE kb_document_chunks (
            id           UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
            org_id       UUID        NOT NULL,
            document_id  UUID        NOT NULL REFERENCES kb_documents(id) ON DELETE CASCADE,
            chunk_index  INTEGER     NOT NULL,
            content      TEXT        NOT NULL,
            embedding    vector(1536),
            created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (document_id, chunk_index)
        )
    """))

    op.execute(sa.text(
        "ALTER TABLE kb_document_chunks ENABLE ROW LEVEL SECURITY"
    ))
    op.execute(sa.text(
        "ALTER TABLE kb_document_chunks FORCE ROW LEVEL SECURITY"
    ))

    _cpred = "org_id = current_setting('app.current_org_id', true)::uuid"
    op.execute(sa.text(
        f"CREATE POLICY kb_chunk_select ON kb_document_chunks FOR SELECT USING ({_cpred})"
    ))
    op.execute(sa.text(
        f"CREATE POLICY kb_chunk_insert ON kb_document_chunks FOR INSERT WITH CHECK ({_cpred})"
    ))
    op.execute(sa.text(
        f"CREATE POLICY kb_chunk_delete ON kb_document_chunks FOR DELETE USING ({_cpred})"
    ))

    op.execute(sa.text(
        "CREATE INDEX idx_kb_chunks_doc ON kb_document_chunks (document_id)"
    ))
    op.execute(sa.text(
        "CREATE INDEX idx_kb_chunks_org ON kb_document_chunks (org_id)"
    ))

    # IVFFlat cosine index — must run outside a transaction
    conn.execute(sa.text("COMMIT"))
    conn.execute(sa.text("""
        CREATE INDEX IF NOT EXISTS idx_kb_chunks_embedding
        ON kb_document_chunks
        USING ivfflat (embedding vector_cosine_ops)
        WITH (lists = 50)
    """))
    conn.execute(sa.text("BEGIN"))


def downgrade() -> None:
    for policy in ("kb_chunk_select", "kb_chunk_insert", "kb_chunk_delete"):
        op.execute(sa.text(
            f"DROP POLICY IF EXISTS {policy} ON kb_document_chunks"
        ))
    op.drop_table("kb_document_chunks")

    for policy in ("kb_doc_select", "kb_doc_insert", "kb_doc_update", "kb_doc_delete"):
        op.execute(sa.text(
            f"DROP POLICY IF EXISTS {policy} ON kb_documents"
        ))
    op.drop_table("kb_documents")
