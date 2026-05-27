"""006_webhook_buffer — Add webhook_buffer table for Redis-unavailable fallback.

When Redis is down, the webhook service writes raw payloads here instead of
dropping them. The recovery worker processes them when Redis is restored.

Revision ID: 006
Revises: 005
Create Date: 2026-05-27

Schema
──────
webhook_buffer
  id            UUID PK   gen_random_uuid()
  org_id        UUID NOT NULL
  platform      TEXT NOT NULL
  raw_payload   JSONB NOT NULL
  received_at   TIMESTAMPTZ DEFAULT NOW()
  processed     BOOLEAN DEFAULT FALSE
  processed_at  TIMESTAMPTZ nullable
  error         TEXT nullable
  retry_count   INTEGER DEFAULT 0

RLS
───
org_isolation policy on org_id = app.current_org_id

Indexes
───────
ix_webhook_buffer_unprocessed — partial index on unprocessed rows ordered by
received_at ASC so the recovery worker's ORDER BY / LIMIT query uses the index.

Role grants
───────────
pycore_webhook  — INSERT only (append-only webhook service)
pycore_recovery — SELECT + UPDATE (recovery worker marks rows processed)
Roles are expected to be created as part of infrastructure provisioning.
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

# ── Migration metadata ────────────────────────────────────────────────────────

revision = "006"
down_revision = "005"
branch_labels = None
depends_on = None


# ── Upgrade ───────────────────────────────────────────────────────────────────

def upgrade() -> None:
    # All DDL here runs inside the Alembic-managed transaction.
    # The table is new and empty so there is no need for CONCURRENTLY index ops.

    # ── 1. Create webhook_buffer table ───────────────────────────────────────
    op.execute(sa.text("""
        CREATE TABLE webhook_buffer (
            id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            org_id          UUID NOT NULL,
            platform        TEXT NOT NULL,
            raw_payload     JSONB NOT NULL,
            received_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            processed       BOOLEAN NOT NULL DEFAULT FALSE,
            processed_at    TIMESTAMPTZ,
            error           TEXT,
            retry_count     INTEGER NOT NULL DEFAULT 0
        )
    """))

    # ── 2. Enable Row-Level Security ─────────────────────────────────────────
    op.execute(sa.text(
        "ALTER TABLE webhook_buffer ENABLE ROW LEVEL SECURITY"
    ))
    op.execute(sa.text(
        "ALTER TABLE webhook_buffer FORCE ROW LEVEL SECURITY"
    ))

    # ── 3. RLS policy — tenant isolation ─────────────────────────────────────
    op.execute(sa.text("""
        CREATE POLICY org_isolation ON webhook_buffer
            USING (org_id = current_setting('app.current_org_id', true)::uuid)
    """))

    # ── 4. Partial index on unprocessed rows ─────────────────────────────────
    # Covers the recovery worker's WHERE processed = FALSE ORDER BY received_at ASC
    # LIMIT 100 query pattern. Regular (non-concurrent) CREATE INDEX is correct
    # here because the table is brand new and empty.
    op.execute(sa.text("""
        CREATE INDEX ix_webhook_buffer_unprocessed
            ON webhook_buffer (received_at ASC)
            WHERE processed = FALSE
    """))

    # ── 5. Role grants ────────────────────────────────────────────────────────
    # Roles are created by infrastructure provisioning (Terraform / k8s secrets).
    # The DO blocks skip the GRANT gracefully when the role does not exist yet,
    # so migrations run cleanly in dev environments without the infra roles.
    op.execute(sa.text("""
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pycore_webhook') THEN
                GRANT INSERT ON webhook_buffer TO pycore_webhook;
            END IF;
        END
        $$
    """))

    op.execute(sa.text("""
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pycore_recovery') THEN
                GRANT SELECT, UPDATE ON webhook_buffer TO pycore_recovery;
            END IF;
        END
        $$
    """))


# ── Downgrade ─────────────────────────────────────────────────────────────────

def downgrade() -> None:
    op.execute(sa.text("DROP TABLE IF EXISTS webhook_buffer"))
