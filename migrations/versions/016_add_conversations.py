"""016_add_conversations — Add conversations table for pre-grouped inbox threads.

Each row represents one conversation between the org's social account and a
single external contact on a single platform.  InboxMessage rows (both inbound
and outbound) are linked via conversation_id so the API can return a thread
without re-grouping at read time.

The backfill in upgrade() creates conversation rows for every existing
(org_id, platform, sender_platform_id) group, excluding echo rows (those
whose sender_platform_id or sender_name matches a connected account).

Revision ID: 016
Revises: 015
Create Date: 2026-06-18
"""

from alembic import op

revision = "016"
down_revision = "015"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # ── 1. Conversations table ────────────────────────────────────────────────
    op.execute("""
        CREATE TABLE IF NOT EXISTS conversations (
            id                      UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
            org_id                  UUID        NOT NULL,
            platform                platform_type NOT NULL,
            contact_platform_id     TEXT        NOT NULL,
            contact_name            TEXT,
            last_message_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
            last_message_body       TEXT,
            last_message_direction  TEXT        NOT NULL DEFAULT 'inbound'
                CHECK (last_message_direction IN ('inbound', 'outbound')),
            unread_count            INT         NOT NULL DEFAULT 0,
            created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at              TIMESTAMPTZ NOT NULL DEFAULT now()
        )
    """)

    op.execute("""
        CREATE UNIQUE INDEX IF NOT EXISTS uq_conversations_org_platform_contact
        ON conversations (org_id, platform, contact_platform_id)
    """)

    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_conversations_org_last_message
        ON conversations (org_id, last_message_at DESC)
    """)

    # ── 2. Link inbox_messages → conversations ────────────────────────────────
    op.execute("""
        ALTER TABLE inbox_messages
        ADD COLUMN IF NOT EXISTS conversation_id UUID REFERENCES conversations(id) ON DELETE SET NULL
    """)

    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_inbox_messages_conversation_id
        ON inbox_messages (conversation_id)
        WHERE conversation_id IS NOT NULL
    """)

    # ── 3. Backfill — one conversation per (org, platform, contact) group ─────
    # Echoes (sender matches a connected account by ID or username) are excluded.
    # contact_name is taken from the most recent inbound message that has a real name.
    # last_message_* reflects the newest message (any direction) in each group.
    op.execute("""
        WITH echo_ids AS (
            SELECT org_id, platform_user_id AS pid FROM connected_accounts
            WHERE platform_user_id IS NOT NULL
        ),
        echo_names AS (
            SELECT org_id, platform_username AS uname FROM connected_accounts
            WHERE platform_username IS NOT NULL
        ),
        clean_msgs AS (
            SELECT m.*
            FROM inbox_messages m
            WHERE m.sender_platform_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM echo_ids e
                WHERE e.org_id = m.org_id AND e.pid = m.sender_platform_id
              )
              AND (m.sender_name IS NULL OR NOT EXISTS (
                SELECT 1 FROM echo_names n
                WHERE n.org_id = m.org_id AND n.uname = m.sender_name
              ))
        ),
        last_per_group AS (
            SELECT DISTINCT ON (org_id, platform, sender_platform_id)
                org_id, platform, sender_platform_id,
                body                                        AS last_message_body,
                CASE WHEN metadata->>'direction' = 'outbound'
                     THEN 'outbound' ELSE 'inbound' END    AS last_message_direction,
                created_at                                  AS last_message_at
            FROM clean_msgs
            ORDER BY org_id, platform, sender_platform_id, created_at DESC
        ),
        contact_names AS (
            SELECT DISTINCT ON (org_id, platform, sender_platform_id)
                org_id, platform, sender_platform_id, sender_name AS contact_name
            FROM clean_msgs
            WHERE sender_name IS NOT NULL
              AND sender_name != 'You'
              AND (metadata->>'direction' IS NULL OR metadata->>'direction' != 'outbound')
            ORDER BY org_id, platform, sender_platform_id, created_at DESC
        ),
        unread_counts AS (
            SELECT org_id, platform, sender_platform_id, COUNT(*) AS unread_count
            FROM clean_msgs
            WHERE status = 'unread'
            GROUP BY org_id, platform, sender_platform_id
        ),
        inserted AS (
            INSERT INTO conversations
                (org_id, platform, contact_platform_id, contact_name,
                 last_message_at, last_message_body, last_message_direction, unread_count)
            SELECT
                l.org_id, l.platform, l.sender_platform_id,
                cn.contact_name,
                l.last_message_at, l.last_message_body, l.last_message_direction,
                COALESCE(uc.unread_count, 0)::int
            FROM last_per_group l
            LEFT JOIN contact_names cn
                ON cn.org_id = l.org_id AND cn.platform = l.platform
                AND cn.sender_platform_id = l.sender_platform_id
            LEFT JOIN unread_counts uc
                ON uc.org_id = l.org_id AND uc.platform = l.platform
                AND uc.sender_platform_id = l.sender_platform_id
            ON CONFLICT DO NOTHING
            RETURNING id, org_id, platform, contact_platform_id
        )
        UPDATE inbox_messages m
        SET conversation_id = i.id
        FROM inserted i
        WHERE m.org_id = i.org_id
          AND m.platform = i.platform
          AND m.sender_platform_id = i.contact_platform_id
    """)


def downgrade() -> None:
    op.execute("ALTER TABLE inbox_messages DROP COLUMN IF EXISTS conversation_id")
    op.execute("DROP TABLE IF EXISTS conversations")
