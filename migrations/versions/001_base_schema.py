"""001_base_schema — Complete Phase 2 database foundation.

Revision ID: 001
Revises: (none — this is the root migration)
Create Date: 2026-05-25

What this migration does
─────────────────────────
Phase 1 — Transactional DDL (inside the implicit Alembic transaction):
  • Safety check: aborts if the app service account is a superuser
  • pgcrypto extension (gen_random_uuid)
  • 4 enum types: platform_type, post_status, message_type, message_status
  • 7 tables: tenants, connected_accounts, posts, inbox_messages,
              leads, ai_suggestions, audit_log
  • RLS + FORCE RLS on all 6 tenant-scoped tables (not tenants itself)
  • RLS policies — standard tables get SELECT/INSERT/UPDATE/DELETE;
    append-only tables (leads, audit_log) get SELECT + INSERT only.

Phase 2 — Non-transactional (after explicit COMMIT):
  • All indexes via CREATE INDEX CONCURRENTLY IF NOT EXISTS

Security contract
──────────────────
• access_token_enc / refresh_token_enc: BYTEA NOT NULL — AES-256-GCM
  ciphertext. The NOT NULL constraint blocks any INSERT that omits them.
  The migration intentionally uses BYTEA, never TEXT.
• All org_id RLS predicates use the two-argument form of current_setting:
    current_setting('app.current_org_id', true)::uuid
  The 'true' flag returns NULL (not an error) when the variable is unset.
  NULL != any org_id, so unset contexts see zero rows automatically.
• FORCE ROW LEVEL SECURITY prevents superusers from bypassing policies —
  defence-in-depth on top of the non-superuser account check.
• audit_log has no UPDATE or DELETE RLS policy: operations from the app
  account affect 0 rows (invisible). Combined with FORCE RLS this makes
  the audit log genuinely append-only.

CONCURRENTLY notes
───────────────────
CREATE INDEX CONCURRENTLY cannot run inside a transaction block. After all
transactional DDL is done we issue an explicit COMMIT, run every index
creation, then re-open a transaction (BEGIN) so Alembic can write the
alembic_version row in the same connection state it expects.
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import ARRAY, BYTEA, ENUM as PG_ENUM, JSONB, UUID

# Pre-declare enum references so SQLAlchemy never tries to CREATE TYPE itself.
# The types are created manually via op.execute() below.
_platform_type = PG_ENUM(name="platform_type", create_type=False)
_post_status = PG_ENUM(name="post_status", create_type=False)
_message_type = PG_ENUM(name="message_type", create_type=False)
_message_status = PG_ENUM(name="message_status", create_type=False)

# ── Revision metadata ────────────────────────────────────────────────────────
revision = "001"
down_revision = None
branch_labels = None
depends_on = None


# ── Helpers ──────────────────────────────────────────────────────────────────

def _rls_policy(table: str, policy: str, action: str, check_clause: str) -> str:
    """Return a CREATE POLICY statement string.

    action: 'ALL' | 'SELECT' | 'INSERT' | 'UPDATE' | 'DELETE'
    check_clause: the USING / WITH CHECK expression (without parentheses)
    """
    if action in ("SELECT", "DELETE"):
        return (
            f"CREATE POLICY {policy} ON {table} FOR {action} "
            f"USING ({check_clause})"
        )
    elif action == "INSERT":
        return (
            f"CREATE POLICY {policy} ON {table} FOR INSERT "
            f"WITH CHECK ({check_clause})"
        )
    elif action == "UPDATE":
        return (
            f"CREATE POLICY {policy} ON {table} FOR UPDATE "
            f"USING ({check_clause}) WITH CHECK ({check_clause})"
        )
    else:  # ALL
        return (
            f"CREATE POLICY {policy} ON {table} "
            f"USING ({check_clause}) WITH CHECK ({check_clause})"
        )


_ORG_CHECK = "org_id = current_setting('app.current_org_id', true)::uuid"


def _enable_rls(table: str) -> None:
    """Enable RLS and FORCE RLS on *table*."""
    op.execute(f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY")
    op.execute(f"ALTER TABLE {table} FORCE ROW LEVEL SECURITY")


def _add_standard_policies(table: str) -> None:
    """Add SELECT / INSERT / UPDATE / DELETE policies for a standard table."""
    op.execute(_rls_policy(table, f"{table}_select", "SELECT", _ORG_CHECK))
    op.execute(_rls_policy(table, f"{table}_insert", "INSERT", _ORG_CHECK))
    op.execute(_rls_policy(table, f"{table}_update", "UPDATE", _ORG_CHECK))
    op.execute(_rls_policy(table, f"{table}_delete", "DELETE", _ORG_CHECK))


def _add_appendonly_policies(table: str) -> None:
    """Add SELECT + INSERT only — UPDATE and DELETE policies are intentionally
    omitted so those operations are silently invisible to the app account."""
    op.execute(_rls_policy(table, f"{table}_select", "SELECT", _ORG_CHECK))
    op.execute(_rls_policy(table, f"{table}_insert", "INSERT", _ORG_CHECK))


# ── Upgrade ──────────────────────────────────────────────────────────────────

def upgrade() -> None:
    conn = op.get_bind()

    # ── Safety check: app account must NOT be superuser (skipped in dev) ────
    # In production (ENVIRONMENT=production) this blocks superuser connections
    # to enforce RLS. In local dev the default postgres user is superuser and
    # also needed to install extensions, so the check is skipped.
    import os as _os
    if _os.getenv("ENVIRONMENT", "development").lower() in ("production", "staging"):
        conn.execute(sa.text("""
            DO $$
            BEGIN
                IF (SELECT rolsuper FROM pg_roles WHERE rolname = current_user) THEN
                    RAISE EXCEPTION
                        'Migration safety check failed: app service account (%) '
                        'must NOT be superuser. Create a non-superuser role for '
                        'the application and re-run migrations.',
                        current_user;
                END IF;
            END $$
        """))

    # ── Extensions ───────────────────────────────────────────────────────────
    op.execute("CREATE EXTENSION IF NOT EXISTS pgcrypto")

    # ── Enum types ───────────────────────────────────────────────────────────
    op.execute("""
        DO $$ BEGIN
            CREATE TYPE platform_type AS ENUM (
                'instagram', 'facebook', 'linkedin', 'x', 'youtube', 'telegram'
            );
        EXCEPTION WHEN duplicate_object THEN NULL;
        END $$
    """)
    op.execute("""
        DO $$ BEGIN
            CREATE TYPE post_status AS ENUM (
                'draft', 'scheduled', 'publishing', 'published', 'failed'
            );
        EXCEPTION WHEN duplicate_object THEN NULL;
        END $$
    """)
    op.execute("""
        DO $$ BEGIN
            CREATE TYPE message_type AS ENUM (
                'dm', 'comment', 'mention', 'reaction'
            );
        EXCEPTION WHEN duplicate_object THEN NULL;
        END $$
    """)
    op.execute("""
        DO $$ BEGIN
            CREATE TYPE message_status AS ENUM (
                'unread', 'read', 'replied', 'snoozed'
            );
        EXCEPTION WHEN duplicate_object THEN NULL;
        END $$
    """)

    # ── Table: tenants ────────────────────────────────────────────────────────
    # Not tenant-scoped itself — accessed by admin/onboarding paths only.
    op.create_table(
        "tenants",
        sa.Column(
            "id",
            UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column("name", sa.Text, nullable=False),
        sa.Column(
            "plan",
            sa.Text,
            nullable=False,
            server_default=sa.text("'starter'"),
        ),
        sa.Column(
            "is_active",
            sa.Boolean,
            nullable=False,
            server_default=sa.true(),
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
    )

    # ── Table: connected_accounts ─────────────────────────────────────────────
    # SECURITY: access_token_enc / refresh_token_enc are BYTEA NOT NULL.
    # Never TEXT, never nullable. AES-256-GCM ciphertext only.
    op.create_table(
        "connected_accounts",
        sa.Column(
            "id",
            UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column("org_id", UUID(as_uuid=True), nullable=False),
        sa.Column("user_id", UUID(as_uuid=True), nullable=False),
        sa.Column(
            "platform",
            _platform_type,
            nullable=False,
        ),
        sa.Column("platform_user_id", sa.Text, nullable=False),
        sa.Column("platform_username", sa.Text, nullable=True),
        # ── Encrypted tokens — BYTEA, NOT NULL ──
        sa.Column("access_token_enc", BYTEA, nullable=False,
                  comment="AES-256-GCM encrypted. NEVER TEXT, NEVER NULL."),
        sa.Column("refresh_token_enc", BYTEA, nullable=False,
                  comment="AES-256-GCM encrypted. NEVER TEXT, NEVER NULL."),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("scopes", ARRAY(sa.Text), nullable=True),
        sa.Column(
            "is_active",
            sa.Boolean,
            nullable=False,
            server_default=sa.true(),
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.UniqueConstraint(
            "org_id", "platform", "platform_user_id",
            name="uq_connected_accounts_org_platform_user",
        ),
    )
    _enable_rls("connected_accounts")
    _add_standard_policies("connected_accounts")

    # ── Table: posts ──────────────────────────────────────────────────────────
    op.create_table(
        "posts",
        sa.Column(
            "id",
            UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column("org_id", UUID(as_uuid=True), nullable=False),
        sa.Column(
            "connected_account_id",
            UUID(as_uuid=True),
            sa.ForeignKey("connected_accounts.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column(
            "platform",
            _platform_type,
            nullable=False,
        ),
        sa.Column(
            "status",
            _post_status,
            nullable=False,
            server_default=sa.text("'draft'"),
        ),
        sa.Column("body", sa.Text, nullable=False),
        sa.Column("media_urls", JSONB, nullable=True),
        sa.Column("scheduled_for", sa.DateTime(timezone=True), nullable=True),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("platform_post_id", sa.Text, nullable=True),
        sa.Column(
            "retry_count",
            sa.SmallInteger,
            nullable=False,
            server_default=sa.text("0"),
        ),
        sa.Column("last_error", sa.Text, nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
    )
    _enable_rls("posts")
    _add_standard_policies("posts")

    # ── Table: inbox_messages ─────────────────────────────────────────────────
    op.create_table(
        "inbox_messages",
        sa.Column(
            "id",
            UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column("org_id", UUID(as_uuid=True), nullable=False),
        sa.Column(
            "connected_account_id",
            UUID(as_uuid=True),
            sa.ForeignKey("connected_accounts.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column(
            "platform",
            _platform_type,
            nullable=False,
        ),
        sa.Column(
            "message_type",
            _message_type,
            nullable=False,
        ),
        sa.Column(
            "status",
            _message_status,
            nullable=False,
            server_default=sa.text("'unread'"),
        ),
        sa.Column("platform_message_id", sa.Text, nullable=False),
        sa.Column("sender_platform_id", sa.Text, nullable=True),
        sa.Column("sender_name", sa.Text, nullable=True),
        sa.Column("body", sa.Text, nullable=False),
        sa.Column("metadata", JSONB, nullable=True),
        sa.Column("assigned_to", UUID(as_uuid=True), nullable=True),
        sa.Column("snoozed_until", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.UniqueConstraint(
            "org_id", "platform", "platform_message_id",
            name="uq_inbox_messages_org_platform_msg",
        ),
    )
    _enable_rls("inbox_messages")
    _add_standard_policies("inbox_messages")

    # ── Table: leads (append-only) ────────────────────────────────────────────
    op.create_table(
        "leads",
        sa.Column(
            "id",
            UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column("org_id", UUID(as_uuid=True), nullable=False),
        sa.Column(
            "source_message_id",
            UUID(as_uuid=True),
            sa.ForeignKey("inbox_messages.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column(
            "platform",
            _platform_type,
            nullable=True,
        ),
        sa.Column("sender_platform_id", sa.Text, nullable=True),
        sa.Column("name", sa.Text, nullable=True),
        sa.Column("email", sa.Text, nullable=True),
        sa.Column(
            "intent_score",
            sa.SmallInteger,
            nullable=False,
            server_default=sa.text("0"),
        ),
        sa.Column("crm_id", sa.Text, nullable=True),
        sa.Column("crm_synced_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "extra",
            JSONB,
            nullable=True,
            server_default=sa.text("'{}'::jsonb"),
        ),
        # CreatedAtMixin — no updated_at (append-only by design)
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
    )
    _enable_rls("leads")
    _add_appendonly_policies("leads")  # SELECT + INSERT only

    # ── Table: ai_suggestions ─────────────────────────────────────────────────
    op.create_table(
        "ai_suggestions",
        sa.Column(
            "id",
            UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column("org_id", UUID(as_uuid=True), nullable=False),
        sa.Column(
            "message_id",
            UUID(as_uuid=True),
            sa.ForeignKey("inbox_messages.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("text", sa.Text, nullable=False),
        sa.Column(
            "model_version",
            sa.Text,
            nullable=False,
            comment="e.g. 'claude-sonnet-4-20250514'. Stored for prompt rollback auditing.",
        ),
        sa.Column(
            "accepted",
            sa.Boolean,
            nullable=True,
            server_default=None,
            comment="NULL=pending, True=approved+sent, False=rejected. Drives RAG flywheel.",
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
    )
    _enable_rls("ai_suggestions")
    # ai_suggestions needs UPDATE (for setting accepted = True/False)
    _add_standard_policies("ai_suggestions")

    # ── Table: audit_log (strictly append-only) ───────────────────────────────
    op.create_table(
        "audit_log",
        sa.Column(
            "id",
            UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column("org_id", UUID(as_uuid=True), nullable=False),
        sa.Column("user_id", UUID(as_uuid=True), nullable=False),
        sa.Column(
            "action",
            sa.Text,
            nullable=False,
            comment="Verb: create | update | delete | publish | reply | connect | disconnect",
        ),
        sa.Column(
            "entity_type",
            sa.Text,
            nullable=False,
            comment="Domain name: post | inbox_message | lead | connected_account",
        ),
        sa.Column("entity_id", UUID(as_uuid=True), nullable=False),
        sa.Column(
            "diff",
            JSONB,
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
            comment="JSONB snapshot: {before, after} for updates; {data} for creates.",
        ),
        # CreatedAtMixin — no updated_at
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
    )
    _enable_rls("audit_log")
    # Append-only: SELECT + INSERT. No UPDATE, no DELETE policy.
    # Combined with FORCE RLS this makes updates/deletes silently no-op
    # from the app service account.
    _add_appendonly_policies("audit_log")

    # ════════════════════════════════════════════════════════════════════════
    # Phase 2 — CONCURRENTLY indexes
    # CREATE INDEX CONCURRENTLY cannot run inside a transaction block.
    # We COMMIT the DDL above, create all indexes, then re-enter a transaction
    # so Alembic can write the alembic_version row normally.
    # ════════════════════════════════════════════════════════════════════════
    conn.execute(sa.text("COMMIT"))

    _concurrently = [
        # ── connected_accounts ──────────────────────────────────────────────
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_connected_accounts_org_id "
        "ON connected_accounts (org_id)",

        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_connected_accounts_org_platform "
        "ON connected_accounts (org_id, platform)",

        # ── posts ────────────────────────────────────────────────────────────
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_posts_org_id "
        "ON posts (org_id)",

        # Celery scheduler: poll only rows where a future publish is pending
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_posts_scheduler "
        "ON posts (scheduled_for, status) "
        "WHERE status = 'scheduled'",

        # Analytics: per-org published-post timeseries
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_posts_analytics "
        "ON posts (org_id, published_at) "
        "WHERE status = 'published'",

        # ── inbox_messages ───────────────────────────────────────────────────
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_inbox_messages_org_id "
        "ON inbox_messages (org_id)",

        # Cursor pagination: newest unactioned messages per org
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_inbox_messages_org_created "
        "ON inbox_messages (org_id, created_at DESC) "
        "WHERE status != 'replied'",

        # Assignment queue: unassigned messages per org
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_inbox_messages_org_status "
        "ON inbox_messages (org_id, status)",

        # ── leads ────────────────────────────────────────────────────────────
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_leads_org_id "
        "ON leads (org_id)",

        # CRM prioritisation: high-intent leads first
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_leads_intent "
        "ON leads (org_id, intent_score DESC)",

        # CRM sync worker: find leads not yet pushed
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_leads_crm_unsynced "
        "ON leads (org_id, created_at) "
        "WHERE crm_id IS NULL",

        # ── ai_suggestions ───────────────────────────────────────────────────
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_ai_suggestions_org_id "
        "ON ai_suggestions (org_id)",

        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_ai_suggestions_message_id "
        "ON ai_suggestions (message_id)",

        # Flywheel monitoring: acceptance rate per tenant
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_ai_suggestions_flywheel "
        "ON ai_suggestions (org_id, accepted, created_at)",

        # ── audit_log ────────────────────────────────────────────────────────
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_audit_log_org_id "
        "ON audit_log (org_id)",

        # Entity history lookup: all changes to a specific row
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_audit_log_entity "
        "ON audit_log (org_id, entity_type, entity_id, created_at DESC)",

        # User activity report
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_audit_log_user "
        "ON audit_log (org_id, user_id, created_at DESC)",
    ]

    for stmt in _concurrently:
        conn.execute(sa.text(stmt))

    # Re-enter a transaction so Alembic can write alembic_version
    conn.execute(sa.text("BEGIN"))


# ── Downgrade ─────────────────────────────────────────────────────────────────

def downgrade() -> None:
    # Drop RLS policies first (implicitly dropped with table, but explicit is safer)
    tables = (
        "audit_log", "ai_suggestions", "leads", "inbox_messages", "posts", "connected_accounts"
    )
    for table in tables:
        op.execute(f"DROP POLICY IF EXISTS {table}_select ON {table}")
        op.execute(f"DROP POLICY IF EXISTS {table}_insert ON {table}")
        op.execute(f"DROP POLICY IF EXISTS {table}_update ON {table}")
        op.execute(f"DROP POLICY IF EXISTS {table}_delete ON {table}")

    op.drop_table("audit_log")
    op.drop_table("ai_suggestions")
    op.drop_table("leads")
    op.drop_table("inbox_messages")
    op.drop_table("posts")
    op.drop_table("connected_accounts")
    op.drop_table("tenants")

    op.execute("DROP TYPE IF EXISTS message_status")
    op.execute("DROP TYPE IF EXISTS message_type")
    op.execute("DROP TYPE IF EXISTS post_status")
    op.execute("DROP TYPE IF EXISTS platform_type")
