"""008_add_post_reply_fields — Add reply-routing columns to posts.

Revision ID: 008
Revises: 007
Create Date: 2026-06-04

Changes
───────
1. Create post_type PostgreSQL enum ('post' | 'reply').
   CREATE TYPE runs inside the transaction (unlike ADD VALUE) so no
   manual COMMIT/BEGIN dance is needed.

2. Add posts.post_type  — NOT NULL, server default 'post'.
3. Add posts.thread_id  — TEXT NULL, the platform thread/conversation ID
   the publishing worker uses to target a reply.
4. Add posts.in_reply_to_message_id — UUID NULL FK → inbox_messages.id
   (ON DELETE SET NULL for audit trail even if the source message is purged).

Downgrade
─────────
Drops the three columns, then drops the post_type enum type.
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import ENUM as PG_ENUM, UUID

revision = "008"
down_revision = "007"
branch_labels = None
depends_on = None

_post_type_enum = PG_ENUM(name="post_type", create_type=False)


def upgrade() -> None:
    # Create the post_type enum type (idempotent via DO block).
    op.execute("""
        DO $$ BEGIN
            CREATE TYPE post_type AS ENUM ('post', 'reply');
        EXCEPTION WHEN duplicate_object THEN NULL;
        END $$
    """)

    op.add_column(
        "posts",
        sa.Column(
            "post_type",
            _post_type_enum,
            nullable=False,
            server_default=sa.text("'post'"),
            comment="post | reply — determines the publishing path in the Celery worker.",
        ),
    )
    op.add_column(
        "posts",
        sa.Column(
            "thread_id",
            sa.Text,
            nullable=True,
            comment="Platform thread/conversation ID. Required for reply posts.",
        ),
    )
    op.add_column(
        "posts",
        sa.Column(
            "in_reply_to_message_id",
            UUID(as_uuid=True),
            sa.ForeignKey("inbox_messages.id", ondelete="SET NULL"),
            nullable=True,
            comment="FK to the inbox_message that triggered this reply. NULL for original posts.",
        ),
    )


def downgrade() -> None:
    op.drop_column("posts", "in_reply_to_message_id")
    op.drop_column("posts", "thread_id")
    op.drop_column("posts", "post_type")
    op.execute("DROP TYPE IF EXISTS post_type")
