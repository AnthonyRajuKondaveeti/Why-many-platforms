"""027_inbox_message_post_id — Link outbound inbox messages to their post.

Problem
───────
post_service.create_reply() writes two rows for every reply: a `posts` row
(the actual publish job — status draft/scheduled/publishing/published/failed,
run by workers.tasks.publishing.publish_post) and an "outbound" InboxMessage
copy purely so the sent text shows up in the conversation thread. Nothing
links the two, so the inbox UI that renders that outbound bubble has no way
to know whether the underlying post actually delivered, is still in flight,
or failed — it can only ever show the reply as already "sent."

Fix
───
Add a nullable inbox_messages.post_id FK to posts(id). ON DELETE SET NULL —
losing the link on post deletion should degrade the status display, not
cascade-delete message history.

Revision ID: 027
Revises: 026
Create Date: 2026-07-04
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision = "027"
down_revision = "026"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "inbox_messages",
        sa.Column(
            "post_id",
            UUID(as_uuid=True),
            sa.ForeignKey("posts.id", ondelete="SET NULL"),
            nullable=True,
            comment="Set on outbound copies only — the posts row tracking actual delivery status.",
        ),
    )
    op.create_index(
        "idx_inbox_messages_post_id", "inbox_messages", ["post_id"],
        postgresql_where=sa.text("post_id IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index("idx_inbox_messages_post_id", table_name="inbox_messages")
    op.drop_column("inbox_messages", "post_id")
