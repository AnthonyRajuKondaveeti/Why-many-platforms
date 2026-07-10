"""Pydantic event envelope schema and topic constants for the PyCore EventBus.

PII Rule: payload contents must never be logged at INFO level or above because
they may contain sender names, message bodies, and account tokens in transit.
Only the safe fields (event_id, event_type, org_id, trace_id) are permitted
in structured log entries at INFO or WARNING level. Full payload is only
acceptable at DEBUG level, and only in development/staging environments where
log scrubbing is not required.
"""

from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, Field


class PycoreEvent(BaseModel):
    """Canonical event envelope for all inter-service events in the PyCore platform.

    All fields except ``payload`` are safe to log. The ``payload`` dict carries
    the event-specific data and must be treated as potentially PII-bearing.
    """

    event_id: str = Field(default_factory=lambda: str(uuid4()))
    event_type: str
    org_id: str
    trace_id: str = ""
    timestamp: datetime = Field(default_factory=lambda: datetime.now(UTC))
    payload: dict[str, Any] = Field(default_factory=dict)


# ── Topic constants ────────────────────────────────────────────────────────────

# Core platform topics (Phase 0)
TOPIC_INBOX_MESSAGE_RECEIVED = "social.inbox.message_received"
TOPIC_INBOX_NEW_MESSAGE = "social.inbox.new_message"  # emitted after DB write, full payload
TOPIC_POST_SCHEDULED = "social.post.scheduled"
TOPIC_POST_PUBLISHED = "social.post.published"
TOPIC_POST_FAILED = "social.post.failed"
TOPIC_ANALYTICS_SYNCED = "social.analytics.synced"
TOPIC_LEAD_CAPTURED = "social.lead.captured"
TOPIC_AI_REPLY_GENERATED = "social.ai.reply_generated"
TOPIC_AI_SUGGESTION_READY = "social.ai.suggestion_ready"

# AI topics (Phase 2B+)
TOPIC_AI_BUDGET_EXHAUSTED = "social.ai.budget_exhausted"

# Lead lifecycle topics (Phase 3B+)
TOPIC_LEAD_CREATED = "social.lead.created"
TOPIC_LEAD_CRM_SYNCED = "social.lead.crm_synced"

# OAuth / account lifecycle topics (Phase 1+)
TOPIC_TOKEN_REFRESHED = "social.account.token_refreshed"
TOPIC_TOKEN_EXPIRED = "social.account.token_expired"
TOPIC_ACCOUNT_CONNECTED = "social.account.connected"
TOPIC_ACCOUNT_DISCONNECTED = "social.account.disconnected"

# Knowledge base topics
TOPIC_KB_DOC_STATUS = "social.kb.doc_status"
