"""Shared types and helpers used by all platform webhook routers."""

from dataclasses import dataclass
from datetime import datetime


@dataclass
class NormalizedEvent:
    """Canonical representation of a normalised incoming webhook message.

    org_id is resolved from platform_user_id → org lookup in later phases.
    For Phase 1, entry[0]["id"] (the page_id) is used as a placeholder.
    """

    platform: str
    org_id: str           # resolved from platform_user_id → org lookup (Phase 2: use placeholder)
    message_id: str
    thread_id: str
    sender_name: str
    sender_platform_id: str
    content: str
    received_at: datetime
