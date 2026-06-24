"""Database enum definitions — single source of truth for all DB enums.

Import these in both SQLAlchemy models and Alembic migrations so the
Python values and the PostgreSQL type values always stay in sync.
"""

import enum


class PlatformType(enum.StrEnum):
    INSTAGRAM = "instagram"
    FACEBOOK = "facebook"
    LINKEDIN = "linkedin"
    X = "x"
    YOUTUBE = "youtube"
    TELEGRAM = "telegram"
    WHATSAPP = "whatsapp"


class PostType(enum.StrEnum):
    POST = "post"
    REPLY = "reply"


class PostStatus(enum.StrEnum):
    DRAFT = "draft"
    SCHEDULED = "scheduled"
    PUBLISHING = "publishing"
    PUBLISHED = "published"
    FAILED = "failed"
    CANCELLED = "cancelled"


class MessageType(enum.StrEnum):
    DM = "dm"
    COMMENT = "comment"
    MENTION = "mention"
    REACTION = "reaction"


class MessageStatus(enum.StrEnum):
    UNREAD = "unread"
    READ = "read"
    REPLIED = "replied"
    SNOOZED = "snoozed"


class IntentLabel(enum.StrEnum):
    LEAD = "lead"
    SUPPORT = "support"
    SPAM = "spam"
    OTHER = "other"
