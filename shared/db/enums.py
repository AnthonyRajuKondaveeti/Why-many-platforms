"""Database enum definitions — single source of truth for all DB enums.

Import these in both SQLAlchemy models and Alembic migrations so the
Python values and the PostgreSQL type values always stay in sync.
"""

import enum


class PlatformType(str, enum.Enum):
    INSTAGRAM = "instagram"
    FACEBOOK = "facebook"
    LINKEDIN = "linkedin"
    X = "x"
    YOUTUBE = "youtube"
    TELEGRAM = "telegram"


class PostStatus(str, enum.Enum):
    DRAFT = "draft"
    SCHEDULED = "scheduled"
    PUBLISHING = "publishing"
    PUBLISHED = "published"
    FAILED = "failed"


class MessageType(str, enum.Enum):
    DM = "dm"
    COMMENT = "comment"
    MENTION = "mention"
    REACTION = "reaction"


class MessageStatus(str, enum.Enum):
    UNREAD = "unread"
    READ = "read"
    REPLIED = "replied"
    SNOOZED = "snoozed"
