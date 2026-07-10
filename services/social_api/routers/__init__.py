"""social-api routers — all router modules exported for import in main.py.

Use relative imports so this package is not coupled to its mount path.
"""

from . import (  # noqa: F401
    accounts_router,
    ai_suggestions_router,
    analytics_router,
    conversation_router,
    health_router,
    inbox_router,
    knowledge_base_router,
    leads_router,
    oauth_router,
    posts_router,
)

__all__ = [
    "accounts_router",
    "ai_suggestions_router",
    "analytics_router",
    "conversation_router",
    "health_router",
    "inbox_router",
    "knowledge_base_router",
    "leads_router",
    "oauth_router",
    "posts_router",
]
