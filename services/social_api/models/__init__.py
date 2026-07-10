"""social-api model package.

Importing every model here ensures two things:
1. Alembic autogenerate sees the complete SQLAlchemy metadata — without
   these imports, ``alembic revision --autogenerate`` would emit empty
   migrations even though the ORM classes are defined.
2. Application code can do ``from models import ConnectedAccount`` instead
   of reaching into individual submodules.

Import order follows FK dependencies so that SQLAlchemy's mapper can
resolve relationships on first import.
"""

from .account_model import ConnectedAccount      # no FK deps — root of the tree
from .ai_suggestion_model import AiSuggestion    # FK → inbox_messages
from .audit_log_model import AuditLog            # no FK deps — fully standalone
from .conversation_model import Conversation     # FK → (none); ← FK from inbox_messages
from .inbox_model import InboxMessage            # FK → connected_accounts, conversations
from .lead_model import Lead                     # FK → inbox_messages
from .post_model import Post                     # FK → connected_accounts

__all__ = [
    "ConnectedAccount",
    "Conversation",
    "Post",
    "InboxMessage",
    "Lead",
    "AiSuggestion",
    "AuditLog",
]
