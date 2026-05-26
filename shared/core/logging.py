"""shared.core.logging — backward-compatible re-export shim.

Full implementation lives in shared.observability.logging.
This module exists so code written before Phase 6 continues to import
from shared.core.logging without modification.

New code should import directly from shared.observability.logging.

The legacy set_log_context() / JsonFormatter API is replaced by:
  - bind_request_context(org_id=..., request_id=...) — structlog contextvars
  - configure_logging() — called once at service startup
"""

from shared.observability.logging import (
    bind_request_context,
    clear_request_context,
    configure_logging,
    get_logger,
)

__all__ = [
    "bind_request_context",
    "clear_request_context",
    "configure_logging",
    "get_logger",
]

# Legacy alias — code that imported set_log_context should migrate to
# bind_request_context. Kept here to avoid hard import errors during transition.
set_log_context = bind_request_context
