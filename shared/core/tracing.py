"""shared.core.tracing — backward-compatible re-export shim.

Full implementation lives in shared.observability.tracing.
This module exists so code written before Phase 6 continues to import
from shared.core.tracing without modification.

New code should import directly from shared.observability.tracing.
"""

from shared.observability.tracing import (  # noqa: F401
    TraceIdMiddleware,
    configure_tracing,
    extract_trace_context,
    get_tracer,
    inject_trace_context,
)
