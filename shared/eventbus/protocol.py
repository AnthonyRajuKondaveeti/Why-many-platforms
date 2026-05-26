"""shared.eventbus.protocol — EventBus Protocol re-export.

This module is the canonical location for the EventBus Protocol type.
All application code should annotate against EventBus from here:

    from shared.eventbus.protocol import EventBus

Implementation lives at shared.core.eventbus.protocol.
"""

from shared.core.eventbus.protocol import EventBus  # noqa: F401

__all__ = ["EventBus"]
