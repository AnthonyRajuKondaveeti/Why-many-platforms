"""BaseCRMConnector Protocol — canonical interface for CRM integration connectors.

Design rules
────────────
• All connector methods return CRMResult[T] — never raise on API errors.
  Raise only for programming errors (missing required args, None where forbidden).
• @runtime_checkable lets tests use isinstance(connector, BaseCRMConnector).

Standard error codes
────────────────────
  "network_error"   TCP/TLS failure or DNS timeout
  "platform_error"  HTTP 5xx from the CRM API
  "unauthorized"    Invalid or revoked API key (HTTP 401)
  "not_found"       Record does not exist in the CRM (HTTP 404)
  "rate_limited"    CRM API returned 429
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Protocol, TypeVar, runtime_checkable

if TYPE_CHECKING:
    from services.social_api.models.lead_model import Lead

T = TypeVar("T")


# ── CRMContact ─────────────────────────────────────────────────────────────────

@dataclass
class CRMContact:
    """A CRM contact record returned by all BaseCRMConnector read/write methods."""

    crm_record_id: str
    name: str | None
    email: str | None
    created_at: datetime


# ── CRMResult[T] ───────────────────────────────────────────────────────────────

@dataclass
class CRMResult[T]:
    """Typed result envelope returned by every CRM connector method.

    Callers MUST check ``result.success`` before accessing ``result.data``.
    ``data`` is None when ``success`` is False.
    """

    success: bool
    data: T | None = None
    error_code: str | None = None
    error_message: str | None = None

    @classmethod
    def ok(cls, data: T) -> CRMResult[T]:
        """Construct a successful result with the given payload."""
        return cls(success=True, data=data)

    @classmethod
    def err(cls, code: str, message: str) -> CRMResult[T]:
        """Construct a failure result.

        Args:
            code:    One of the standard error codes listed in the module docstring.
            message: Safe-to-log description (no tokens, no PII).
        """
        return cls(success=False, error_code=code, error_message=message)


# ── Protocol ───────────────────────────────────────────────────────────────────

@runtime_checkable
class BaseCRMConnector(Protocol):
    """Interface all CRM connectors must implement.

    Connector instances receive credentials via constructor injection and do not
    store them in plaintext after construction.
    """

    async def find_contact(self, email_or_name: str) -> CRMResult[CRMContact | None]:
        """Search for an existing contact by email (preferred) or full name.

        Returns data=None with success=True when no match is found — this is
        NOT an error condition. success=False indicates an API failure.

        Args:
            email_or_name: An email address (contains "@") or a full display name.
        """
        ...

    async def create_contact(self, lead: "Lead") -> CRMResult[CRMContact]:
        """Create a new contact in the CRM from a Lead record.

        Callers MUST call find_contact() before this to avoid duplicates —
        the connector does not perform auto-dedup on create.
        """
        ...

    async def update_contact(self, crm_id: str, data: dict) -> CRMResult[CRMContact]:
        """Patch arbitrary properties on an existing contact.

        Args:
            crm_id: The CRM's record ID (e.g. HubSpot numeric contact ID as string).
            data:   Dict of CRM property key-value pairs to update.
        """
        ...

    async def add_note(self, crm_id: str, note: str) -> CRMResult[None]:
        """Attach a plain-text note to an existing CRM contact.

        Args:
            crm_id: The CRM's record ID.
            note:   Note body. Safe-to-log requirement is the caller's concern.
        """
        ...
