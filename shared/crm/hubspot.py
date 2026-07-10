"""HubSpotConnector — HubSpot Contacts API v3 implementation.

Auth: Bearer token loaded from HUBSPOT_API_KEY via the SecretProvider.

Endpoints used
──────────────
  POST /crm/v3/objects/contacts/search  — find_contact (email then name)
  POST /crm/v3/objects/contacts         — create_contact
  PATCH /crm/v3/objects/contacts/{id}   — update_contact
  POST /crm/v3/objects/notes            — add_note (with contact association)

Dedup guard
───────────
  find_contact() searches by email first (exact match), then by name.
  Callers are responsible for calling find_contact() before create_contact()
  to avoid duplicates — the connector does not auto-dedup on create.

Error mapping
─────────────
  httpx.RequestError  → CRMResult.err("network_error", ...)
  HTTP 401            → CRMResult.err("unauthorized", ...)
  HTTP 404            → CRMResult.err("not_found", ...)
  HTTP 429            → CRMResult.err("rate_limited", ...)
  HTTP 5xx / other 4xx → CRMResult.err("platform_error", ...)
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import httpx

from shared.config.secrets import SecretProvider
from shared.crm.base import CRMContact, CRMResult

if TYPE_CHECKING:
    from services.social_api.models.lead_model import Lead

logger = logging.getLogger(__name__)

_BASE = "https://api.hubapi.com"
_CONTACTS_URL = f"{_BASE}/crm/v3/objects/contacts"
_NOTES_URL = f"{_BASE}/crm/v3/objects/notes"
_SECRET_KEY = "HUBSPOT_API_KEY"

# HubSpot association type ID: note → contact (HUBSPOT_DEFINED category)
_NOTE_TO_CONTACT_ASSOC_TYPE_ID = 202


class HubSpotConnector:
    """HubSpot CRM connector using Contacts API v3.

    The httpx.AsyncClient is injected at construction for testability and
    connection pooling. Credentials are loaded from the SecretProvider on
    every public method call (cached by the provider for 5 min TTL).

    Usage:
        async with httpx.AsyncClient() as http:
            connector = HubSpotConnector(
                secret_provider=get_secret_provider(),
                client=http,
            )
            result = await connector.find_contact("jane@acme.com")
            if result.success and result.data is None:
                result = await connector.create_contact(lead)
    """

    def __init__(
        self,
        secret_provider: SecretProvider,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self._secret_provider = secret_provider
        self._http = client or httpx.AsyncClient(
            timeout=httpx.Timeout(connect=5.0, read=30.0, write=10.0, pool=5.0),
            headers={"User-Agent": "PyCore-SocialHub/1.0"},
        )

    # ── Public API ──────────────────────────────────────────────────────────────

    async def find_contact(self, email_or_name: str) -> CRMResult[CRMContact | None]:
        """Search HubSpot for a contact by email or full name.

        Searches by email (exact match) when input contains "@", otherwise
        searches by firstname + lastname split. Returns data=None on no match.
        """
        api_key = await self._load_api_key()
        if api_key is None:
            return CRMResult.err("unauthorized", "failed to load HUBSPOT_API_KEY")

        if "@" in email_or_name:
            return await self._search_by_property("email", email_or_name, api_key)
        return await self._search_by_name(email_or_name, api_key)

    async def create_contact(self, lead: "Lead") -> CRMResult[CRMContact]:
        """Create a HubSpot contact from a Lead record."""
        api_key = await self._load_api_key()
        if api_key is None:
            return CRMResult.err("unauthorized", "failed to load HUBSPOT_API_KEY")

        first, last = _split_name(lead.name or "")
        properties: dict[str, str] = {"firstname": first}
        if last:
            properties["lastname"] = last
        if lead.email:
            properties["email"] = lead.email
        if lead.platform is not None:
            platform_val = (
                lead.platform if isinstance(lead.platform, str) else lead.platform.value
            )
            properties["lead_source"] = platform_val

        try:
            resp = await self._http.post(
                _CONTACTS_URL,
                json={"properties": properties},
                headers=_auth_headers(api_key),
            )
        except httpx.RequestError as exc:
            return CRMResult.err(
                "network_error", f"create_contact request failed: {type(exc).__name__}"
            )

        return _parse_contact_response(resp, "create_contact")

    async def update_contact(self, crm_id: str, data: dict) -> CRMResult[CRMContact]:
        """Patch contact properties on an existing HubSpot contact."""
        api_key = await self._load_api_key()
        if api_key is None:
            return CRMResult.err("unauthorized", "failed to load HUBSPOT_API_KEY")

        try:
            resp = await self._http.patch(
                f"{_CONTACTS_URL}/{crm_id}",
                json={"properties": data},
                headers=_auth_headers(api_key),
            )
        except httpx.RequestError as exc:
            return CRMResult.err(
                "network_error", f"update_contact request failed: {type(exc).__name__}"
            )

        return _parse_contact_response(resp, "update_contact")

    async def add_note(self, crm_id: str, note: str) -> CRMResult[None]:
        """Create a HubSpot note engagement linked to the given contact."""
        api_key = await self._load_api_key()
        if api_key is None:
            return CRMResult.err("unauthorized", "failed to load HUBSPOT_API_KEY")

        body: dict[str, Any] = {
            "properties": {
                "hs_note_body": note,
                "hs_timestamp": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.000Z"),
            },
            "associations": [
                {
                    "to": {"id": crm_id},
                    "types": [
                        {
                            "associationCategory": "HUBSPOT_DEFINED",
                            "associationTypeId": _NOTE_TO_CONTACT_ASSOC_TYPE_ID,
                        }
                    ],
                }
            ],
        }
        try:
            resp = await self._http.post(
                _NOTES_URL,
                json=body,
                headers=_auth_headers(api_key),
            )
        except httpx.RequestError as exc:
            return CRMResult.err(
                "network_error", f"add_note request failed: {type(exc).__name__}"
            )

        err = _map_error(resp, "add_note")
        if err is not None:
            return err
        return CRMResult.ok(None)

    # ── Private helpers ─────────────────────────────────────────────────────────

    async def _load_api_key(self) -> str | None:
        try:
            return await self._secret_provider.get(_SECRET_KEY)
        except Exception as exc:
            logger.error("hubspot: secret load failed: %s", type(exc).__name__)
            return None

    async def _search_by_property(
        self, prop: str, value: str, api_key: str
    ) -> CRMResult[CRMContact | None]:
        body = {
            "filterGroups": [
                {"filters": [{"propertyName": prop, "operator": "EQ", "value": value}]}
            ],
            "properties": ["firstname", "lastname", "email", "createdate"],
            "limit": 1,
        }
        try:
            resp = await self._http.post(
                f"{_CONTACTS_URL}/search",
                json=body,
                headers=_auth_headers(api_key),
            )
        except httpx.RequestError as exc:
            return CRMResult.err(
                "network_error", f"find_contact request failed: {type(exc).__name__}"
            )

        err = _map_error(resp, "find_contact")
        if err is not None:
            return err

        results = resp.json().get("results", [])
        return CRMResult.ok(_contact_from_hs(results[0]) if results else None)

    async def _search_by_name(
        self, name: str, api_key: str
    ) -> CRMResult[CRMContact | None]:
        first, last = _split_name(name)
        filters: list[dict] = [
            {"propertyName": "firstname", "operator": "EQ", "value": first}
        ]
        if last:
            filters.append({"propertyName": "lastname", "operator": "EQ", "value": last})

        body = {
            "filterGroups": [{"filters": filters}],
            "properties": ["firstname", "lastname", "email", "createdate"],
            "limit": 1,
        }
        try:
            resp = await self._http.post(
                f"{_CONTACTS_URL}/search",
                json=body,
                headers=_auth_headers(api_key),
            )
        except httpx.RequestError as exc:
            return CRMResult.err(
                "network_error", f"find_contact (name) request failed: {type(exc).__name__}"
            )

        err = _map_error(resp, "find_contact")
        if err is not None:
            return err

        results = resp.json().get("results", [])
        return CRMResult.ok(_contact_from_hs(results[0]) if results else None)


# ── Module-level helpers ───────────────────────────────────────────────────────

def _split_name(full_name: str) -> tuple[str, str]:
    """Split 'First Last' → ('First', 'Last'). Handles empty and multi-word names."""
    parts = full_name.strip().split(None, 1)
    if not parts:
        return ("", "")
    return (parts[0], parts[1] if len(parts) > 1 else "")


def _auth_headers(api_key: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}


def _contact_from_hs(record: dict) -> CRMContact:
    """Build a CRMContact from a HubSpot contacts API record dict."""
    props = record.get("properties", {})
    first = props.get("firstname") or ""
    last = props.get("lastname") or ""
    name = f"{first} {last}".strip() or None

    created_at_str = props.get("createdate", "")
    try:
        created_at = datetime.fromisoformat(created_at_str.replace("Z", "+00:00"))
    except (ValueError, AttributeError):
        created_at = datetime.now(UTC)

    return CRMContact(
        crm_record_id=str(record.get("id", "")),
        name=name,
        email=props.get("email"),
        created_at=created_at,
    )


def _map_error(resp: httpx.Response, op: str) -> CRMResult[Any] | None:
    """Return a CRMResult.err if the status indicates failure, else None."""
    status = resp.status_code
    if status in (200, 201):
        return None
    if status == 401:
        logger.warning("hubspot %s: unauthorized (401)", op)
        return CRMResult.err("unauthorized", "HubSpot API key rejected")
    if status == 404:
        logger.warning("hubspot %s: not found (404)", op)
        return CRMResult.err("not_found", "HubSpot record not found")
    if status == 429:
        logger.warning("hubspot %s: rate limited (429)", op)
        return CRMResult.err("rate_limited", "HubSpot rate limit reached")
    logger.warning("hubspot %s: unexpected status=%d", op, status)
    return CRMResult.err("platform_error", f"HubSpot returned {status}")


def _parse_contact_response(resp: httpx.Response, op: str) -> CRMResult[CRMContact]:
    """Shared response parser for create_contact and update_contact."""
    err = _map_error(resp, op)
    if err is not None:
        return err
    return CRMResult.ok(_contact_from_hs(resp.json()))
