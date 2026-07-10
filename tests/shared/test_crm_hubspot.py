"""Unit tests for HubSpotConnector.

Scenarios covered
─────────────────
  find_contact:
    • existing contact by email  → returns CRMContact, no creation side-effect
    • existing contact by name   → returns CRMContact
    • no match                   → success=True, data=None
    • HubSpot 5xx                → success=False, error_code="platform_error"
    • network error              → success=False, error_code="network_error"
    • secret load failure        → success=False, error_code="unauthorized"

  create_contact:
    • new lead                   → contact created, properties mapped correctly
    • lead with platform         → lead_source property set
    • HubSpot 5xx                → success=False, error_code="platform_error"

  update_contact:
    • valid patch                → properties sent, CRMContact returned

  add_note:
    • success                    → note body + contact association verified
    • HubSpot 5xx                → success=False, error_code="platform_error"
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from shared.crm.base import CRMContact, CRMResult
from shared.crm.hubspot import HubSpotConnector, _contact_from_hs, _split_name


# ── Helpers ────────────────────────────────────────────────────────────────────

def _resp(status: int, body: dict) -> httpx.Response:
    return httpx.Response(
        status_code=status,
        content=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
    )


def _hs_record(
    id: str = "123",
    email: str = "jane@acme.com",
    first: str = "Jane",
    last: str = "Doe",
) -> dict:
    return {
        "id": id,
        "properties": {
            "firstname": first,
            "lastname": last,
            "email": email,
            "createdate": "2026-01-15T10:00:00.000Z",
        },
    }


def _make_lead(
    name: str = "Alice Wang",
    email: str = "alice@example.com",
    platform: str | None = "instagram",
) -> MagicMock:
    lead = MagicMock()
    lead.name = name
    lead.email = email
    lead.platform = platform
    return lead


# ── Fixtures ───────────────────────────────────────────────────────────────────

@pytest.fixture
def secret_provider():
    p = AsyncMock()
    p.get.return_value = "test-api-key"
    return p


@pytest.fixture
def http():
    return AsyncMock(spec=httpx.AsyncClient)


@pytest.fixture
def connector(secret_provider, http):
    return HubSpotConnector(secret_provider=secret_provider, client=http)


# ── find_contact ───────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_find_contact_existing_by_email_returns_record_no_duplicate(connector, http):
    """Existing contact found by email — record returned, no create call made."""
    http.post.return_value = _resp(200, {"results": [_hs_record(id="42")]})

    result = await connector.find_contact("jane@acme.com")

    assert result.success is True
    assert isinstance(result.data, CRMContact)
    assert result.data.crm_record_id == "42"
    assert result.data.email == "jane@acme.com"
    assert result.data.name == "Jane Doe"
    # Only the search POST was issued — no contact creation
    assert http.post.call_count == 1
    url_called = str(http.post.call_args)
    assert "/search" in url_called
    assert http.patch.call_count == 0


@pytest.mark.asyncio
async def test_find_contact_not_found_returns_none_data(connector, http):
    """No match → success=True with data=None (not an error)."""
    http.post.return_value = _resp(200, {"results": []})

    result = await connector.find_contact("ghost@example.com")

    assert result.success is True
    assert result.data is None


@pytest.mark.asyncio
async def test_find_contact_existing_by_name_returns_record(connector, http):
    """Name search (no @) returns the matched CRMContact."""
    http.post.return_value = _resp(200, {"results": [_hs_record(id="99", first="Bob", last="Smith")]})

    result = await connector.find_contact("Bob Smith")

    assert result.success is True
    assert result.data is not None
    assert result.data.crm_record_id == "99"
    assert result.data.name == "Bob Smith"


@pytest.mark.asyncio
async def test_find_contact_platform_error_returns_failure(connector, http):
    """HubSpot 5xx → CRMResult(success=False, error_code='platform_error'), no exception."""
    http.post.return_value = _resp(500, {"message": "Internal Server Error"})

    result = await connector.find_contact("test@example.com")

    assert result.success is False
    assert result.error_code == "platform_error"
    assert result.data is None


@pytest.mark.asyncio
async def test_find_contact_network_error_returns_failure(connector, http):
    """Network failure → success=False, error_code='network_error'."""
    http.post.side_effect = httpx.ConnectError("Connection refused")

    result = await connector.find_contact("test@example.com")

    assert result.success is False
    assert result.error_code == "network_error"
    assert result.data is None


@pytest.mark.asyncio
async def test_find_contact_secret_load_failure_returns_unauthorized(connector, secret_provider):
    """SecretProvider failure → success=False, error_code='unauthorized'."""
    from shared.config.secrets import SecretNotFoundError
    secret_provider.get.side_effect = SecretNotFoundError("HUBSPOT_API_KEY")

    result = await connector.find_contact("test@example.com")

    assert result.success is False
    assert result.error_code == "unauthorized"


# ── create_contact ─────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_create_contact_new_lead_maps_properties_correctly(connector, http):
    """New lead → contact created; firstname, lastname, email, lead_source mapped."""
    http.post.return_value = _resp(201, _hs_record(id="77", first="Alice", last="Wang"))

    result = await connector.create_contact(_make_lead())

    assert result.success is True
    assert result.data is not None
    assert result.data.crm_record_id == "77"

    body = http.post.call_args.kwargs["json"]
    props = body["properties"]
    assert props["firstname"] == "Alice"
    assert props["lastname"] == "Wang"
    assert props["email"] == "alice@example.com"
    assert props["lead_source"] == "instagram"


@pytest.mark.asyncio
async def test_create_contact_no_platform_omits_lead_source(connector, http):
    """Lead with platform=None → lead_source not sent to HubSpot."""
    http.post.return_value = _resp(201, _hs_record(id="88"))

    result = await connector.create_contact(_make_lead(platform=None))

    assert result.success is True
    body = http.post.call_args.kwargs["json"]
    assert "lead_source" not in body["properties"]


@pytest.mark.asyncio
async def test_create_contact_api_down_returns_failure(connector, http):
    """HubSpot API down → CRMResult(success=False), no exception raised."""
    http.post.return_value = _resp(503, {"message": "Service Unavailable"})

    result = await connector.create_contact(_make_lead())

    assert result.success is False
    assert result.error_code == "platform_error"


# ── update_contact ─────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_update_contact_sends_patch_with_correct_body(connector, http):
    """update_contact issues PATCH with the supplied properties dict."""
    http.patch.return_value = _resp(200, _hs_record(id="42"))

    result = await connector.update_contact("42", {"email": "jane.new@acme.com"})

    assert result.success is True
    body = http.patch.call_args.kwargs["json"]
    assert body["properties"]["email"] == "jane.new@acme.com"
    url_called = str(http.patch.call_args)
    assert "42" in url_called


# ── add_note ───────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_add_note_creates_engagement_linked_to_contact(connector, http):
    """add_note: note body set + association targets the correct contact ID."""
    http.post.return_value = _resp(201, {"id": "note-1"})

    result = await connector.add_note("42", "Lead from Instagram DM campaign")

    assert result.success is True
    assert result.data is None  # CRMResult[None]

    body = http.post.call_args.kwargs["json"]
    assert body["properties"]["hs_note_body"] == "Lead from Instagram DM campaign"
    assoc = body["associations"][0]
    assert assoc["to"]["id"] == "42"
    assert assoc["types"][0]["associationCategory"] == "HUBSPOT_DEFINED"


@pytest.mark.asyncio
async def test_add_note_platform_error_returns_failure(connector, http):
    """HubSpot 5xx on note creation → success=False, no exception raised."""
    http.post.return_value = _resp(500, {"message": "Internal Server Error"})

    result = await connector.add_note("42", "some note")

    assert result.success is False
    assert result.error_code == "platform_error"


# ── Helper unit tests ──────────────────────────────────────────────────────────

def test_split_name_first_last():
    assert _split_name("Jane Doe") == ("Jane", "Doe")


def test_split_name_single_word():
    assert _split_name("Madonna") == ("Madonna", "")


def test_split_name_multi_word():
    assert _split_name("Mary Jane Watson") == ("Mary", "Jane Watson")


def test_split_name_empty():
    assert _split_name("") == ("", "")


def test_contact_from_hs_builds_full_name():
    record = _hs_record(first="John", last="Smith", email="john@x.com")
    contact = _contact_from_hs(record)
    assert contact.name == "John Smith"
    assert contact.email == "john@x.com"
    assert isinstance(contact.created_at, datetime)


def test_contact_from_hs_missing_lastname_strips_space():
    record = {"id": "1", "properties": {"firstname": "Prince", "email": None, "createdate": ""}}
    contact = _contact_from_hs(record)
    assert contact.name == "Prince"
