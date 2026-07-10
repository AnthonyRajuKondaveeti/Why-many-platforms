"""test_instagram_webhook.py — Integration tests for GET/POST /webhooks/instagram.

All tests use httpx.AsyncClient + ASGITransport (no live network).
fakeredis provides an in-memory Redis for dedup tests.
The EventBus is mocked to capture publish() calls.

Test cases
──────────
1. test_invalid_signature_returns_401   — wrong X-Hub-Signature-256 → 401, no publish
2. test_missing_signature_returns_401   — no signature header → 401, no publish
3. test_valid_dm_published              — valid sig + new DM → 200, publish called once
4. test_duplicate_dm_not_republished    — same mid twice → publish called exactly once
5. test_echo_skipped                    — is_echo=True message → 200, no publish
6. test_comment_published               — comment change event → 200, publish called
7. test_hub_challenge_verify            — GET with correct verify_token → 200, echoes challenge
8. test_hub_challenge_wrong_token       — GET with wrong token → 403
"""

from __future__ import annotations

import hashlib
import hmac
import json
from unittest.mock import AsyncMock

import pytest
from httpx import AsyncClient

pytestmark = pytest.mark.asyncio

_ENDPOINT = "/webhooks/instagram"
_TEST_SECRET = "test-secret"
_TEST_PAGE_ID = "page_111"
_TEST_SENDER_ID = "sender_222"


# ── Helpers ───────────────────────────────────────────────────────────────────


def _sign(payload: bytes, secret: str = _TEST_SECRET) -> str:
    digest = hmac.new(secret.encode(), payload, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def _dm_payload(mid: str, text: str = "hello", is_echo: bool = False) -> dict:
    msg: dict = {"mid": mid, "text": text}
    if is_echo:
        msg["is_echo"] = True
    return {
        "object": "instagram",
        "entry": [
            {
                "id": _TEST_PAGE_ID,
                "time": 1_700_000_000,
                "messaging": [
                    {
                        "sender": {"id": _TEST_SENDER_ID},
                        "recipient": {"id": _TEST_PAGE_ID},
                        "timestamp": 1_700_000_000,
                        "message": msg,
                    }
                ],
            }
        ],
    }


def _comment_payload(comment_id: str, text: str = "nice post") -> dict:
    return {
        "object": "instagram",
        "entry": [
            {
                "id": _TEST_PAGE_ID,
                "time": 1_700_000_000,
                "changes": [
                    {
                        "field": "comments",
                        "value": {
                            "id": comment_id,
                            "message": text,
                            "from": {"id": _TEST_SENDER_ID, "username": "alice"},
                            "post_id": "post_999",
                        },
                    }
                ],
            }
        ],
    }


# ── Test 1: invalid signature → 401 ──────────────────────────────────────────


async def test_invalid_signature_returns_401(
    async_client: AsyncClient,
    mock_event_bus: AsyncMock,
) -> None:
    """Wrong X-Hub-Signature-256 → HTTP 401, EventBus.publish not called."""
    payload = _dm_payload("msg_bad_sig")
    body = json.dumps(payload).encode()

    response = await async_client.post(
        _ENDPOINT,
        content=body,
        headers={
            "Content-Type": "application/json",
            "X-Hub-Signature-256": "sha256=deadbeefdeadbeefdeadbeef",
        },
    )

    assert response.status_code == 401
    mock_event_bus.publish.assert_not_awaited()


# ── Test 2: missing signature → 401 ──────────────────────────────────────────


async def test_missing_signature_returns_401(
    async_client: AsyncClient,
    mock_event_bus: AsyncMock,
) -> None:
    """No X-Hub-Signature-256 header → HTTP 401, EventBus.publish not called."""
    payload = _dm_payload("msg_no_sig")
    body = json.dumps(payload).encode()

    response = await async_client.post(
        _ENDPOINT,
        content=body,
        headers={"Content-Type": "application/json"},
    )

    assert response.status_code == 401
    mock_event_bus.publish.assert_not_awaited()


# ── Test 3: valid DM → publish ────────────────────────────────────────────────


async def test_valid_dm_published(
    async_client: AsyncClient,
    mock_event_bus: AsyncMock,
) -> None:
    """Valid signature + new DM → HTTP 200, EventBus.publish called once."""
    payload = _dm_payload("msg_ig_001")
    body = json.dumps(payload).encode()
    sig = _sign(body)

    response = await async_client.post(
        _ENDPOINT,
        content=body,
        headers={"Content-Type": "application/json", "X-Hub-Signature-256": sig},
    )

    assert response.status_code == 200
    mock_event_bus.publish.assert_awaited_once()

    event = mock_event_bus.publish.call_args.args[1]
    assert event.payload["platform"] == "instagram"
    assert event.payload["message_id"] == "msg_ig_001"
    assert event.payload["message_type"] == "dm"
    assert event.payload["platform_account_id"] == _TEST_PAGE_ID


# ── Test 4: duplicate DM → publish once ──────────────────────────────────────


async def test_duplicate_dm_not_republished(
    async_client: AsyncClient,
    mock_event_bus: AsyncMock,
) -> None:
    """Same mid sent twice → publish called exactly once; both requests return 200."""
    payload = _dm_payload("msg_ig_dup")
    body = json.dumps(payload).encode()
    sig = _sign(body)
    headers = {"Content-Type": "application/json", "X-Hub-Signature-256": sig}

    resp1 = await async_client.post(_ENDPOINT, content=body, headers=headers)
    resp2 = await async_client.post(_ENDPOINT, content=body, headers=headers)

    assert resp1.status_code == 200
    assert resp2.status_code == 200
    assert mock_event_bus.publish.await_count == 1


# ── Test 5: is_echo=True → skip ──────────────────────────────────────────────


async def test_echo_skipped(
    async_client: AsyncClient,
    mock_event_bus: AsyncMock,
) -> None:
    """Message with is_echo=True is silently discarded; no publish, returns 200."""
    payload = _dm_payload("msg_echo_001", is_echo=True)
    body = json.dumps(payload).encode()
    sig = _sign(body)

    response = await async_client.post(
        _ENDPOINT,
        content=body,
        headers={"Content-Type": "application/json", "X-Hub-Signature-256": sig},
    )

    assert response.status_code == 200
    mock_event_bus.publish.assert_not_awaited()


# ── Test 6: comment change event → publish ───────────────────────────────────


async def test_comment_published(
    async_client: AsyncClient,
    mock_event_bus: AsyncMock,
) -> None:
    """Valid comment change event → HTTP 200, publish called with message_type=comment."""
    payload = _comment_payload("comment_abc_001")
    body = json.dumps(payload).encode()
    sig = _sign(body)

    response = await async_client.post(
        _ENDPOINT,
        content=body,
        headers={"Content-Type": "application/json", "X-Hub-Signature-256": sig},
    )

    assert response.status_code == 200
    mock_event_bus.publish.assert_awaited_once()

    event = mock_event_bus.publish.call_args.args[1]
    assert event.payload["message_type"] == "comment"
    assert event.payload["message_id"] == "comment_abc_001"


# ── Test 7: hub.challenge GET — correct token ─────────────────────────────────


async def test_hub_challenge_verify(async_client: AsyncClient) -> None:
    """GET with correct hub.verify_token → 200, body = hub.challenge."""
    response = await async_client.get(
        _ENDPOINT,
        params={
            "hub.mode": "subscribe",
            "hub.verify_token": "test-verify-token",
            "hub.challenge": "1234567890",
        },
    )

    assert response.status_code == 200
    assert response.text == "1234567890"


# ── Test 8: hub.challenge GET — wrong token ───────────────────────────────────


async def test_hub_challenge_wrong_token(async_client: AsyncClient) -> None:
    """GET with wrong hub.verify_token → 403."""
    response = await async_client.get(
        _ENDPOINT,
        params={
            "hub.mode": "subscribe",
            "hub.verify_token": "wrong-token",
            "hub.challenge": "1234567890",
        },
    )

    assert response.status_code == 403
