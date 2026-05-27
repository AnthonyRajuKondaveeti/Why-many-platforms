"""test_meta_webhook.py — Integration tests for POST /webhooks/meta.

All tests use httpx.AsyncClient + ASGITransport (no live network).
fakeredis provides an in-memory Redis for dedup tests.
The EventBus is mocked to capture publish() calls.

Test cases
──────────
1. test_valid_hmac_new_message         — happy path, EventBus.publish called once
2. test_valid_hmac_duplicate_message   — second identical request deduped (publish once)
3. test_invalid_hmac                   — wrong signature → 403, no publish
4. test_redis_unavailable_fallback     — Redis raises ConnectionError → webhook_buffer, 200
5. test_race_condition_dedup           — 1000 concurrent requests → publish called exactly once
6. test_response_time                  — 1000 requests complete under 200ms total
"""

from __future__ import annotations

import asyncio
import json
import time
from unittest.mock import AsyncMock, patch

import pytest
from httpx import ASGITransport, AsyncClient

pytestmark = pytest.mark.asyncio

_ENDPOINT = "/webhooks/meta"


# ── helpers ───────────────────────────────────────────────────────────────────


def _post_kwargs(payload: dict, signature: str) -> dict:
    """Build kwargs for client.post()."""
    body = json.dumps(payload).encode()
    return {
        "url": _ENDPOINT,
        "content": body,
        "headers": {
            "Content-Type": "application/json",
            "X-Hub-Signature-256": signature,
        },
    }


# ── Test 1: valid HMAC, new message ──────────────────────────────────────────


async def test_valid_hmac_new_message(
    async_client: AsyncClient,
    mock_event_bus: AsyncMock,
    make_meta_payload,
    make_signature,
) -> None:
    """Valid signature + new message_id → publish called once, HTTP 200."""
    payload = make_meta_payload("msg_001")
    body = json.dumps(payload).encode()
    sig = make_signature(body)

    response = await async_client.post(
        _ENDPOINT,
        content=body,
        headers={"Content-Type": "application/json", "X-Hub-Signature-256": sig},
    )

    assert response.status_code == 200
    mock_event_bus.publish.assert_awaited_once()

    call_args = mock_event_bus.publish.call_args
    topic = call_args.args[0]
    event = call_args.args[1]
    assert topic == "social.inbox.message_received"
    assert event.payload["message_id"] == "msg_001"
    assert event.payload["platform"] == "instagram"


# ── Test 2: duplicate message ─────────────────────────────────────────────────


async def test_valid_hmac_duplicate_message(
    async_client: AsyncClient,
    mock_event_bus: AsyncMock,
    make_meta_payload,
    make_signature,
) -> None:
    """Same message_id sent twice → publish called exactly once, both return 200."""
    payload = make_meta_payload("msg_dup_001")
    body = json.dumps(payload).encode()
    sig = make_signature(body)

    resp1 = await async_client.post(
        _ENDPOINT,
        content=body,
        headers={"Content-Type": "application/json", "X-Hub-Signature-256": sig},
    )
    resp2 = await async_client.post(
        _ENDPOINT,
        content=body,
        headers={"Content-Type": "application/json", "X-Hub-Signature-256": sig},
    )

    assert resp1.status_code == 200
    assert resp2.status_code == 200
    # publish should only be called for the first delivery
    assert mock_event_bus.publish.await_count == 1


# ── Test 3: invalid HMAC ──────────────────────────────────────────────────────


async def test_invalid_hmac(
    async_client: AsyncClient,
    mock_event_bus: AsyncMock,
    make_meta_payload,
) -> None:
    """Wrong signature → HTTP 403, EventBus.publish not called."""
    payload = make_meta_payload("msg_bad_sig")
    body = json.dumps(payload).encode()

    response = await async_client.post(
        _ENDPOINT,
        content=body,
        headers={
            "Content-Type": "application/json",
            "X-Hub-Signature-256": "sha256=deadbeefdeadbeef",
        },
    )

    assert response.status_code == 403
    mock_event_bus.publish.assert_not_awaited()


# ── Test 4: Redis unavailable → webhook_buffer fallback ───────────────────────


async def test_redis_unavailable_fallback(
    app,
    mock_event_bus: AsyncMock,
    make_meta_payload,
    make_signature,
) -> None:
    """Redis ConnectionError → webhook_buffer write attempted, HTTP 200 returned."""
    import redis.asyncio as aioredis

    # Replace the real fake_redis with one that raises on set()
    broken_redis = AsyncMock()
    broken_redis.ping = AsyncMock(return_value=True)
    broken_redis.set = AsyncMock(side_effect=aioredis.ConnectionError("Redis down"))

    app.state.redis = broken_redis

    payload = make_meta_payload("msg_redis_down")
    body = json.dumps(payload).encode()
    sig = make_signature(body)

    # Patch _write_to_buffer so we don't need a real DB.
    buffer_writes: list[dict] = []

    async def _fake_write_to_buffer(session, platform, raw_payload):
        buffer_writes.append({"platform": platform, "payload": raw_payload})

    with patch(
        "services.social_webhook.routers.meta._write_to_buffer",
        side_effect=_fake_write_to_buffer,
    ):
        async with AsyncClient(
            transport=ASGITransport(app=app),
            base_url="http://testserver",
        ) as client:
            response = await client.post(
                _ENDPOINT,
                content=body,
                headers={"Content-Type": "application/json", "X-Hub-Signature-256": sig},
            )

    assert response.status_code == 200
    assert len(buffer_writes) == 1
    assert buffer_writes[0]["platform"] == "instagram"
    mock_event_bus.publish.assert_not_awaited()


# ── Test 5: race condition dedup ──────────────────────────────────────────────


async def test_race_condition_dedup(
    app,
    mock_event_bus: AsyncMock,
    make_meta_payload,
    make_signature,
) -> None:
    """1000 concurrent requests with the same message_id → publish called exactly once."""
    payload = make_meta_payload("msg_race_001")
    body = json.dumps(payload).encode()
    sig = make_signature(body)

    headers = {"Content-Type": "application/json", "X-Hub-Signature-256": sig}

    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://testserver",
    ) as client:

        async def _send() -> int:
            resp = await client.post(_ENDPOINT, content=body, headers=headers)
            return resp.status_code

        results = await asyncio.gather(*[_send() for _ in range(1000)])

    assert all(s == 200 for s in results), "All responses must be HTTP 200"
    assert mock_event_bus.publish.await_count == 1, (
        f"publish must be called exactly once, got {mock_event_bus.publish.await_count}"
    )


# ── Test 6: response time ─────────────────────────────────────────────────────


async def test_response_time(
    app,
    mock_event_bus: AsyncMock,
    make_meta_payload,
    make_signature,
) -> None:
    """1000 requests must all complete under 200ms total wall-clock time."""
    payloads_and_sigs = []
    for i in range(1000):
        p = make_meta_payload(f"msg_perf_{i:04d}")
        b = json.dumps(p).encode()
        s = make_signature(b)
        payloads_and_sigs.append((b, s))

    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://testserver",
    ) as client:

        async def _send(body: bytes, sig: str) -> int:
            resp = await client.post(
                _ENDPOINT,
                content=body,
                headers={"Content-Type": "application/json", "X-Hub-Signature-256": sig},
            )
            return resp.status_code

        start = time.perf_counter()
        results = await asyncio.gather(
            *[_send(b, s) for b, s in payloads_and_sigs]
        )
        elapsed_ms = (time.perf_counter() - start) * 1000

    assert all(s == 200 for s in results), "All responses must be HTTP 200"
    assert elapsed_ms < 200, (
        f"1000 requests took {elapsed_ms:.1f}ms — must be under 200ms"
    )
