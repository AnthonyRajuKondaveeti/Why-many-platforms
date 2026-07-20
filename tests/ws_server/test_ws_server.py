"""Tests for ws-server — Socket.IO auth, inbox replay, and EventBus consumer."""
from __future__ import annotations

import asyncio
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import UUID, uuid4

import pytest

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def mock_sio() -> AsyncMock:
    sio = AsyncMock()
    sio.enter_room = AsyncMock()
    sio.save_session = AsyncMock()
    sio.get_session = AsyncMock()
    sio.emit = AsyncMock()
    sio.event = MagicMock(side_effect=lambda ns=None, **kw: lambda fn: fn)
    sio.on = MagicMock(side_effect=lambda *a, **kw: lambda fn: fn)
    return sio


@pytest.fixture
def sample_org_id() -> str:
    return str(uuid4())


@pytest.fixture
def sample_claims(sample_org_id: str) -> MagicMock:
    from shared.auth.rbac import Role

    claims = MagicMock()
    claims.org_id = UUID(sample_org_id)
    claims.user_id = uuid4()
    claims.role = Role.AGENT
    return claims


# ---------------------------------------------------------------------------
# 0. test_validate_token_end_to_end_with_real_rs256_jwt
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_validate_token_end_to_end_with_real_rs256_jwt(
    make_jwt, make_org_id, make_user_id, mock_secret_provider
) -> None:
    """
    _validate_token() now delegates to pycore_commons.auth.jwt.decode_token
    (RBAC-unification migration) instead of a hand-rolled PyJWT call. Every
    other test in this file mocks _validate_token() away entirely, so none
    of them actually exercise the new SDK integration end-to-end. This test
    uses the real conftest fixtures (a genuine signed RS256 JWT + a
    SecretProvider serving the matching public key) to prove the full path:
    real signature verification, real claim extraction, and specifically
    that the RAW `role` claim is used (not the SDK's canonicalized
    org_role, which would corrupt this service's owner/admin/agent/analyst
    vocabulary — see shared/auth/middleware.py's docstring).
    """
    from services.ws_server.handlers.auth import _validate_token

    org_id = make_org_id("acme")
    user_id = make_user_id("alice")
    token = make_jwt(org_id=org_id, user_id=user_id, role="owner")

    with patch(
        "services.ws_server.handlers.auth.get_secret_provider",
        return_value=mock_secret_provider,
    ):
        claims = await _validate_token(token)

    from shared.auth.rbac import Role

    assert claims.org_id == org_id
    assert claims.user_id == user_id
    assert claims.role == Role.OWNER


@pytest.mark.asyncio
async def test_validate_token_rejects_wrong_signature(
    make_jwt, make_org_id, make_user_id, mock_secret_provider
) -> None:
    """A token signed with a key OTHER than the one the SecretProvider
    serves must be rejected — proves the SDK integration still verifies
    the signature, not just parses the payload."""
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    from services.ws_server.handlers.auth import _validate_token

    other_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    other_pem = other_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode()

    import time as _time

    import jwt as pyjwt

    now = int(_time.time())
    bad_token = pyjwt.encode(
        {
            "org_id": str(make_org_id("acme")),
            "user_id": str(make_user_id("alice")),
            "role": "owner",
            "iat": now,
            "exp": now + 3600,
        },
        other_pem,
        algorithm="RS256",
    )

    with patch(
        "services.ws_server.handlers.auth.get_secret_provider",
        return_value=mock_secret_provider,
    ):
        with pytest.raises(Exception):
            await _validate_token(bad_token)


# ---------------------------------------------------------------------------
# 1. test_valid_jwt_connect
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_valid_jwt_connect(mock_sio: AsyncMock, sample_claims: MagicMock) -> None:
    """Valid JWT → enter_room called, session saved, metric incremented."""
    from services.ws_server.handlers.auth import register_auth_handlers

    # Capture the connect handler when sio.event() is called.
    connect_fn: Any = None

    def capture_event(namespace: str | None = None, **kw: Any):  # type: ignore[return]
        def decorator(fn: Any) -> Any:
            nonlocal connect_fn
            if fn.__name__ == "connect":
                connect_fn = fn
            return fn

        return decorator

    mock_sio.event = MagicMock(side_effect=capture_event)

    with (
        patch(
            "services.ws_server.handlers.auth._validate_token",
            new=AsyncMock(return_value=sample_claims),
        ),
        patch(
            "services.ws_server.handlers.auth.WS_CONNECTED_SESSIONS"
        ) as mock_gauge,
    ):
        register_auth_handlers(mock_sio)
        assert connect_fn is not None, "connect handler was not registered"

        org_id = str(sample_claims.org_id)
        await connect_fn(
            "sid-123",
            {},
            auth={"token": "valid.jwt.token"},
        )

    mock_sio.enter_room.assert_awaited_once_with(
        "sid-123", f"org:{org_id}", namespace="/inbox"
    )
    mock_sio.save_session.assert_awaited_once_with(
        "sid-123", {"org_id": org_id}, namespace="/inbox"
    )
    mock_gauge.labels(org_id=org_id).inc.assert_called_once()


# ---------------------------------------------------------------------------
# 2. test_expired_jwt_raises_connection_refused
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_expired_jwt_raises_connection_refused(mock_sio: AsyncMock) -> None:
    """Expired/invalid JWT → ConnectionRefusedError raised."""
    from services.ws_server.handlers.auth import register_auth_handlers

    connect_fn: Any = None

    def capture_event(namespace: str | None = None, **kw: Any):  # type: ignore[return]
        def decorator(fn: Any) -> Any:
            nonlocal connect_fn
            if fn.__name__ == "connect":
                connect_fn = fn
            return fn

        return decorator

    mock_sio.event = MagicMock(side_effect=capture_event)

    with patch(
        "services.ws_server.handlers.auth._validate_token",
        new=AsyncMock(side_effect=Exception("Token expired")),
    ):
        register_auth_handlers(mock_sio)
        assert connect_fn is not None

        with pytest.raises(ConnectionRefusedError):
            await connect_fn("sid-bad", {}, auth={"token": "expired.jwt"})


# ---------------------------------------------------------------------------
# 3. test_no_token_raises_connection_refused
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_no_token_raises_connection_refused(mock_sio: AsyncMock) -> None:
    """No token in auth or headers → ConnectionRefusedError."""
    from services.ws_server.handlers.auth import register_auth_handlers

    connect_fn: Any = None

    def capture_event(namespace: str | None = None, **kw: Any):  # type: ignore[return]
        def decorator(fn: Any) -> Any:
            nonlocal connect_fn
            if fn.__name__ == "connect":
                connect_fn = fn
            return fn

        return decorator

    mock_sio.event = MagicMock(side_effect=capture_event)

    register_auth_handlers(mock_sio)
    assert connect_fn is not None

    with pytest.raises(ConnectionRefusedError):
        await connect_fn("sid-noauth", {}, auth=None)


# ---------------------------------------------------------------------------
# 4. test_disconnect_decrements_metric
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_disconnect_decrements_metric(
    mock_sio: AsyncMock, sample_org_id: str
) -> None:
    """Disconnect → metric decremented."""
    from services.ws_server.handlers.auth import register_auth_handlers

    disconnect_fn: Any = None

    def capture_event(namespace: str | None = None, **kw: Any):  # type: ignore[return]
        def decorator(fn: Any) -> Any:
            nonlocal disconnect_fn
            if fn.__name__ == "disconnect":
                disconnect_fn = fn
            return fn

        return decorator

    mock_sio.event = MagicMock(side_effect=capture_event)
    mock_sio.get_session = AsyncMock(return_value={"org_id": sample_org_id})

    with patch(
        "services.ws_server.handlers.auth.WS_CONNECTED_SESSIONS"
    ) as mock_gauge:
        register_auth_handlers(mock_sio)
        assert disconnect_fn is not None

        await disconnect_fn("sid-dc")

    mock_gauge.labels(org_id=sample_org_id).dec.assert_called_once()


# ---------------------------------------------------------------------------
# 5. test_inbox_consumer_emits_to_org_room
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_inbox_consumer_emits_to_org_room(mock_sio: AsyncMock) -> None:
    """Consumer receives one event for org=abc → sio.emit called with room=org:abc."""
    from services.ws_server.consumers.inbox_consumer import run_inbox_consumer

    org_id = str(uuid4())

    # Build a PycoreEvent-like mock
    event = MagicMock()
    event.event_id = str(uuid4())
    event.org_id = org_id
    event.payload = {"org_id": org_id, "body": "hello", "platform": "instagram"}

    async def fake_subscribe(
        topics: list[str],
        group: str,
        consumer_name: str,
        handler: Any,
        **kw: Any,
    ) -> None:
        await handler(event)
        raise asyncio.CancelledError  # stop the loop

    mock_event_bus = AsyncMock()
    mock_event_bus.subscribe = fake_subscribe

    with patch(
        "services.ws_server.consumers.inbox_consumer.WS_MESSAGES_PUSHED_TOTAL"
    ) as mock_counter:
        with pytest.raises(asyncio.CancelledError):
            await run_inbox_consumer(
                sio=mock_sio,
                event_bus=mock_event_bus,
                node_id="test01",
            )

    mock_sio.emit.assert_awaited_once_with(
        "new_message",
        pytest.approx({"org_id": org_id, "body": "hello", "platform": "instagram"}),
        room=f"org:{org_id}",
        namespace="/inbox",
    )
    mock_counter.labels(org_id=org_id, event_type="new_message").inc.assert_called_once()


# ---------------------------------------------------------------------------
# 6. test_inbox_consumer_no_cross_org_leak
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_inbox_consumer_no_cross_org_leak(mock_sio: AsyncMock) -> None:
    """Event for org_a → emit called only with room=org:<org_a>, not org_b."""
    from services.ws_server.consumers.inbox_consumer import run_inbox_consumer

    org_a = str(uuid4())
    org_b = str(uuid4())

    event = MagicMock()
    event.event_id = str(uuid4())
    event.org_id = org_a
    event.payload = {"org_id": org_a, "body": "msg-for-a"}

    async def fake_subscribe(
        topics: list[str],
        group: str,
        consumer_name: str,
        handler: Any,
        **kw: Any,
    ) -> None:
        await handler(event)
        raise asyncio.CancelledError

    mock_event_bus = AsyncMock()
    mock_event_bus.subscribe = fake_subscribe

    with patch("services.ws_server.consumers.inbox_consumer.WS_MESSAGES_PUSHED_TOTAL"):
        with pytest.raises(asyncio.CancelledError):
            await run_inbox_consumer(
                sio=mock_sio,
                event_bus=mock_event_bus,
                node_id="test01",
            )

    # Verify the emit was called with org_a's room
    assert mock_sio.emit.await_count == 1
    call_kwargs = mock_sio.emit.call_args
    assert call_kwargs.kwargs.get("room") == f"org:{org_a}"
    assert call_kwargs.kwargs.get("room") != f"org:{org_b}"


# ---------------------------------------------------------------------------
# 7. test_two_clients_same_org_both_receive
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_two_clients_same_org_both_receive(mock_sio: AsyncMock) -> None:
    """Room-based emit delivers to the whole org room (not per-sid).

    With the Redis adapter, sio.emit(room=...) delivers to ALL sids in that
    room across all nodes. We verify the emit is called with the room key,
    not with per-sid targeting — the adapter handles delivery to individual
    connections transparently.
    """
    from services.ws_server.consumers.inbox_consumer import run_inbox_consumer

    org_id = str(uuid4())
    room = f"org:{org_id}"

    event = MagicMock()
    event.event_id = str(uuid4())
    event.org_id = org_id
    event.payload = {"org_id": org_id, "body": "broadcast-msg"}

    async def fake_subscribe(
        topics: list[str],
        group: str,
        consumer_name: str,
        handler: Any,
        **kw: Any,
    ) -> None:
        await handler(event)
        raise asyncio.CancelledError

    mock_event_bus = AsyncMock()
    mock_event_bus.subscribe = fake_subscribe

    with patch("services.ws_server.consumers.inbox_consumer.WS_MESSAGES_PUSHED_TOTAL"):
        with pytest.raises(asyncio.CancelledError):
            await run_inbox_consumer(
                sio=mock_sio,
                event_bus=mock_event_bus,
                node_id="test01",
            )

    # The emit must target the org room, not an individual sid.
    call_kwargs = mock_sio.emit.call_args
    assert call_kwargs.kwargs.get("room") == room
    assert "to" not in call_kwargs.kwargs  # room= not to= means broadcast to room


# ---------------------------------------------------------------------------
# 8. test_emit_failure_does_not_ack
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_emit_failure_does_not_ack(mock_sio: AsyncMock) -> None:
    """sio.emit raises → handler raises → EventBus does NOT ack (no ack call)."""
    from services.ws_server.consumers.inbox_consumer import run_inbox_consumer

    org_id = str(uuid4())

    event = MagicMock()
    event.event_id = str(uuid4())
    event.org_id = org_id
    event.payload = {"org_id": org_id, "body": "fail-msg"}

    ack_called = False

    async def fake_subscribe(
        topics: list[str],
        group: str,
        consumer_name: str,
        handler: Any,
        **kw: Any,
    ) -> None:
        nonlocal ack_called
        # The subscribe impl inside RedisStreamsEventBus acks only on handler success.
        # We replicate this contract: if handler raises, ack is not called.
        try:
            await handler(event)
            ack_called = True  # would be set if no exception
        except Exception:
            pass  # do NOT ack — simulates the real EventBus behaviour
        raise asyncio.CancelledError

    mock_sio.emit = AsyncMock(side_effect=RuntimeError("connection reset"))
    mock_event_bus = AsyncMock()
    mock_event_bus.subscribe = fake_subscribe

    with patch("services.ws_server.consumers.inbox_consumer.WS_MESSAGES_PUSHED_TOTAL"):
        with pytest.raises(asyncio.CancelledError):
            await run_inbox_consumer(
                sio=mock_sio,
                event_bus=mock_event_bus,
                node_id="test01",
            )

    # Handler raised, so ack was never reached.
    assert not ack_called, "ack should NOT be called when sio.emit raises"


# ---------------------------------------------------------------------------
# 9. test_reconnect_replay_emits_missed_messages
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_reconnect_replay_emits_missed_messages(mock_sio: AsyncMock) -> None:
    """Client sends reconnect_replay → 3 missed messages emitted to that sid only."""
    from services.ws_server.handlers.inbox import register_inbox_handlers

    replay_fn: Any = None

    def capture_on(event_name: str, namespace: str | None = None, **kw: Any):  # type: ignore[return]
        def decorator(fn: Any) -> Any:
            nonlocal replay_fn
            if event_name == "reconnect_replay":
                replay_fn = fn
            return fn

        return decorator

    mock_sio.on = MagicMock(side_effect=capture_on)
    org_id = str(uuid4())
    mock_sio.get_session = AsyncMock(return_value={"org_id": org_id})

    # Build 3 fake DB row objects
    rows = []
    for i in range(3):
        row = MagicMock()
        row.platform_message_id = f"msg-{i}"
        row.platform = "instagram"
        row.sender_name = f"Sender {i}"
        row.body = f"Body {i}"
        row.metadata = {}
        rows.append(row)

    mock_result = MagicMock()
    mock_result.fetchall.return_value = rows

    mock_db = AsyncMock()
    mock_db.execute = AsyncMock(return_value=mock_result)
    mock_db.__aenter__ = AsyncMock(return_value=mock_db)
    mock_db.__aexit__ = AsyncMock(return_value=None)

    with (
        patch("services.ws_server.handlers.inbox.get_async_session", return_value=mock_db),
        patch("services.ws_server.handlers.inbox.set_rls_context", new=AsyncMock()),
        patch("services.ws_server.handlers.inbox.WS_MESSAGES_PUSHED_TOTAL") as mock_counter,
    ):
        register_inbox_handlers(mock_sio)
        assert replay_fn is not None, "reconnect_replay handler was not registered"

        await replay_fn("sid-replay", {"last_seen_at": "2026-01-01T00:00:00Z"})

    assert mock_sio.emit.await_count == 3
    for i, call in enumerate(mock_sio.emit.call_args_list):
        assert call.args[0] == "new_message"
        assert call.kwargs.get("to") == "sid-replay"
        assert call.kwargs.get("namespace") == "/inbox"
        assert call.args[1]["message_id"] == f"msg-{i}"

    assert mock_counter.labels(org_id=org_id, event_type="replay").inc.call_count == 3


# ---------------------------------------------------------------------------
# 10. test_consumer_cancelled_cleanly
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_consumer_cancelled_cleanly(mock_sio: AsyncMock) -> None:
    """Cancel the consumer task → CancelledError does not leak to the test."""
    from services.ws_server.consumers.inbox_consumer import run_inbox_consumer

    async def blocking_subscribe(
        topics: list[str],
        group: str,
        consumer_name: str,
        handler: Any,
        **kw: Any,
    ) -> None:
        # Simulate the blocking subscribe loop — sleeps until cancelled.
        await asyncio.sleep(3600)

    mock_event_bus = AsyncMock()
    mock_event_bus.subscribe = blocking_subscribe

    task = asyncio.create_task(
        run_inbox_consumer(
            sio=mock_sio,
            event_bus=mock_event_bus,
            node_id="test01",
        )
    )

    # Give the task a moment to start.
    await asyncio.sleep(0)

    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass  # expected — the test passes if we reach here without crashing

    assert task.done(), "Task should be done after cancel"
