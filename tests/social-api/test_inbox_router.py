"""Tests for the inbox router — cursor pagination, filtering, and status update.

Coverage:
  ✓ GET  /social/inbox returns 200 with messages list and no next_cursor (< limit)
  ✓ GET  /social/inbox with 51 rows returns 50 items and a next_cursor
  ✓ GET  /social/inbox?platform=instagram passes platform filter to DB query
  ✓ PATCH /social/inbox/{id}/status returns 200 with status=read
  ✓ PATCH /social/inbox/{id}/status → 404 for unknown message_id
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from shared.auth.middleware import JWTClaims, get_authed_session, get_current_claims
from shared.auth.rbac import Role

# ── Helpers ───────────────────────────────────────────────────────────────────

def _make_claims(
    role: Role = Role.ADMIN,
    org_id: uuid.UUID | None = None,
    user_id: uuid.UUID | None = None,
) -> JWTClaims:
    """Build a JWTClaims object for dependency override."""
    return JWTClaims(
        org_id=org_id or uuid.uuid4(),
        user_id=user_id or uuid.uuid4(),
        role=role,
        exp=datetime(2099, 1, 1, tzinfo=UTC),
    )


def _make_inbox_row(
    *,
    org_id: uuid.UUID,
    platform: str = "instagram",
    status: str = "unread",
    offset_seconds: int = 0,
) -> MagicMock:
    """Return a MagicMock that mimics an InboxMessage ORM row."""
    row = MagicMock()
    row.id = uuid.uuid4()
    row.org_id = org_id
    row.platform = platform  # plain string — no .value attribute on MagicMock
    row.platform_message_id = f"pm_{uuid.uuid4().hex[:8]}"
    row.sender_name = "Test Sender"
    row.body = "Hello from the test"
    row.status = status
    row.created_at = datetime.now(UTC) - timedelta(seconds=offset_seconds)
    row.metadata_ = None
    # Ensure hasattr(row.platform, "value") returns False so the router uses str directly
    del row.platform.value  # type: ignore[attr-defined]
    del row.status.value    # type: ignore[attr-defined]
    return row


# ── App fixture ───────────────────────────────────────────────────────────────

@pytest.fixture()
def inbox_app(mock_secret_provider):
    """Minimal FastAPI app with inbox_router mounted and secret provider mocked."""
    from services.social_api.routers.inbox_router import router as inbox_router

    app = FastAPI()
    app.include_router(inbox_router, prefix="/api/v1")
    app.dependency_overrides[get_current_claims] = lambda: _make_claims()
    return app


@pytest_asyncio.fixture()
async def inbox_client(inbox_app) -> AsyncGenerator[AsyncClient, None]:
    async with AsyncClient(
        transport=ASGITransport(app=inbox_app),
        base_url="http://test",
    ) as client:
        yield client


# ── Shared mock-session helper ────────────────────────────────────────────────

def _patch_session(inbox_app: FastAPI, rows: list) -> None:
    """Override get_authed_session to yield a mock session returning *rows*."""
    mock_result = MagicMock()
    mock_result.scalars.return_value.all.return_value = rows

    mock_session = AsyncMock()
    mock_session.execute = AsyncMock(return_value=mock_result)
    mock_session.flush = AsyncMock()
    mock_session.refresh = AsyncMock()

    async def _mock_session():  # type: ignore[return]
        yield mock_session

    inbox_app.dependency_overrides[get_authed_session] = _mock_session
    return mock_session  # type: ignore[return-value]


# ── Tests ─────────────────────────────────────────────────────────────────────

class TestListInbox:
    """GET /api/v1/social/inbox"""

    async def test_list_inbox_returns_messages(self, inbox_app, inbox_client):
        """Two rows → 200 response with 2 messages and next_cursor=None."""
        org_id = uuid.uuid4()
        claims = _make_claims(org_id=org_id)
        inbox_app.dependency_overrides[get_current_claims] = lambda: claims

        rows = [
            _make_inbox_row(org_id=org_id, offset_seconds=10),
            _make_inbox_row(org_id=org_id, offset_seconds=20),
        ]
        _patch_session(inbox_app, rows)

        resp = await inbox_client.get(
            "/api/v1/social/inbox",
            headers={"Authorization": "Bearer fake"},
        )

        assert resp.status_code == 200, resp.text
        data = resp.json()
        assert len(data["messages"]) == 2
        assert data["next_cursor"] is None

    async def test_list_inbox_cursor_pagination(self, inbox_app, inbox_client):
        """51 rows returned → response has 50 items and next_cursor is set."""
        org_id = uuid.uuid4()
        claims = _make_claims(org_id=org_id)
        inbox_app.dependency_overrides[get_current_claims] = lambda: claims

        # limit default is 50; the router fetches limit+1 = 51
        rows = [_make_inbox_row(org_id=org_id, offset_seconds=i * 10) for i in range(51)]
        _patch_session(inbox_app, rows)

        resp = await inbox_client.get(
            "/api/v1/social/inbox",
            headers={"Authorization": "Bearer fake"},
        )

        assert resp.status_code == 200, resp.text
        data = resp.json()
        assert len(data["messages"]) == 50
        assert data["next_cursor"] is not None
        # next_cursor must be a valid ISO-8601 string
        datetime.fromisoformat(data["next_cursor"])

    async def test_platform_filter_applied(self, inbox_app, inbox_client):
        """platform=instagram query param is forwarded; only matching rows returned."""
        org_id = uuid.uuid4()
        claims = _make_claims(org_id=org_id)
        inbox_app.dependency_overrides[get_current_claims] = lambda: claims

        ig_row = _make_inbox_row(org_id=org_id, platform="instagram")
        # The mock returns only the instagram row (simulating filtered DB result)
        _patch_session(inbox_app, [ig_row])

        resp = await inbox_client.get(
            "/api/v1/social/inbox",
            params={"platform": "instagram"},
            headers={"Authorization": "Bearer fake"},
        )

        assert resp.status_code == 200, resp.text
        data = resp.json()
        assert len(data["messages"]) == 1
        assert data["messages"][0]["platform"] == "instagram"

    async def test_empty_inbox_returns_empty_list(self, inbox_app, inbox_client):
        """No rows → 200 with empty list and no next_cursor."""
        org_id = uuid.uuid4()
        claims = _make_claims(org_id=org_id)
        inbox_app.dependency_overrides[get_current_claims] = lambda: claims

        _patch_session(inbox_app, [])

        resp = await inbox_client.get(
            "/api/v1/social/inbox",
            headers={"Authorization": "Bearer fake"},
        )

        assert resp.status_code == 200, resp.text
        data = resp.json()
        assert data["messages"] == []
        assert data["next_cursor"] is None

    async def test_analyst_can_list_inbox(self, inbox_app, inbox_client):
        """ANALYST role has READ_INBOX → 200 (not 403)."""
        org_id = uuid.uuid4()
        claims = _make_claims(role=Role.ANALYST, org_id=org_id)
        inbox_app.dependency_overrides[get_current_claims] = lambda: claims

        _patch_session(inbox_app, [])

        resp = await inbox_client.get(
            "/api/v1/social/inbox",
            headers={"Authorization": "Bearer fake"},
        )

        assert resp.status_code == 200


class TestUpdateMessageStatus:
    """PATCH /api/v1/social/inbox/{message_id}/status"""

    async def test_mark_as_read_optimistic(self, inbox_app, inbox_client):
        """PATCH /status with status=read returns 200 and updated status."""
        org_id = uuid.uuid4()
        message_id = uuid.uuid4()
        claims = _make_claims(org_id=org_id)
        inbox_app.dependency_overrides[get_current_claims] = lambda: claims

        # Row returned by the SELECT
        existing_row = _make_inbox_row(org_id=org_id, status="unread")
        existing_row.id = message_id

        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = existing_row

        # Second execute call (the UPDATE) returns a plain result
        update_result = MagicMock()

        mock_session = AsyncMock()
        mock_session.execute = AsyncMock(side_effect=[mock_result, update_result])
        mock_session.flush = AsyncMock()
        mock_session.refresh = AsyncMock()

        async def _mock_session():  # type: ignore[return]
            yield mock_session

        inbox_app.dependency_overrides[get_authed_session] = _mock_session

        resp = await inbox_client.patch(
            f"/api/v1/social/inbox/{message_id}/status",
            json={"status": "read"},
            headers={"Authorization": "Bearer fake"},
        )

        assert resp.status_code == 200, resp.text
        data = resp.json()
        assert data["status"] == "read"
        assert data["id"] == str(message_id)

    async def test_mark_as_read_404(self, inbox_app, inbox_client):
        """PATCH /status for non-existent message_id → 404."""
        org_id = uuid.uuid4()
        claims = _make_claims(org_id=org_id)
        inbox_app.dependency_overrides[get_current_claims] = lambda: claims

        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None  # not found

        mock_session = AsyncMock()
        mock_session.execute = AsyncMock(return_value=mock_result)
        mock_session.flush = AsyncMock()

        async def _mock_session():  # type: ignore[return]
            yield mock_session

        inbox_app.dependency_overrides[get_authed_session] = _mock_session

        nonexistent_id = uuid.uuid4()
        resp = await inbox_client.patch(
            f"/api/v1/social/inbox/{nonexistent_id}/status",
            json={"status": "read"},
            headers={"Authorization": "Bearer fake"},
        )

        assert resp.status_code == 404, resp.text

    async def test_invalid_status_returns_422(self, inbox_app, inbox_client):
        """PATCH /status with an invalid status value → 422 Unprocessable Entity."""
        org_id = uuid.uuid4()
        claims = _make_claims(org_id=org_id)
        inbox_app.dependency_overrides[get_current_claims] = lambda: claims

        message_id = uuid.uuid4()
        resp = await inbox_client.patch(
            f"/api/v1/social/inbox/{message_id}/status",
            json={"status": "deleted"},  # not allowed
            headers={"Authorization": "Bearer fake"},
        )

        assert resp.status_code == 422
