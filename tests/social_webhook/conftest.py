"""pytest fixtures for social-webhook tests.

Fixtures
────────
app                 FastAPI test application with mocked state (no live Redis/DB).
async_client        httpx.AsyncClient using ASGITransport.
mock_event_bus      AsyncMock that captures publish() calls.
fake_redis          fakeredis.aioredis.FakeRedis instance (in-memory, no TTL skew).
make_meta_payload   Factory that builds a valid Meta webhook JSON payload.
make_signature      Factory that computes the correct X-Hub-Signature-256 for a payload.
"""

from __future__ import annotations

import hashlib
import hmac
from collections.abc import AsyncGenerator
from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

TEST_SECRET = "test-secret"
TEST_PAGE_ID = "page_111"
TEST_SENDER_ID = "sender_222"


# ── Helpers ───────────────────────────────────────────────────────────────────


def _sign(payload: bytes, secret: str = TEST_SECRET) -> str:
    """Compute X-Hub-Signature-256 header value for *payload*."""
    digest = hmac.new(secret.encode("utf-8"), payload, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def _meta_payload(message_id: str, content: str = "hello") -> dict[str, Any]:
    """Return a minimal Meta webhook payload for one direct message."""
    return {
        "object": "instagram",
        "entry": [
            {
                "id": TEST_PAGE_ID,
                "time": 1_700_000_000,
                "messaging": [
                    {
                        "sender": {"id": TEST_SENDER_ID},
                        "recipient": {"id": TEST_PAGE_ID},
                        "timestamp": 1_700_000_000,
                        "message": {
                            "mid": message_id,
                            "text": content,
                        },
                    }
                ],
            }
        ],
    }


# ── Fixtures ──────────────────────────────────────────────────────────────────


@pytest.fixture()
def mock_event_bus() -> AsyncMock:
    """AsyncMock EventBus that captures publish() calls."""
    bus = AsyncMock()
    bus.publish = AsyncMock(return_value="test-stream-id")
    bus.close = AsyncMock()
    return bus


@pytest_asyncio.fixture()
async def fake_redis():
    """In-memory fakeredis instance — no live Redis required."""
    try:
        import fakeredis.aioredis as fakeredis_async

        client = fakeredis_async.FakeRedis(decode_responses=False)
        yield client
        await client.aclose()
    except ImportError:
        pytest.skip("fakeredis not installed — install fakeredis>=2.23")


@pytest_asyncio.fixture()
async def app(fake_redis, mock_event_bus):
    """FastAPI app with all external dependencies mocked on app.state."""
    # Import the factory so it is not affected by module-level lifespan.
    from services.social_webhook.main import create_app
    from services.social_webhook.settings import Settings

    test_app = create_app()

    # Bypass lifespan — set state directly.
    test_app.state.redis = fake_redis
    test_app.state.event_bus = mock_event_bus
    test_app.state.instagram_app_secret = TEST_SECRET
    test_app.state.meta_webhook_verify_token = "test-verify-token"
    test_app.state.settings = Settings(
        redis_url="redis://localhost:6379/0",
        database_url="sqlite+aiosqlite:///:memory:",
        event_bus_url="redis://localhost:6379/1",
        instagram_app_secret=TEST_SECRET,
        meta_webhook_verify_token="test-verify-token",
    )

    yield test_app


@pytest_asyncio.fixture()
async def async_client(app) -> AsyncGenerator[AsyncClient, None]:
    """httpx AsyncClient backed by the test app via ASGITransport."""
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://testserver",
    ) as client:
        yield client


@pytest.fixture()
def make_meta_payload():
    """Factory: make_meta_payload(message_id, content='hello') → dict."""
    return _meta_payload


@pytest.fixture()
def make_signature():
    """Factory: make_signature(payload_bytes, secret=TEST_SECRET) → header str."""
    return _sign
