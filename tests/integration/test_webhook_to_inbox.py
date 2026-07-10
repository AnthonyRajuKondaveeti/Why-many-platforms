"""test_webhook_to_inbox.py — End-to-end integration test for the inbound
message flow (webhook -> dedup -> EventBus -> Celery task -> DB -> ws fanout
-> API read).

WRITTEN FOR THE INBOUND-MESSAGE-FLOW AUDIT (2026-07-06). Before this change,
this file was a one-line docstring stub with zero tests, despite being the
canonical name the codebase's own audit brief points to for full-flow
coverage. See the audit report for the rest of the findings.

What is REAL in this test (no mocking):
  - Postgres: throwaway per-session test DB created + migrated by the root
    tests/conftest.py::db_engine fixture (real network round-trip).
  - Redis: a real Redis instance (scratch logical DB, flushed before/after)
    used for HMAC-post SETNX dedup AND both EventBus Redis Streams
    (social.inbox.message_received:{org_id} and
    social.inbox.new_message:ws-fanout) — real XADD/XRANGE.
  - HTTP: a real FastAPI ASGI app (services.social_webhook.main.create_app())
    receiving a real signed HTTP POST via httpx.ASGITransport.
  - HMAC signature validation: computed and verified for real.
  - Postgres write: workers.tasks.inbox.process_inbox_message's real SQL
    (upsert conversation, insert inbox_messages) against the real test DB.
  - API read: services.social_api.services.inbox_service.list_messages
    against the real test DB with a real RLS context set.

What is SUBSTITUTED (the one boundary not exercised for real):
  - The Celery BROKER and workers/consumers/inbox_consumer.py's polling loop
    (an infinite XREADGROUP/apply_async/XACK loop not designed to run inside
    a single test). Instead: (a) the webhook's real XADD is read back from
    Redis directly to prove that leg lands in the stream, and (b) the
    resulting event payload is fed to process_inbox_message.apply() with
    Celery's task_always_eager=True — this runs the ACTUAL task body,
    CeleryBaseTask hooks, and retry/DLQ machinery, just without a live
    broker round trip. This is flagged per the audit brief's instruction to
    call out any boundary crossed with more than incidental mocking.

Environment
───────────
Requires TEST_ADMIN_DATABASE_URL to point at the reachable Postgres
(localhost:5434) and a reachable Redis. See the command in the audit report
for exact invocation.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import uuid
from datetime import UTC, datetime

import pytest
import pytest_asyncio
import redis.asyncio as aioredis
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

# ── Import the real top-level `services` package NOW, at module import time ──
# (before any fixture runs) — NOT inside a fixture/test function.
#
# Why: migrations/env.py (see tests/conftest.py::db_engine, which shells out
# to `alembic upgrade head` in-process) inserts services/social_api onto
# sys.path so its own `import models` works standalone. That directory
# ALSO contains a subpackage literally named "services"
# (services/social_api/services/{inbox_service,post_service}.py — both are
# regular packages, i.e. have __init__.py). Whichever "services" package
# Python resolves FIRST for a given process gets cached in sys.modules and
# wins for every subsequent `import services...` for the rest of that
# process — regular packages do not merge like PEP 420 namespace packages.
# If db_engine's Alembic run happens before anything imports the real
# top-level services.social_webhook / services.social_api packages, THAT
# import silently binds to the wrong "services" and every later
# `from services.social_webhook... import ...` raises
# ModuleNotFoundError: No module named 'services.social_webhook' —
# reproduced while writing this test. Importing eagerly here, before the
# db_engine fixture ever runs, sidesteps it by populating sys.modules with
# the correct object first. This is flagged in the audit report as a real
# test-infrastructure bug in migrations/env.py, not something papered over
# silently.
import services.social_api.services.inbox_service  # noqa: E402,F401
import services.social_webhook.main  # noqa: E402,F401
import services.social_webhook.routers.meta  # noqa: E402,F401
import shared.db.rls  # noqa: E402,F401
import shared.db.session  # noqa: E402,F401
import workers.tasks.inbox  # noqa: E402,F401
from workers.celery.app import celery_app  # noqa: E402,F401

pytestmark = pytest.mark.asyncio

_SECRET = "e2e-test-secret"
_REDIS_URL = os.environ.get("E2E_REDIS_URL", "redis://localhost:6380/15")


def _sign(payload: bytes, secret: str = _SECRET) -> str:
    digest = hmac.new(secret.encode("utf-8"), payload, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def _dm_payload(page_id: str, mid: str, sender_id: str, content: str) -> dict:
    return {
        "object": "instagram",
        "entry": [
            {
                "id": page_id,
                "time": 1_700_000_000,
                "messaging": [
                    {
                        "sender": {"id": sender_id},
                        "recipient": {"id": page_id},
                        "timestamp": int(datetime.now(UTC).timestamp() * 1000),
                        "message": {"mid": mid, "text": content},
                    }
                ],
            }
        ],
    }


# ── Fixtures ──────────────────────────────────────────────────────────────────


@pytest_asyncio.fixture
async def real_redis():
    """A real Redis connection (scratch logical DB 15) — no fakeredis."""
    client = aioredis.from_url(_REDIS_URL, decode_responses=False)
    await client.ping()
    await client.flushdb()
    yield client
    await client.flushdb()
    await client.aclose()


@pytest_asyncio.fixture
async def seeded_org(db_engine):
    """Seed a tenant + an active Instagram connected_account row directly.

    Uses db_engine.connect() with an explicit BEGIN/COMMIT (autocommit),
    NOT the rollback-wrapped db_connection/db_session fixtures — those roll
    back at teardown, which would make the row invisible to the separate DB
    connections the webhook app and the Celery task open in this test.
    """
    org_id = uuid.uuid4()
    user_id = uuid.uuid4()
    page_id = f"page_{uuid.uuid4().hex[:10]}"

    async with db_engine.connect() as conn:
        await conn.execute(text("BEGIN"))
        await conn.execute(
            text("INSERT INTO tenants (id, name) VALUES (:id, 'E2E Audit Org')"),
            {"id": str(org_id)},
        )
        await conn.execute(
            text(
                """
                INSERT INTO connected_accounts
                  (org_id, user_id, platform, platform_user_id,
                   access_token_enc, refresh_token_enc, is_active)
                VALUES
                  (:org_id, :user_id, 'instagram', :page_id, :tok, :tok, TRUE)
                """
            ),
            {
                "org_id": str(org_id),
                "user_id": str(user_id),
                "page_id": page_id,
                "tok": b"dummy-ciphertext-not-a-real-token",
            },
        )
        await conn.execute(text("COMMIT"))

    yield org_id, page_id

    async with db_engine.connect() as conn:
        await conn.execute(text("BEGIN"))
        await conn.execute(
            text("DELETE FROM inbox_messages WHERE org_id = :o"), {"o": str(org_id)}
        )
        await conn.execute(
            text("DELETE FROM conversations WHERE org_id = :o"), {"o": str(org_id)}
        )
        await conn.execute(
            text("DELETE FROM connected_accounts WHERE org_id = :o"), {"o": str(org_id)}
        )
        await conn.execute(text("DELETE FROM tenants WHERE id = :o"), {"o": str(org_id)})
        await conn.execute(text("COMMIT"))


@pytest_asyncio.fixture
async def webhook_app(real_redis, db_engine):
    """Real FastAPI app; app.state wired to real Redis + real EventBus.

    meta.py's org-resolution/webhook_buffer DB session does NOT use
    app.state.db_factory — it lazily builds its OWN module-level singleton
    engine from app.state.settings.database_url (see
    services/social_webhook/routers/meta.py::_get_fallback_session_factory).
    So the Settings.database_url below is what actually matters for this
    test, not app.state.db_factory (that attribute is only consulted by the
    separate instagram.py router).
    """
    from services.social_webhook.main import create_app
    from services.social_webhook.settings import Settings
    from shared.core.eventbus.factory import get_event_bus

    real_db_url = db_engine.url.render_as_string(hide_password=False)

    # Reset meta.py's module-level singleton engine so it picks up OUR test
    # DB url rather than whatever a previously-run test in this session left
    # behind (see audit report: this singleton is a testability smell).
    import services.social_webhook.routers.meta as meta_router  # already cached, see top of file

    meta_router._fallback_engine = None
    meta_router._fallback_session_factory = None

    test_app = create_app()
    test_app.state.redis = real_redis
    test_app.state.event_bus = get_event_bus(redis_client=real_redis, group="e2e-webhook")
    test_app.state.instagram_app_secret = _SECRET
    test_app.state.facebook_app_secret = _SECRET
    test_app.state.meta_webhook_verify_token = "verify-token"
    test_app.state.settings = Settings(
        redis_url=_REDIS_URL,
        database_url=real_db_url,
        event_bus_url=_REDIS_URL,
        instagram_app_secret=_SECRET,
        meta_webhook_verify_token="verify-token",
    )

    yield test_app

    if meta_router._fallback_engine is not None:
        await meta_router._fallback_engine.dispose()
    meta_router._fallback_engine = None
    meta_router._fallback_session_factory = None


# ── The end-to-end test ───────────────────────────────────────────────────────


async def test_full_inbound_flow_webhook_to_db_to_ws_to_api(
    webhook_app, real_redis, seeded_org, db_engine
) -> None:
    """POST a signed Instagram DM webhook and follow it all the way to a row
    an API read would see, through real Postgres and real Redis at every
    leg except the Celery broker (see module docstring)."""
    from shared.core.eventbus.schemas import PycoreEvent

    org_id, page_id = seeded_org
    sender_id = f"sender_{uuid.uuid4().hex[:8]}"
    mid = f"mid_{uuid.uuid4().hex[:8]}"
    content = "Hello from the inbound-flow audit e2e test"

    body = json.dumps(_dm_payload(page_id, mid, sender_id, content)).encode()
    sig = _sign(body)

    # ── Step 1: real signed HTTP POST to the real FastAPI app ────────────────
    async with AsyncClient(
        transport=ASGITransport(app=webhook_app), base_url="http://testserver"
    ) as client:
        response = await client.post(
            "/webhooks/meta",
            content=body,
            headers={"Content-Type": "application/json", "X-Hub-Signature-256": sig},
        )
    assert response.status_code == 200, response.text

    # ── Step 2: real Redis dedup key was actually SETNX'd ────────────────────
    dedup_key = f"dedup:instagram:{mid}"
    assert await real_redis.exists(dedup_key), "dedup key was never set — dedup leg broken"

    # ── Step 3: real Redis Stream XADD for social.inbox.message_received ────
    stream_key = f"social.inbox.message_received:{org_id}"
    entries = await real_redis.xrange(stream_key)
    assert len(entries) == 1, f"expected exactly 1 stream entry, got {entries!r}"
    _, fields = entries[0]
    received_event = PycoreEvent.model_validate_json(fields[b"data"])
    assert received_event.payload["message_id"] == mid
    assert received_event.payload["org_id"] == str(org_id)
    assert received_event.payload["content"] == content

    # ── Step 4: dispatch to Celery in eager mode (see module docstring) ─────
    real_db_url = db_engine.url.render_as_string(hide_password=False)
    os.environ["DATABASE_URL"] = real_db_url
    os.environ["EVENT_BUS_URL"] = _REDIS_URL

    import shared.db.session as db_session_mod
    import workers.tasks.inbox as inbox_mod

    # Force re-initialisation against OUR test DB / Redis rather than
    # whatever a previous test process left in these module-level globals.
    db_session_mod._engine = None
    db_session_mod._session_factory = None
    inbox_mod._worker_eb_redis = None

    celery_app.conf.update(task_always_eager=True, task_eager_propagates=True)

    # process_inbox_message (a sync Celery task) internally calls
    # workers.celery.async_setup.run_async(), which does asyncio.run() when
    # there is no persistent per-worker-process loop (true for every context
    # except a real forked Celery worker — see that module's docstring).
    # asyncio.run() cannot be called from inside an already-running loop, and
    # this test IS a running loop (pytest-asyncio), so the call is offloaded
    # to a plain thread — matching how a real (non-async) Celery
    # worker process would invoke it, with no running loop of its own.
    import asyncio

    result = await asyncio.to_thread(
        inbox_mod.process_inbox_message.apply, kwargs=received_event.payload
    )
    task_return = result.get(timeout=30)
    assert task_return["status"] == "processed", task_return

    # ── Step 5: real Postgres row from process_inbox_message's real SQL ─────
    async with db_engine.connect() as conn:
        row = (
            await conn.execute(
                text(
                    "SELECT org_id, platform, sender_platform_id, body, status, "
                    "conversation_id FROM inbox_messages WHERE platform_message_id = :mid"
                ),
                {"mid": mid},
            )
        ).fetchone()
    assert row is not None, "no inbox_messages row was written"
    assert str(row.org_id) == str(org_id)
    assert row.body == content
    assert row.status == "unread"
    assert row.conversation_id is not None

    async with db_engine.connect() as conn:
        conv = (
            await conn.execute(
                text(
                    "SELECT unread_count, last_message_body FROM conversations "
                    "WHERE id = :cid"
                ),
                {"cid": str(row.conversation_id)},
            )
        ).fetchone()
    assert conv is not None
    assert conv.unread_count == 1
    assert conv.last_message_body == content

    # ── Step 6: real Redis Stream XADD for the ws-server fanout leg ──────────
    ws_stream_key = "social.inbox.new_message:ws-fanout"
    ws_entries = await real_redis.xrange(ws_stream_key)
    assert len(ws_entries) == 1, f"expected exactly 1 ws-fanout entry, got {ws_entries!r}"
    _, ws_fields = ws_entries[0]
    ws_event = PycoreEvent.model_validate_json(ws_fields[b"data"])
    assert ws_event.payload["platform_message_id"] == mid
    assert ws_event.payload["body"] == content

    # ── Step 7: API read — real Postgres, real RLS context ───────────────────
    from services.social_api.services import inbox_service
    from shared.db.rls import set_rls_context

    # Second real test-infra bug, distinct from the sys.path collision noted
    # at the top of this file: migrations/env.py does a bare `import models`
    # (services/social_api/models, imported under the plain name "models" —
    # see env.py's sys.path.insert for services/social_api). Application code
    # (inbox_service.list_messages, called below) imports the exact same
    # files under their real dotted name, `services.social_api.models`.
    # Python caches modules by import name, not by file identity, so both
    # names execute account_model.py/inbox_model.py/etc. independently —
    # and BOTH register a `connected_accounts`/`inbox_messages`/... Table
    # against the same shared declarative `Base.metadata` singleton
    # (shared.db.base.Base), so the second import raises
    # "Table 'connected_accounts' is already defined for this MetaData
    # instance". Reproduced while writing this test (see audit report).
    # Alias the already-imported bare "models" modules onto the dotted path
    # so the second import is a cache hit instead of a re-execution — this
    # is a test-only workaround; it does not change any application code.
    import sys

    if "services.social_api.models" not in sys.modules:
        import models as _bare_models  # noqa: F401 — populated by Alembic's env.py above

        sys.modules["services.social_api.models"] = _bare_models
        for _name in (
            "account_model",
            "ai_suggestion_model",
            "audit_log_model",
            "conversation_model",
            "inbox_model",
            "lead_model",
            "post_model",
        ):
            _bare_submodule = sys.modules.get(f"models.{_name}")
            if _bare_submodule is not None:
                sys.modules[f"services.social_api.models.{_name}"] = _bare_submodule

    api_engine = create_async_engine(
        real_db_url,
        connect_args={"statement_cache_size": 0, "prepared_statement_cache_size": 0},
    )
    api_session_factory = async_sessionmaker(api_engine, expire_on_commit=False)
    try:
        async with api_session_factory() as api_session:
            await set_rls_context(api_session, org_id)
            rows, _next_cursor = await inbox_service.list_messages(
                session=api_session, org_id=org_id
            )
    finally:
        await api_engine.dispose()

    matching = [r for r in rows if r.platform_message_id == mid]
    assert len(matching) == 1, "API read did not see the message the webhook produced"
    assert matching[0].body == content
    assert matching[0].sender_platform_id == sender_id
