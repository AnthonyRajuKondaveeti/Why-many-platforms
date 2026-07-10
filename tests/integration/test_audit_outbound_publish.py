"""test_audit_outbound_publish.py — AUDIT TEST FILE.

Added during a senior audit of the OUTBOUND PUBLISH FLOW (API -> scheduled DB
row -> celery-beat -> publish_post -> circuit breaker -> rate limiter ->
connector -> token decrypt -> status transitions -> echo suppression ->
EventBus). Not part of the pre-existing suite.

Why this file exists
─────────────────────
The tests nominally covering this flow are either fully mocked at every
boundary (tests/integration/test_publish_pipeline.py mocks DB session, Redis,
circuit breaker, rate limiter, secret provider, token decryption, and the
connector) or are empty stub files with no test bodies at all
(tests/shared/test_circuit_breaker.py, tests/shared/test_rate_limiter.py,
tests/social_api/test_posts_router.py, tests/celery-workers/test_publishing_queue.py
each contain only a module docstring). None of them exercises real Postgres,
real Redis, or the actual service-layer state machine end to end.

This file adds three tests:

1. test_create_post_immediate_publish_stamps_scheduled_for_now
   Regression guard for a FIXED bug (formerly
   test_create_post_immediate_publish_violates_check_constraint, which
   proved the bug by asserting the old broken behavior). The "publish now"
   path (POST /social/posts with no scheduled_for) used to set
   status=SCHEDULED while leaving scheduled_for=NULL, violating the
   chk_posts_scheduled_for_required_when_scheduled CHECK constraint added in
   migration 021 and surfacing as an HTTP 500 for the simplest, most common
   call. post_service.create_post() and the update_post() PATCH-to-null path
   now stamp scheduled_for=datetime.now(UTC) instead of leaving it NULL; this
   test asserts that corrected behavior so a future change can't silently
   reintroduce the NULL-stamp bug.

2. test_create_post_future_post_is_scheduled_and_visible_to_beat
   Regression guard for a FIXED bug (formerly
   test_create_post_future_due_post_never_reaches_scheduled, which proved the
   bug by asserting the old broken behavior). The "schedule for later" path
   used to store a post with a concrete future scheduled_for as status=DRAFT,
   and nothing anywhere transitioned DRAFT -> SCHEDULED as the scheduled time
   arrived — schedule_due_posts only ever queries status=SCHEDULED, so the
   post was permanently invisible to the beat. post_service.create_post() now
   eliminates the DRAFT intermediate and lands every post directly in
   status=SCHEDULED; this test asserts that corrected behavior — including
   that a future post becomes visible to the beat's due-post query once (and
   only once) its scheduled_for is reached — so a future change can't
   silently reintroduce the invisibility bug.

3. test_publish_pipeline_end_to_end_only_platform_http_mocked
   Because (1) and (2) mean there is no way to legitimately reach a due,
   status=SCHEDULED row through the public API, this test hand-inserts one
   (documented inline) to exercise the rest of the pipeline honestly: real
   Postgres (committed rows, a second engine bound to the same test
   database, mirroring the pattern already used by
   tests/integration/test_rls_isolation.py), real Redis (NX publish lock,
   circuit breaker, rate limiter — all real Lua/state, connecting to the
   tunnelled dev Redis), real AES-256-GCM token decryption, and a real
   EventBus (Redis Streams) publish verified by reading the stream back.
   Only two things are stubbed:
     - the platform HTTP call, via httpx.MockTransport on a real
       TelegramConnector (the one external-network boundary the audit brief
       asks to isolate), and
     - Celery's own apply_async plumbing (a broker round-trip is not part of
       the business logic under audit; the dispatched kwargs are captured
       and fed directly into the real _publish_post_async coroutine, exactly
       as the real Celery worker would invoke it).
   This is disclosed here rather than left implicit, per the audit brief's
   instruction to flag when more than one boundary is mocked.
"""

from __future__ import annotations

import json
import sys
import uuid
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, patch

import httpx
import pytest
import pytest_asyncio
import redis.asyncio as aioredis
from sqlalchemy import select, text

from shared.db.enums import PlatformType, PostStatus, PostType

# ── Import services.social_api.* at COLLECTION time (module scope) ───────────
# AUDIT FINDING (test-infrastructure bug, discovered while writing this file):
# migrations/env.py:39-44 inserts `services/social_api` onto sys.path (position
# 0) so that its own `import models` resolves as a bare top-level package.
# That insertion has a side effect: services/social_api/services/ (the
# directory holding post_service.py) is ITSELF named "services", and it now
# sits ahead of the real project root on sys.path. The first bare `import
# services` executed anywhere in the process AFTER tests/conftest.py's
# db_engine fixture has run Alembic in-process (asyncio.to_thread(
# alembic_command.upgrade, ...), tests/conftest.py:158) resolves to
# services/social_api/services/__init__.py instead of the real top-level
# services/__init__.py, permanently shadowing it in sys.modules for the rest
# of the process and breaking every subsequent `services.social_api.*`
# import with ModuleNotFoundError: No module named 'services.social_api'.
# Reproduced directly: a session that runs db_engine first, then attempts
# `import services.social_api.models.account_model`, fails every time;
# `import services` alone resolves to
# .../services/social_api/services/__init__.py.
# This is almost certainly why every pre-existing test that touches this flow
# (test_publish_pipeline.py, test_analytics_queue.py, etc.) mocks the DB
# session entirely instead of using the real db_engine/db_session fixtures —
# the two don't currently compose. tests/integration/test_rls_isolation.py
# is the only other real-DB test in the suite, and it never imports
# services.social_api (it uses raw SQL), so it never trips this.
# Workaround (test-only, no application code touched): import the real
# modules at collection time, before any fixture — including db_engine — has
# had a chance to run, so they're cached in sys.modules under their correct
# dotted names before the shadowing sys.path entry is ever added.
from services.social_api.models.account_model import ConnectedAccount  # noqa: E402
from services.social_api.models.post_model import Post  # noqa: E402
from services.social_api.services import post_service  # noqa: E402
import services.social_api.models as _social_api_models_pkg  # noqa: E402

# Second half of the same workaround: migrations/env.py:55 does a bare
# `import models` purely for its metadata-registration side effect (the
# import is never referenced again — see the F401 noqa there). Left alone,
# that statement would import every model file a SECOND time under a
# different module identity ("models.account_model" vs
# "services.social_api.models.account_model"), and SQLAlchemy's declarative
# Base.metadata is a process-wide singleton, so the second registration of
# each table raises sqlalchemy.exc.InvalidRequestError: Table '...' is
# already defined for this MetaData instance. Pre-registering the alias
# means env.py's `import models` is a plain sys.modules cache hit — no
# re-execution, no duplicate table registration.
sys.modules.setdefault("models", _social_api_models_pkg)

# Real dev-VM-tunnelled Redis (per audit task environment notes).
_TEST_REDIS_URL = "redis://localhost:6380/15"


# ─────────────────────────────────────────────────────────────────────────────
# 1. "Publish now" path: stamps scheduled_for=now() instead of violating the
#    migration-021 CHECK constraint (regression guard for the fixed P0 #1 bug)
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_create_post_immediate_publish_stamps_scheduled_for_now(
    db_session, make_org_id, make_user_id
):
    from services.social_api.models.account_model import ConnectedAccount
    from services.social_api.services import post_service

    org_id = make_org_id("audit-outbound-a")
    user_id = make_user_id("audit-outbound-a")

    # connected_accounts.org_id carries an FK to tenants(id) (migration 013),
    # so a tenant row must exist in the same (rolled-back) transaction first.
    await db_session.execute(
        text("INSERT INTO tenants (id, name, is_active) VALUES (:id, 'Audit Test Org A', TRUE)"),
        {"id": str(org_id)},
    )

    account = ConnectedAccount(
        org_id=org_id,
        user_id=user_id,
        platform=PlatformType.TELEGRAM,
        platform_user_id="tg_bot_audit_a",
        access_token_enc=b"\x00" * 32,
        refresh_token_enc=b"\x00" * 32,
    )
    db_session.add(account)
    await db_session.flush()

    fake_bus = AsyncMock()
    fake_bus.publish = AsyncMock()

    before = datetime.now(UTC)

    # scheduled_for=None is the "publish immediately" case documented in
    # posts_router.create_post: "scheduled_for absent or null -> status=
    # scheduled (publish immediately)." create_post() must not raise, and the
    # persisted row must carry a now-stamped scheduled_for rather than NULL.
    post = await post_service.create_post(
        session=db_session,
        event_bus=fake_bus,
        org_id=org_id,
        account_id=account.id,
        content="publish this right now",
        media_urls=None,
        scheduled_for=None,
        platform_options=None,
    )

    after = datetime.now(UTC)

    status_val = post.status.value if hasattr(post.status, "value") else post.status
    assert status_val == PostStatus.SCHEDULED.value

    assert post.scheduled_for is not None, (
        "create_post(scheduled_for=None) must stamp scheduled_for=now(), not "
        "leave it NULL — a NULL value here would violate migration 021's "
        "chk_posts_scheduled_for_required_when_scheduled CHECK constraint"
    )
    assert post.scheduled_for.tzinfo is not None, (
        "scheduled_for must be a timezone-aware UTC datetime, matching the "
        "posts.scheduled_for column's DateTime(timezone=True) type"
    )
    assert before <= post.scheduled_for <= after, (
        f"expected scheduled_for ({post.scheduled_for.isoformat()}) to fall "
        f"between the call's start ({before.isoformat()}) and end "
        f"({after.isoformat()})"
    )

    # Re-select from the DB (not just the in-memory ORM object) to confirm the
    # row actually persisted through flush() rather than raising IntegrityError.
    row = (
        await db_session.execute(
            select(Post.status, Post.scheduled_for).where(Post.id == post.id)
        )
    ).one()
    persisted_status = row.status.value if hasattr(row.status, "value") else row.status
    assert persisted_status == PostStatus.SCHEDULED.value
    assert row.scheduled_for is not None
    assert row.scheduled_for.tzinfo is not None
    assert before <= row.scheduled_for <= after


# ─────────────────────────────────────────────────────────────────────────────
# 1b. Same invariant via the update_post() PATCH-to-null path
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_update_post_clearing_scheduled_for_stamps_scheduled_for_now(
    db_session, make_org_id, make_user_id
):
    from services.social_api.models.account_model import ConnectedAccount
    from services.social_api.services import post_service

    org_id = make_org_id("audit-outbound-a-patch")
    user_id = make_user_id("audit-outbound-a-patch")

    await db_session.execute(
        text("INSERT INTO tenants (id, name, is_active) VALUES (:id, 'Audit Test Org A Patch', TRUE)"),
        {"id": str(org_id)},
    )

    account = ConnectedAccount(
        org_id=org_id,
        user_id=user_id,
        platform=PlatformType.TELEGRAM,
        platform_user_id="tg_bot_audit_a_patch",
        access_token_enc=b"\x00" * 32,
        refresh_token_enc=b"\x00" * 32,
    )
    db_session.add(account)
    await db_session.flush()

    fake_bus = AsyncMock()
    fake_bus.publish = AsyncMock()

    # Create a post scheduled for the future (status=scheduled directly — the
    # P0 #2 fix removed the DRAFT intermediate, see create_post's docstring),
    # then clear scheduled_for via PATCH — per posts_router.update_post's
    # documented contract, "{'scheduled_for': null} clears the scheduled time
    # and moves the post to status=scheduled (immediate queue)."
    future_time = datetime.now(UTC) + timedelta(hours=2)
    draft_post = await post_service.create_post(
        session=db_session,
        event_bus=fake_bus,
        org_id=org_id,
        account_id=account.id,
        content="scheduled for later, then cleared",
        media_urls=None,
        scheduled_for=future_time,
        platform_options=None,
    )
    draft_status = draft_post.status.value if hasattr(draft_post.status, "value") else draft_post.status
    assert draft_status == PostStatus.SCHEDULED.value

    before = datetime.now(UTC)

    updated_post = await post_service.update_post(
        session=db_session,
        event_bus=fake_bus,
        post_id=draft_post.id,
        org_id=org_id,
        updates={"scheduled_for": None},
    )

    after = datetime.now(UTC)

    updated_status = (
        updated_post.status.value if hasattr(updated_post.status, "value") else updated_post.status
    )
    assert updated_status == PostStatus.SCHEDULED.value

    assert updated_post.scheduled_for is not None, (
        "update_post() clearing scheduled_for must stamp scheduled_for=now(), "
        "not leave it NULL — a NULL value here would violate migration 021's "
        "chk_posts_scheduled_for_required_when_scheduled CHECK constraint"
    )
    assert updated_post.scheduled_for.tzinfo is not None
    assert before <= updated_post.scheduled_for <= after, (
        f"expected scheduled_for ({updated_post.scheduled_for.isoformat()}) to "
        f"fall between the call's start ({before.isoformat()}) and end "
        f"({after.isoformat()})"
    )

    row = (
        await db_session.execute(
            select(Post.status, Post.scheduled_for).where(Post.id == draft_post.id)
        )
    ).one()
    persisted_status = row.status.value if hasattr(row.status, "value") else row.status
    assert persisted_status == PostStatus.SCHEDULED.value
    assert row.scheduled_for is not None
    assert row.scheduled_for.tzinfo is not None
    assert before <= row.scheduled_for <= after


# ─────────────────────────────────────────────────────────────────────────────
# 2. "Schedule for later" path: lands status='scheduled' directly and becomes
#    visible to the beat once due (regression guard for the fixed P0 #2
#    DRAFT-never-promoted bug)
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_create_post_future_post_is_scheduled_and_visible_to_beat(
    db_session, make_org_id, make_user_id
):
    from services.social_api.models.account_model import ConnectedAccount
    from services.social_api.models.post_model import Post
    from services.social_api.services import post_service

    org_id = make_org_id("audit-outbound-b")
    user_id = make_user_id("audit-outbound-b")

    await db_session.execute(
        text("INSERT INTO tenants (id, name, is_active) VALUES (:id, 'Audit Test Org B', TRUE)"),
        {"id": str(org_id)},
    )

    account = ConnectedAccount(
        org_id=org_id,
        user_id=user_id,
        platform=PlatformType.TELEGRAM,
        platform_user_id="tg_bot_audit_b",
        access_token_enc=b"\x00" * 32,
        refresh_token_enc=b"\x00" * 32,
    )
    db_session.add(account)
    await db_session.flush()

    fake_bus = AsyncMock()
    fake_bus.publish = AsyncMock()

    # A genuine future schedule time — not yet due.
    scheduled_time = datetime.now(UTC) + timedelta(hours=2)

    post = await post_service.create_post(
        session=db_session,
        event_bus=fake_bus,
        org_id=org_id,
        account_id=account.id,
        content="scheduled post for two hours from now",
        media_urls=None,
        scheduled_for=scheduled_time,
        platform_options=None,
    )

    # ── 1. status='scheduled' (no DRAFT intermediate) with scheduled_for
    #      preserved exactly, verified via a fresh SELECT rather than just the
    #      in-memory ORM object ────────────────────────────────────────────
    status_val = post.status.value if hasattr(post.status, "value") else post.status
    assert status_val == PostStatus.SCHEDULED.value, (
        "post_service.create_post() must land future-scheduled posts "
        "directly in status='scheduled' — there is no DRAFT intermediate "
        "left for anything to promote"
    )

    row = (
        await db_session.execute(
            select(Post.status, Post.scheduled_for).where(Post.id == post.id)
        )
    ).one()
    persisted_status = row.status.value if hasattr(row.status, "value") else row.status
    assert persisted_status == PostStatus.SCHEDULED.value
    assert row.scheduled_for is not None
    assert row.scheduled_for.tzinfo is not None, (
        "scheduled_for must be a timezone-aware UTC datetime, matching the "
        "posts.scheduled_for column's DateTime(timezone=True) type"
    )
    assert row.scheduled_for == scheduled_time, (
        f"expected scheduled_for to be preserved exactly as passed "
        f"({scheduled_time.isoformat()}), got {row.scheduled_for.isoformat()}"
    )

    # ── 2. Visible to the beat's due-post query once due, not before. This is
    #      the whole point of the fix: the old bug was that this row was
    #      PERMANENTLY invisible to schedule_due_posts because it sat in
    #      status='draft' forever. Replicate _schedule_due_posts_async's
    #      predicate verbatim (workers/tasks/publishing.py:166-178). ────────
    async def _dispatchable_ids_at(cutoff):
        result = await db_session.execute(
            select(Post.id).where(
                Post.status == PostStatus.SCHEDULED.value,
                Post.scheduled_for <= cutoff,
            )
        )
        return set(result.scalars().all())

    before_due = scheduled_time - timedelta(minutes=1)
    ids_before = await _dispatchable_ids_at(before_due)
    assert post.id not in ids_before, (
        "post is not due for another ~2 hours; a cutoff before scheduled_for "
        "must not return it — dispatching it early would be a regression, "
        "not a fix"
    )

    after_due = scheduled_time + timedelta(minutes=1)
    ids_after = await _dispatchable_ids_at(after_due)
    assert post.id in ids_after, (
        "once the cutoff passes scheduled_for, the beat's own SELECT — "
        "status='scheduled' AND scheduled_for <= now() — must return this "
        "post. If this fails, the P0 #2 DRAFT-never-promoted bug (or an "
        "equivalent regression) has come back: the post would be "
        "permanently invisible to schedule_due_posts and never published."
    )


# ─────────────────────────────────────────────────────────────────────────────
# 3. End-to-end pipeline with only the platform HTTP call mocked
# ─────────────────────────────────────────────────────────────────────────────

@pytest_asyncio.fixture
async def real_redis():
    client = aioredis.from_url(_TEST_REDIS_URL, decode_responses=False)
    try:
        await client.ping()
    except Exception as exc:  # pragma: no cover - environment guard
        pytest.skip(f"real Redis not reachable at {_TEST_REDIS_URL}: {exc}")
    # Clean slate for keys this test touches.
    await client.flushdb()
    yield client
    await client.flushdb()
    await client.aclose()


@pytest_asyncio.fixture
async def seeded_due_post(db_engine, mock_secret_provider):
    """Commit a tenant + connected_account + a *hand-inserted* due, SCHEDULED post.

    Committed (not rollback-per-test) because the code under test
    (_schedule_due_posts_async / _publish_post_async) opens its own sessions
    from a separately-initialised engine/connection pool — same pattern as
    tests/integration/test_rls_isolation.py's seeded_two_orgs fixture.

    The post is inserted directly via raw SQL in status='scheduled' with a
    past scheduled_for, bypassing services.social_api.services.post_service
    entirely. This is deliberate: tests 1 and 2 above show that
    post_service.create_post() cannot legitimately produce a due,
    status='scheduled' row (the immediate path violates a CHECK constraint;
    the deferred path lands in DRAFT and stays there). To audit what happens
    *after* a post is legitimately scheduled — the part of the flow the brief
    asks about — this fixture manufactures the row the way an operator fixing
    a stuck post, or a correct implementation, would have produced it.
    """
    from shared.security.token_encryption import encrypt_token

    org_id = uuid.uuid4()
    user_id = uuid.uuid4()
    account_id = uuid.uuid4()
    post_id = uuid.uuid4()

    access_enc = await encrypt_token("fake-telegram-bot-token", mock_secret_provider)
    refresh_enc = await encrypt_token("fake-telegram-refresh", mock_secret_provider)

    async with db_engine.begin() as conn:
        await conn.execute(
            text("INSERT INTO tenants (id, name, is_active) VALUES (:id, 'Audit Outbound Org', TRUE)"),
            {"id": str(org_id)},
        )
        await conn.execute(
            text(
                "INSERT INTO connected_accounts "
                "(id, org_id, user_id, platform, platform_user_id, "
                " access_token_enc, refresh_token_enc, is_active, created_at, updated_at) "
                "VALUES (:id, :org_id, :user_id, 'telegram', 'tg_bot_audit_e2e', "
                " :access_enc, :refresh_enc, TRUE, now(), now())"
            ),
            {
                "id": str(account_id),
                "org_id": str(org_id),
                "user_id": str(user_id),
                "access_enc": access_enc,
                "refresh_enc": refresh_enc,
            },
        )
        await conn.execute(
            text(
                "INSERT INTO posts "
                "(id, org_id, connected_account_id, platform, status, body, "
                " post_type, scheduled_for, retry_count, created_at, updated_at) "
                "VALUES (:id, :org_id, :account_id, 'telegram', 'scheduled', "
                " 'audit end-to-end publish test', 'post', :due, 0, now(), now())"
            ),
            {
                "id": str(post_id),
                "org_id": str(org_id),
                "account_id": str(account_id),
                "due": datetime.now(UTC) - timedelta(minutes=1),
            },
        )

    try:
        yield {"org_id": org_id, "account_id": account_id, "post_id": post_id}
    finally:
        async with db_engine.begin() as conn:
            await conn.execute(text("DELETE FROM posts WHERE org_id = :o"), {"o": str(org_id)})
            await conn.execute(
                text("DELETE FROM connected_accounts WHERE org_id = :o"), {"o": str(org_id)}
            )
            await conn.execute(text("DELETE FROM tenants WHERE id = :o"), {"o": str(org_id)})


@pytest.mark.asyncio
async def test_publish_pipeline_end_to_end_only_platform_http_mocked(
    db_engine, real_redis, seeded_due_post, mock_secret_provider
):
    from shared.connectors.telegram import TelegramConnector
    from shared.db import session as db_session_module
    from shared.eventbus.schemas import TOPIC_POST_PUBLISHED
    from workers.celery.base import CeleryBaseTask
    from workers.tasks import publishing as publishing_module

    org_id = seeded_due_post["org_id"]
    post_id = seeded_due_post["post_id"]

    # Point the module-level DB engine (shared.db.session) at the same test
    # database db_engine already migrated, using NullPool like the real
    # Celery worker does (workers/tasks/publishing._init_db).
    db_session_module.init_db(
        database_url=db_engine.url.render_as_string(hide_password=False),
        use_null_pool=True,
    )

    # Real Telegram sendMessage response shape; only the transport is fake.
    def _mock_handler(request: httpx.Request) -> httpx.Response:
        assert "/sendMessage" in str(request.url)
        return httpx.Response(
            200,
            json={"ok": True, "result": {"message_id": 555, "date": 0, "chat": {"id": 1}}},
        )

    mock_http_client = httpx.AsyncClient(transport=httpx.MockTransport(_mock_handler))
    real_connector_mocked_transport = TelegramConnector(client=mock_http_client)

    dispatched: list[dict] = []

    class _FakeAsyncResult:
        id = "fake-task-id"

    def _fake_apply_async(kwargs=None, queue=None, **_kw):
        dispatched.append(kwargs)
        return _FakeAsyncResult()

    with (
        patch.object(publishing_module, "_redis_url", return_value=_TEST_REDIS_URL),
        patch(
            "shared.config.secrets.get_secret_provider",
            return_value=mock_secret_provider,
        ),
        patch.object(publishing_module, "_get_connector", return_value=real_connector_mocked_transport),
        patch.object(publishing_module.publish_post, "apply_async", side_effect=_fake_apply_async),
    ):
        # ── Stage 1: real schedule_due_posts query dispatches the due post ──
        schedule_result = await publishing_module._schedule_due_posts_async()

        assert schedule_result["dispatched"] >= 1
        matching = [d for d in dispatched if d["post_id"] == str(post_id)]
        assert len(matching) == 1, (
            f"expected schedule_due_posts to dispatch post_id={post_id} exactly "
            f"once; dispatched={dispatched}"
        )
        assert matching[0]["org_id"] == str(org_id)

        # ── Stage 2: real publish_post worker body (Celery bypassed) ────────
        mock_task = AsyncMock(spec=CeleryBaseTask)
        result = await publishing_module._publish_post_async(
            mock_task, post_id=str(post_id), org_id=str(org_id)
        )

    assert result["status"] == "published", result
    assert result["platform_post_id"] == "555"

    # ── Verify the DB row transitioned for real ─────────────────────────────
    async with db_engine.begin() as conn:
        row = (
            await conn.execute(
                text(
                    "SELECT status, platform_post_id, published_at FROM posts WHERE id = :id"
                ),
                {"id": str(post_id)},
            )
        ).fetchone()
    assert row is not None
    assert row[0] == PostStatus.PUBLISHED.value
    assert row[1] == "555"
    assert row[2] is not None

    # ── Verify the Redis publish lock was released, not leaked ──────────────
    lock_key = f"lock:publish:{post_id}".encode()
    assert await real_redis.exists(lock_key) == 0

    # ── Verify a real EventBus (Redis Streams) event was published ──────────
    stream_key = f"{TOPIC_POST_PUBLISHED}:{org_id}"
    entries = await real_redis.xrange(stream_key, min="-", max="+")
    assert len(entries) == 1, f"expected exactly one {stream_key} entry, got {entries}"
    _entry_id, fields = entries[0]
    envelope_raw = fields.get(b"data")
    assert envelope_raw is not None, f"unexpected stream entry shape: {fields}"
    envelope = json.loads(envelope_raw)
    assert envelope["event_type"] == TOPIC_POST_PUBLISHED
    assert envelope["payload"]["post_id"] == str(post_id)
    assert envelope["payload"]["platform_post_id"] == "555"


# ─────────────────────────────────────────────────────────────────────────────
# 4. XConnector.publish_post does not match the call convention publish_post
#    uses for every connector — crashes on every real X (Twitter) publish
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_x_connector_publish_post_matches_worker_call_convention():
    """Regression guard for a FIXED bug (formerly
    test_x_connector_publish_post_signature_incompatible_with_worker_call,
    which proved the bug by asserting the old broken TypeError).

    XConnector.publish_post()'s signature used to not match the
    shared.connectors.base.BaseSocialConnector Protocol, nor how
    workers/tasks/publishing.py:_publish_post_async actually calls every
    connector's publish_post() (positional account_id, token_pair,
    PublishRequest — see publishing.py:581-589):

        # old, broken:
        async def publish_post(self, access_token: str, content: str) -> ConnectorResult[str]

    Every other connector (Instagram, Facebook, LinkedIn, Telegram, YouTube,
    WhatsApp) implements the Protocol's
        async def publish_post(self, account_id, token_pair, request) -> ConnectorResult[PublishResult]

    Calling XConnector.publish_post the way the real worker does used to
    raise TypeError, not a graceful ConnectorResult.err(...). Because this
    happens *after* the point-of-no-return status='publishing' write
    (publishing.py:492-501) and _publish_post_async has no try/except around
    the connector call, the exception propagated uncaught: the post was left
    stranded in status='publishing' forever, cycling through the stuck-post
    recovery sweep with no terminal state.

    shared/connectors/x.py:publish_post now matches the Protocol signature
    exactly and returns ConnectorResult[PublishResult] (not a bare str) so
    workers/tasks/publishing.py:_extract_result's `data.platform_post_id`
    access (publishing.py:855-858) works instead of raising AttributeError
    on a plain string. This test asserts the corrected behavior — a real
    HTTP call (network-mocked via httpx.MockTransport, the same technique
    used by test_publish_pipeline_end_to_end_only_platform_http_mocked
    above) called exactly the way the worker calls it returns a clean
    ConnectorResult, never raises — so a future change can't silently
    reintroduce the signature-mismatch bug.
    """
    from unittest.mock import MagicMock

    import httpx

    from shared.connectors.base import PublishRequest, PublishResult, TokenPair
    from shared.connectors.x import XConnector

    def _mock_handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/2/tweets"
        assert request.headers["authorization"] == "Bearer fake_token"
        return httpx.Response(201, json={"data": {"id": "1234567890", "text": "hello from the audit"}})

    mock_http_client = httpx.AsyncClient(transport=httpx.MockTransport(_mock_handler))
    connector = XConnector(
        client_id="test_client_id", secret_provider=MagicMock(), client=mock_http_client
    )
    token_pair = TokenPair(access_token="fake_token", platform_user_id="x_user_1")
    request = PublishRequest(content="hello from the audit")

    # Exactly how workers/tasks/publishing.py:581-589 invokes it — must not raise.
    result = await connector.publish_post("account-id-str", token_pair, request)

    assert result.success is True, result
    assert isinstance(result.data, PublishResult), (
        f"expected ConnectorResult[PublishResult] (matching every other "
        f"connector and what _extract_result's data.platform_post_id access "
        f"requires), got data={result.data!r}"
    )
    assert result.data.platform_post_id == "1234567890"


@pytest.mark.asyncio
async def test_x_connector_publish_post_maps_401_to_unauthorized():
    """XConnector.publish_post now fails cleanly (not just successfully) —
    a 401/403 from X maps to error_code='unauthorized', matching the
    fast-fail-and-deactivate pattern already used by linkedin.py/telegram.py,
    instead of falling through to the generic 'platform_error' branch that
    burns 3 retries before failing (see audit issue #16 for the analogous
    Instagram/Facebook gap — X previously had no connector-level test at all
    for any status code, graceful or otherwise).
    """
    from unittest.mock import MagicMock

    import httpx

    from shared.connectors.base import PublishRequest, TokenPair
    from shared.connectors.x import XConnector

    def _mock_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(401, json={"title": "Unauthorized"})

    mock_http_client = httpx.AsyncClient(transport=httpx.MockTransport(_mock_handler))
    connector = XConnector(
        client_id="test_client_id", secret_provider=MagicMock(), client=mock_http_client
    )
    token_pair = TokenPair(access_token="revoked_token", platform_user_id="x_user_1")
    request = PublishRequest(content="hello from the audit")

    result = await connector.publish_post("account-id-str", token_pair, request)

    assert result.success is False
    assert result.error_code == "unauthorized", result
