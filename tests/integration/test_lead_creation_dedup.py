"""test_lead_creation_dedup.py — Regression test for the leads insert ON CONFLICT bug.

Context
───────
workers/tasks/ai.py::_async_score_and_suggest used to insert a `leads` row via:

    pg_insert(Lead).values(...).on_conflict_do_update(
        index_elements=["org_id", "platform", "sender_platform_id"], ...)

No such unique constraint ever existed on `leads` — only
`uq_leads_source_message_id` (migrations/versions/012_dedup_indexes.py).
Postgres requires the ON CONFLICT target to match a real unique/exclusion
constraint, so every insert for a label="lead" message raised
"there is no unique or exclusion constraint matching the ON CONFLICT
specification" — no lead was ever recorded. `leads` is also append-only
(SELECT+INSERT-only RLS policies, see 001_base_schema.py's
_add_appendonly_policies and lead_model.py's docstring), so even a matching
constraint would have hit a second failure on the DO UPDATE branch.

The fix (workers/tasks/ai.py) replaces it with on_conflict_do_nothing
targeting the real source_message_id unique index. This test proves:
  1. Two lead-worthy messages from the same sender both persist as
     separate Lead rows (the append-only, one-row-per-message design).
  2. Replaying the same message_id (a Celery retry after the insert
     succeeded but XACK never fired) does not create a duplicate row —
     the exact case migration 012 added the index for.

Runs against the real migrated test DB (tests/conftest.py::db_engine),
connected as `pycore_app` — the same non-superuser, RLS-subject role the
real Celery worker connects as (see test_rls_isolation.py's
_pycore_app_url for the identical pattern) — so an RLS mismatch on the
leads table would fail this test too, not just a missing-index mismatch.

The LLM/embedding/Redis boundaries (generate_replies, check_and_consume_
budget, the event bus, CRM-sync dispatch) are mocked — they are exercised
elsewhere and are irrelevant to the DB-level bug this test targets.
"""

from __future__ import annotations

import os
import sys
import uuid
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

import shared.db.session as db_session_module

_REPO_ROOT = str(Path(__file__).resolve().parent.parent.parent)
_SOCIAL_API_ROOT = str(Path(_REPO_ROOT) / "services" / "social_api")

_MODEL_SUBMODULES = (
    "account_model", "ai_suggestion_model", "audit_log_model",
    "conversation_model", "inbox_model", "lead_model", "post_model",
)


def _fixup_services_social_api_import() -> None:
    """Work around two in-process side effects of running Alembic migrations.

    Identical hazard to test_token_refresh_e2e.py's helper of the same name
    (see that file for the full explanation): tests/conftest.py's db_engine
    fixture runs Alembic in-process, and migrations/env.py's sys.path setup
    (a) shadows the repo-root `services` package with the inner
    services/social_api/services/ subpackage, and (b) imports
    services/social_api/models/ a second time under the bare name `models`,
    so a later `from services.social_api.models.lead_model import Lead`
    either raises ModuleNotFoundError or re-executes the model classes and
    collides on Base.metadata ("Table 'connected_accounts' is already
    defined"). Call this after db_engine has run, before importing
    workers.tasks.ai — it does not modify any application code.
    """
    if _SOCIAL_API_ROOT in sys.path:
        sys.path.remove(_SOCIAL_API_ROOT)
    if _REPO_ROOT in sys.path:
        sys.path.remove(_REPO_ROOT)
    sys.path.insert(0, _REPO_ROOT)

    if "models" in sys.modules and "services.social_api.models" not in sys.modules:
        import services  # noqa: PLC0415
        import services.social_api  # noqa: PLC0415

        bare_models_pkg = sys.modules["models"]
        services.social_api.models = bare_models_pkg
        sys.modules["services.social_api.models"] = bare_models_pkg
        for _sub in _MODEL_SUBMODULES:
            bare_key = f"models.{_sub}"
            if bare_key in sys.modules:
                sys.modules[f"services.social_api.models.{_sub}"] = sys.modules[bare_key]


_PYCORE_APP_PASSWORD = os.environ.get(
    "PYCORE_APP_DB_PASSWORD", "pycore_app_dev_password"
)

_LEAD_BODY_1 = "Hi, I'd like a pricing quote for the enterprise plan and a demo"
_LEAD_BODY_2 = "Following up - can you send the enterprise pricing and set up a demo?"


def _pycore_app_engine(db_engine):
    """Build an engine to db_engine's own test DB, authenticated as pycore_app."""
    url = db_engine.url.set(
        drivername="postgresql+asyncpg",
        username="pycore_app",
        password=_PYCORE_APP_PASSWORD,
    )
    return create_async_engine(url.render_as_string(hide_password=False))


@pytest_asyncio.fixture
async def wired_app_db(db_engine):
    """Point shared.db.session at the real test DB, connected as pycore_app.

    _async_score_and_suggest opens its own sessions via get_async_session(),
    which reads shared.db.session's module-level _session_factory — not the
    rollback-per-test db_session fixture. It also opens and commits several
    independent sessions within a single call, so one wrapping transaction
    (what db_session gives you) would not fit; this mirrors
    test_rls_isolation.py's approach of a separate, real, committing engine.
    """
    engine = _pycore_app_engine(db_engine)
    prev_engine = db_session_module._engine
    prev_factory = db_session_module._session_factory
    db_session_module._engine = engine
    db_session_module._session_factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        yield
    finally:
        db_session_module._engine = prev_engine
        db_session_module._session_factory = prev_factory
        await engine.dispose()


@pytest_asyncio.fixture
async def seeded_lead_messages(db_engine):
    """Seed one tenant + two inbound DMs from the same sender, both lead-worthy."""
    org_id = uuid.uuid4()
    sender_id = "ig_sender_42"
    msg_id_1, msg_id_2 = uuid.uuid4(), uuid.uuid4()

    async with db_engine.begin() as conn:
        await conn.execute(
            text("INSERT INTO tenants (id, name) VALUES (:id, 'Lead Dedup Test Org')"),
            {"id": str(org_id)},
        )
        for msg_id, platform_msg_id, body in (
            (msg_id_1, "ig_msg_1", _LEAD_BODY_1),
            (msg_id_2, "ig_msg_2", _LEAD_BODY_2),
        ):
            await conn.execute(
                text(
                    "INSERT INTO inbox_messages "
                    "(id, org_id, platform, message_type, status, platform_message_id, "
                    " sender_platform_id, sender_name, body, created_at, updated_at) "
                    "VALUES (:id, :org_id, 'instagram', 'dm', 'unread', :platform_msg_id, "
                    " :sender_id, 'Test Lead', :body, now(), now())"
                ),
                {
                    "id": str(msg_id),
                    "org_id": str(org_id),
                    "platform_msg_id": platform_msg_id,
                    "sender_id": sender_id,
                    "body": body,
                },
            )

    try:
        yield org_id, sender_id, msg_id_1, msg_id_2
    finally:
        async with db_engine.begin() as conn:
            await conn.execute(text("DELETE FROM leads WHERE org_id = :id"), {"id": str(org_id)})
            await conn.execute(text("DELETE FROM ai_suggestions WHERE org_id = :id"), {"id": str(org_id)})
            await conn.execute(text("DELETE FROM inbox_messages WHERE org_id = :id"), {"id": str(org_id)})
            await conn.execute(text("DELETE FROM tenants WHERE id = :id"), {"id": str(org_id)})


def _mock_ai_boundaries():
    """Patch the LLM/Redis/broker boundaries _async_score_and_suggest touches.

    classify_intent_llm is left alone — with no OPENAI_API_KEY set it falls
    back to the deterministic keyword classifier, which is what drives
    label="lead" for the bodies used here.
    """
    return (
        patch("workers.tasks.ai.celery_app.send_task", MagicMock()),
        patch(
            "shared.ai.token_budget.check_and_consume_budget",
            AsyncMock(return_value=True),
        ),
        patch(
            "shared.ai.openai_client.generate_replies",
            AsyncMock(return_value=["Thanks for reaching out - here's our pricing info."]),
        ),
        patch(
            "workers.tasks.ai._worker_event_bus",
            MagicMock(return_value=MagicMock(publish=AsyncMock())),
        ),
    )


@pytest.mark.asyncio
async def test_two_lead_messages_from_same_sender_create_two_lead_rows(
    monkeypatch, db_engine, wired_app_db, seeded_lead_messages
):
    """The bug: on_conflict_do_update targeted a nonexistent constraint, so this
    call raised on every lead-worthy message. The fix must let both messages
    from the same sender persist as separate, append-only Lead rows."""
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    org_id, sender_id, msg_id_1, msg_id_2 = seeded_lead_messages

    _fixup_services_social_api_import()  # see docstring — works around migrations/env.py import hazards
    from workers.tasks.ai import _async_score_and_suggest

    p1, p2, p3, p4 = _mock_ai_boundaries()
    with p1, p2, p3, p4:
        result_1 = await _async_score_and_suggest(org_id=str(org_id), message_id=str(msg_id_1))
        result_2 = await _async_score_and_suggest(org_id=str(org_id), message_id=str(msg_id_2))

    assert result_1["status"] == "processed", result_1
    assert result_1["label"] == "lead", result_1
    assert result_2["status"] == "processed", result_2
    assert result_2["label"] == "lead", result_2

    async with db_engine.connect() as conn:
        rows = (
            await conn.execute(
                text(
                    "SELECT source_message_id, sender_platform_id, intent_label "
                    "FROM leads WHERE org_id = :id ORDER BY created_at"
                ),
                {"id": str(org_id)},
            )
        ).fetchall()

    assert len(rows) == 2, f"expected one lead row per message, got {rows!r}"
    assert {r.source_message_id for r in rows} == {msg_id_1, msg_id_2}
    assert all(r.sender_platform_id == sender_id for r in rows)
    assert all(r.intent_label == "lead" for r in rows)


@pytest.mark.asyncio
async def test_retrying_the_same_message_does_not_duplicate_the_lead_row(
    monkeypatch, db_engine, wired_app_db, seeded_lead_messages
):
    """A Celery retry re-running the same message_id (insert succeeded, XACK
    never fired) must not create a second lead row for that message — the
    exact case migration 012's uq_leads_source_message_id exists for."""
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    org_id, _sender_id, msg_id_1, _msg_id_2 = seeded_lead_messages

    _fixup_services_social_api_import()  # see docstring — works around migrations/env.py import hazards
    from workers.tasks.ai import _async_score_and_suggest

    p1, p2, p3, p4 = _mock_ai_boundaries()
    with p1, p2, p3, p4:
        await _async_score_and_suggest(org_id=str(org_id), message_id=str(msg_id_1))
        retry_result = await _async_score_and_suggest(org_id=str(org_id), message_id=str(msg_id_1))

    assert retry_result["status"] == "processed", retry_result

    async with db_engine.connect() as conn:
        count = (
            await conn.execute(
                text(
                    "SELECT count(*) FROM leads WHERE org_id = :id AND source_message_id = :msg_id"
                ),
                {"id": str(org_id), "msg_id": str(msg_id_1)},
            )
        ).scalar_one()

    assert count == 1, "retrying the same message_id must not create a duplicate lead row"
