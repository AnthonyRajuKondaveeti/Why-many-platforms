"""test_generate_suggestion.py — tests for generate_suggestion_task.

Tests:
  • valid message → ai_suggestions row inserted, event published
  • API down (empty suggestion) → task completes without error, no DB insert
  • suggestion text never logged at INFO or above
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

ORG_ID = str(uuid.uuid4())
MSG_ID = str(uuid.uuid4())
SUGGESTION_TEXT = "Thank you for reaching out! Our plans start at $29/month."


def _make_session(body: str | None = "What is the price?"):
    """Mock async session returning a message row."""
    session = AsyncMock()
    session.__aenter__ = AsyncMock(return_value=session)
    session.__aexit__ = AsyncMock(return_value=False)
    session.commit = AsyncMock()

    row = MagicMock()
    row.body = body

    fetch_result = MagicMock()
    fetch_result.fetchone.return_value = row if body is not None else None

    insert_result = MagicMock()

    session.execute = AsyncMock(side_effect=[fetch_result, insert_result])
    return session


async def _yield_suggestion(*args, **kwargs):
    yield SUGGESTION_TEXT


async def _yield_empty(*args, **kwargs):
    yield ""


# ── valid message → row inserted + event published ────────────────────────────

def test_generate_suggestion_creates_row_and_publishes_event():
    session = _make_session()
    mock_event_bus = AsyncMock()
    mock_event_bus.publish = AsyncMock()

    with (
        patch("shared.db.session.init_db"),
        patch("shared.db.rls.set_rls_context", new_callable=AsyncMock),
        patch("shared.db.session.get_async_session", return_value=session),
        patch("shared.rag.pipeline.build_context", new_callable=AsyncMock, return_value="context"),
        patch("shared.ai.openai_client.generate_reply", new=_yield_suggestion),
        patch("shared.core.eventbus.factory.get_event_bus", return_value=mock_event_bus),
        patch("shared.observability.metrics.AI_SUGGESTION_LATENCY"),
    ):
        from workers.tasks.ai import generate_suggestion_task
        result = generate_suggestion_task.apply(
            kwargs={"org_id": ORG_ID, "message_id": MSG_ID}
        )

    assert not result.failed(), result.result
    r = result.result
    assert r["status"] == "generated"
    assert "suggestion_id" in r

    # DB INSERT was called (second execute call on the session)
    insert_call = session.execute.call_args_list[1]
    sql_text = str(insert_call[0][0]).lower()
    assert "ai_suggestions" in sql_text

    # Event was published
    mock_event_bus.publish.assert_called_once()
    call_args = mock_event_bus.publish.call_args
    event = call_args[0][1]
    assert event.payload["message_id"] == MSG_ID


# ── API down → no DB insert, task completes cleanly ──────────────────────────

def test_api_down_no_suggestion_row_task_succeeds():
    session = _make_session()

    with (
        patch("shared.db.session.init_db"),
        patch("shared.db.rls.set_rls_context", new_callable=AsyncMock),
        patch("shared.db.session.get_async_session", return_value=session),
        patch("shared.rag.pipeline.build_context", new_callable=AsyncMock, return_value=""),
        patch("shared.ai.openai_client.generate_reply", new=_yield_empty),
        patch("shared.core.eventbus.factory.get_event_bus"),
    ):
        from workers.tasks.ai import generate_suggestion_task
        result = generate_suggestion_task.apply(
            kwargs={"org_id": ORG_ID, "message_id": MSG_ID}
        )

    assert not result.failed(), result.result
    assert result.result["status"] == "api_unavailable"

    # Only one execute call (the message fetch) — no INSERT
    assert session.execute.call_count == 1


# ── suggestion text never logged at INFO or above ─────────────────────────────

def test_suggestion_text_never_logged(caplog):
    """The suggestion text itself must not appear in INFO-level logs."""
    session = _make_session()
    mock_event_bus = AsyncMock()
    mock_event_bus.publish = AsyncMock()

    with (
        caplog.at_level(logging.INFO),
        patch("shared.db.session.init_db"),
        patch("shared.db.rls.set_rls_context", new_callable=AsyncMock),
        patch("shared.db.session.get_async_session", return_value=session),
        patch("shared.rag.pipeline.build_context", new_callable=AsyncMock, return_value=""),
        patch("shared.ai.openai_client.generate_reply", new=_yield_suggestion),
        patch("shared.core.eventbus.factory.get_event_bus", return_value=mock_event_bus),
        patch("shared.observability.metrics.AI_SUGGESTION_LATENCY"),
    ):
        from workers.tasks.ai import generate_suggestion_task
        generate_suggestion_task.apply(
            kwargs={"org_id": ORG_ID, "message_id": MSG_ID}
        )

    assert SUGGESTION_TEXT not in caplog.text
