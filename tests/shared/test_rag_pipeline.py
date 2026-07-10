"""test_rag_pipeline.py — unit tests for shared.rag.pipeline.build_context.

Test cases
──────────
1. accepted_only      — only accepted=TRUE suggestions appear in context
2. cross_org_blocked  — RLS: neighbour query binds org_id (prevents cross-org rows)
3. empty_history      — no accepted suggestions → context is "" not an error
4. db_error           — any DB exception → context is "" (graceful degradation)
5. embed_failure      — zero vector → "" with zero DB calls (session never opened)
6. format_structure   — returned string contains "Customer:" and "Reply:" labels
7. body_not_refetched — embed_text receives the caller-supplied body; no SELECT fired
"""

from __future__ import annotations

import asyncio
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

ORG_ID = str(uuid.uuid4())
MSG_ID = str(uuid.uuid4())

_REAL_VECTOR = [0.1] * 1536
_ZERO_VECTOR = [0.0] * 1536
_BODY = "I want to know the pricing"


def _run(coro):
    """Run a coroutine synchronously — avoids pytest-asyncio dependency."""
    return asyncio.get_event_loop().run_until_complete(coro)


def _make_session(neighbour_rows: list) -> AsyncMock:
    """Mock session for the new single-session pipeline.

    execute[0] → upsert result   (INSERT INTO message_embeddings — result unused)
    execute[1] → neighbour result (SELECT … ORDER BY embedding <=> …)
    """
    session = AsyncMock()
    session.__aenter__ = AsyncMock(return_value=session)
    session.__aexit__ = AsyncMock(return_value=False)
    session.commit = AsyncMock()

    upsert_result = MagicMock()           # result of upsert — not inspected by caller

    neighbour_result = MagicMock()
    neighbour_result.fetchall.return_value = neighbour_rows

    session.execute = AsyncMock(side_effect=[upsert_result, neighbour_result])
    return session


# ── accepted_only ─────────────────────────────────────────────────────────────

def test_context_contains_only_accepted_suggestions():
    """SQL filters accepted=TRUE; verify context contains accepted replies."""
    neighbour_row = MagicMock()
    neighbour_row.message_body = "What is the cost?"
    neighbour_row.suggestion_text = "Our plans start at $29/month."

    session = _make_session([neighbour_row])

    with (
        patch("shared.rag.pipeline.embed_text", return_value=_REAL_VECTOR),
        patch("shared.rag.pipeline.set_rls_context", new_callable=AsyncMock),
        patch("shared.rag.pipeline.get_async_session", return_value=session),
    ):
        from shared.rag.pipeline import build_context
        context = _run(build_context(ORG_ID, MSG_ID, _BODY))

    assert "What is the cost?" in context
    assert "$29/month" in context

    # The second execute call is the neighbour query — verify it contains the
    # accepted filter (ensures SQL hasn't accidentally dropped the WHERE clause).
    neighbour_call = session.execute.call_args_list[1]
    assert "accepted" in str(neighbour_call[0][0])


# ── cross_org_blocked ─────────────────────────────────────────────────────────

def test_cross_org_embeddings_never_returned():
    """Neighbour query binds org_id so DB-level RLS blocks cross-org rows."""
    session = _make_session([])   # empty — simulates RLS filtering everything out

    with (
        patch("shared.rag.pipeline.embed_text", return_value=_REAL_VECTOR),
        patch("shared.rag.pipeline.set_rls_context", new_callable=AsyncMock),
        patch("shared.rag.pipeline.get_async_session", return_value=session),
    ):
        from shared.rag.pipeline import build_context
        context = _run(build_context(ORG_ID, MSG_ID, _BODY))

    assert context == ""

    # org_id must be a bound param in the neighbour query (execute[1]).
    neighbour_call = session.execute.call_args_list[1]
    bound_params = neighbour_call[0][1]
    assert bound_params["org_id"] == ORG_ID


# ── empty_history ─────────────────────────────────────────────────────────────

def test_empty_history_returns_empty_string_not_error():
    """No accepted suggestions yet → context="" with no exception raised."""
    session = _make_session([])

    with (
        patch("shared.rag.pipeline.embed_text", return_value=_REAL_VECTOR),
        patch("shared.rag.pipeline.set_rls_context", new_callable=AsyncMock),
        patch("shared.rag.pipeline.get_async_session", return_value=session),
    ):
        from shared.rag.pipeline import build_context
        context = _run(build_context(ORG_ID, MSG_ID, _BODY))

    assert context == ""


# ── db_error ──────────────────────────────────────────────────────────────────

def test_db_error_returns_empty_string_not_exception():
    """Any DB exception is caught and returns "" — AI task degrades gracefully."""
    session = AsyncMock()
    session.__aenter__ = AsyncMock(return_value=session)
    session.__aexit__ = AsyncMock(return_value=False)
    session.execute = AsyncMock(side_effect=Exception("connection refused"))

    with (
        patch("shared.rag.pipeline.embed_text", return_value=_REAL_VECTOR),
        patch("shared.rag.pipeline.set_rls_context", new_callable=AsyncMock),
        patch("shared.rag.pipeline.get_async_session", return_value=session),
    ):
        from shared.rag.pipeline import build_context
        context = _run(build_context(ORG_ID, MSG_ID, _BODY))

    assert context == ""


# ── embed_failure (zero vector) ───────────────────────────────────────────────

def test_zero_vector_skips_db_entirely():
    """Zero embedding vector → build_context returns "" without opening a DB session."""
    session = AsyncMock()

    with (
        patch("shared.rag.pipeline.embed_text", return_value=_ZERO_VECTOR),
        patch("shared.rag.pipeline.get_async_session", return_value=session),
    ):
        from shared.rag.pipeline import build_context
        context = _run(build_context(ORG_ID, MSG_ID, _BODY))

    assert context == ""
    # get_async_session may have been returned but the context manager must
    # never have been entered — no DB round-trips at all.
    session.execute.assert_not_called()


# ── format_structure ──────────────────────────────────────────────────────────

def test_context_format_contains_customer_and_reply_labels():
    """Formatted context uses numbered 'Customer:' / 'Reply:' labels."""
    neighbour = MagicMock()
    neighbour.message_body = "How much?"
    neighbour.suggestion_text = "Plans from $29."

    session = _make_session([neighbour])

    with (
        patch("shared.rag.pipeline.embed_text", return_value=_REAL_VECTOR),
        patch("shared.rag.pipeline.set_rls_context", new_callable=AsyncMock),
        patch("shared.rag.pipeline.get_async_session", return_value=session),
    ):
        from shared.rag.pipeline import build_context
        context = _run(build_context(ORG_ID, MSG_ID, _BODY))

    assert "Customer:" in context
    assert "Reply:" in context
    assert "How much?" in context
    assert "Plans from $29." in context


# ── body_not_refetched ────────────────────────────────────────────────────────

def test_body_passed_to_embed_text_not_fetched_from_db():
    """embed_text receives the body argument — no extra SELECT for message text.

    The AI task already holds the body in memory after step 1.  build_context()
    must use that value directly and issue exactly 2 execute calls:
      [0] INSERT INTO message_embeddings (upsert)
      [1] SELECT neighbours
    Any additional call would indicate a redundant DB round-trip.
    """
    unique_body = "unique body text " + str(uuid.uuid4())
    session = _make_session([])

    with (
        patch("shared.rag.pipeline.embed_text", return_value=_REAL_VECTOR) as mock_embed,
        patch("shared.rag.pipeline.set_rls_context", new_callable=AsyncMock),
        patch("shared.rag.pipeline.get_async_session", return_value=session),
    ):
        from shared.rag.pipeline import build_context
        _run(build_context(ORG_ID, MSG_ID, unique_body))

    # embed_text must be called with the exact body that was passed in
    mock_embed.assert_called_once_with(unique_body)

    # Exactly 2 execute calls: upsert + neighbour query.
    # A count of 3+ would mean a SELECT for the body is still happening.
    assert session.execute.call_count == 2
