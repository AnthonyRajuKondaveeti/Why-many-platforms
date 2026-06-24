"""test_token_budget.py — unit tests for shared.ai.token_budget.

Tests:
  • under budget → returns True, counter incremented
  • over budget  → returns False, counter unchanged
  • month boundary → new month key starts at 0 (TTL logic)
  • concurrent tasks → Lua script prevents over-spend (only one succeeds)
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

import pytest

ORG_ID = "test-org-abc123"
LIMIT = 100_000


# ── helpers ───────────────────────────────────────────────────────────────────

def _get_fake_redis():
    try:
        import fakeredis.aioredis as fakeredis_aio
        return fakeredis_aio.FakeRedis()
    except ImportError:
        pytest.skip("fakeredis not installed")


def _run(coro):
    return asyncio.get_event_loop().run_until_complete(coro)


# ── under budget → True, counter incremented ─────────────────────────────────

def test_under_budget_returns_true_and_increments():
    redis = _get_fake_redis()

    allowed = _run(
        __import__("shared.ai.token_budget", fromlist=["check_and_consume_budget"])
        .check_and_consume_budget(ORG_ID, 1_000, redis_client=redis, monthly_limit=LIMIT)
    )

    assert allowed is True

    # Verify counter was incremented
    from shared.ai.token_budget import get_current_usage
    usage = _run(get_current_usage(ORG_ID, redis_client=redis))
    assert usage == 1_000


# ── over budget → False, counter unchanged ───────────────────────────────────

def test_over_budget_returns_false_no_increment():
    from shared.ai.token_budget import check_and_consume_budget, get_current_usage

    redis = _get_fake_redis()

    # Fill budget to 99,500
    _run(check_and_consume_budget(ORG_ID, 99_500, redis_client=redis, monthly_limit=LIMIT))

    # Request 1,000 more → would push to 100,500 > 100,000
    allowed = _run(
        check_and_consume_budget(ORG_ID, 1_000, redis_client=redis, monthly_limit=LIMIT)
    )

    assert allowed is False

    # Counter must still be 99,500 — not incremented
    usage = _run(get_current_usage(ORG_ID, redis_client=redis))
    assert usage == 99_500


# ── exactly at limit → last token fits, one more doesn't ─────────────────────

def test_exactly_at_limit_boundary():
    from shared.ai.token_budget import check_and_consume_budget, get_current_usage

    redis = _get_fake_redis()

    # Consume exactly the limit
    ok1 = _run(check_and_consume_budget(ORG_ID, LIMIT, redis_client=redis, monthly_limit=LIMIT))
    assert ok1 is True

    # Any additional request must fail
    ok2 = _run(check_and_consume_budget(ORG_ID, 1, redis_client=redis, monthly_limit=LIMIT))
    assert ok2 is False


# ── month boundary → new key starts at 0 ─────────────────────────────────────

def test_different_month_uses_different_key():
    from shared.ai.token_budget import _budget_key

    jan = datetime(2026, 1, 15, tzinfo=timezone.utc)
    feb = datetime(2026, 2, 1, tzinfo=timezone.utc)

    key_jan = _budget_key(ORG_ID, now=jan)
    key_feb = _budget_key(ORG_ID, now=feb)

    assert key_jan == f"token_budget:{ORG_ID}:2026-01"
    assert key_feb == f"token_budget:{ORG_ID}:2026-02"
    assert key_jan != key_feb


def test_new_month_counter_starts_at_zero():
    """Simulate month rollover: February key is independent of January key."""
    from shared.ai.token_budget import _budget_key, check_and_consume_budget, get_current_usage

    redis = _get_fake_redis()
    jan = datetime(2026, 1, 15, tzinfo=timezone.utc)
    feb = datetime(2026, 2, 1, tzinfo=timezone.utc)

    # Fill January budget completely
    with patch("shared.ai.token_budget._budget_key", side_effect=lambda o, now=None: _budget_key(o, now=jan)):
        with patch("shared.ai.token_budget._end_of_month_ts", return_value=1738367999):
            _run(check_and_consume_budget(ORG_ID, LIMIT, redis_client=redis, monthly_limit=LIMIT))

    # February starts fresh — same org, zero usage
    with patch("shared.ai.token_budget._budget_key", side_effect=lambda o, now=None: _budget_key(o, now=feb)):
        with patch("shared.ai.token_budget._end_of_month_ts", return_value=1740787199):
            feb_ok = _run(check_and_consume_budget(ORG_ID, 1_000, redis_client=redis, monthly_limit=LIMIT))

    assert feb_ok is True


# ── concurrent tasks → only one can over-spend ───────────────────────────────

def test_concurrent_tasks_lua_prevents_overspend():
    """Two concurrent requests of 60k each against a 100k limit.
    The Lua script is atomic — only one can succeed."""
    from shared.ai.token_budget import check_and_consume_budget

    redis = _get_fake_redis()

    async def _run_both():
        results = await asyncio.gather(
            check_and_consume_budget(ORG_ID, 60_000, redis_client=redis, monthly_limit=LIMIT),
            check_and_consume_budget(ORG_ID, 60_000, redis_client=redis, monthly_limit=LIMIT),
        )
        return results

    results = asyncio.get_event_loop().run_until_complete(_run_both())

    # Exactly one True and one False — combined 120k would exceed 100k
    assert sorted(results) == [False, True]


# ── generate_suggestion_task: budget gate integration ────────────────────────

def test_generate_suggestion_skips_on_exhausted_budget():
    """When check_and_consume_budget returns False, task returns budget_exhausted
    and the LLM is never called."""
    import uuid
    from unittest.mock import AsyncMock, MagicMock, patch

    org_id = str(uuid.uuid4())
    msg_id = str(uuid.uuid4())

    session = AsyncMock()
    session.__aenter__ = AsyncMock(return_value=session)
    session.__aexit__ = AsyncMock(return_value=False)
    session.commit = AsyncMock()
    msg_row = MagicMock()
    msg_row.body = "I need pricing info"
    fetch_result = MagicMock()
    fetch_result.fetchone.return_value = msg_row
    session.execute = AsyncMock(return_value=fetch_result)

    mock_event_bus = AsyncMock()
    mock_event_bus.publish = AsyncMock()

    with (
        patch("shared.db.session.init_db"),
        patch("shared.db.rls.set_rls_context", new_callable=AsyncMock),
        patch("shared.db.session.get_async_session", return_value=session),
        patch("shared.rag.pipeline.build_context", new_callable=AsyncMock, return_value=""),
        patch("shared.ai.token_budget.check_and_consume_budget", new_callable=AsyncMock, return_value=False),
        patch("shared.core.eventbus.factory.get_event_bus", return_value=mock_event_bus),
        patch("shared.observability.metrics.AI_BUDGET_EXHAUSTED_TOTAL"),
        patch("shared.ai.openai_client.generate_reply") as mock_llm,
    ):
        from workers.tasks.ai import generate_suggestion_task
        result = generate_suggestion_task.apply(
            kwargs={"org_id": org_id, "message_id": msg_id}
        )

    assert not result.failed(), result.result
    assert result.result["status"] == "budget_exhausted"

    # LLM was never called
    mock_llm.assert_not_called()

    # Budget exhausted event was published
    mock_event_bus.publish.assert_called_once()
    event = mock_event_bus.publish.call_args[0][1]
    from shared.core.eventbus.schemas import TOPIC_AI_BUDGET_EXHAUSTED
    assert event.event_type == TOPIC_AI_BUDGET_EXHAUSTED


def test_generate_suggestion_proceeds_when_budget_ok():
    """When check_and_consume_budget returns True, the LLM is called normally."""
    import uuid
    from unittest.mock import AsyncMock, MagicMock, patch

    org_id = str(uuid.uuid4())
    msg_id = str(uuid.uuid4())

    session = AsyncMock()
    session.__aenter__ = AsyncMock(return_value=session)
    session.__aexit__ = AsyncMock(return_value=False)
    session.commit = AsyncMock()
    msg_row = MagicMock()
    msg_row.body = "I need pricing info"
    fetch_result = MagicMock()
    fetch_result.fetchone.return_value = msg_row
    insert_result = MagicMock()
    session.execute = AsyncMock(side_effect=[fetch_result, insert_result])

    mock_event_bus = AsyncMock()
    mock_event_bus.publish = AsyncMock()

    async def _yield_text(*a, **kw):
        yield "Here is our pricing."

    with (
        patch("shared.db.session.init_db"),
        patch("shared.db.rls.set_rls_context", new_callable=AsyncMock),
        patch("shared.db.session.get_async_session", return_value=session),
        patch("shared.rag.pipeline.build_context", new_callable=AsyncMock, return_value=""),
        patch("shared.ai.token_budget.check_and_consume_budget", new_callable=AsyncMock, return_value=True),
        patch("shared.core.eventbus.factory.get_event_bus", return_value=mock_event_bus),
        patch("shared.observability.metrics.AI_SUGGESTION_LATENCY"),
        patch("shared.ai.openai_client.generate_reply", new=_yield_text),
    ):
        from workers.tasks.ai import generate_suggestion_task
        result = generate_suggestion_task.apply(
            kwargs={"org_id": org_id, "message_id": msg_id}
        )

    assert not result.failed(), result.result
    assert result.result["status"] == "generated"
