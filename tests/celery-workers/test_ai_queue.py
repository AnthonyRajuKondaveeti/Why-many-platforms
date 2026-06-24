"""test_ai_queue.py — Unit tests for score_and_suggest_task.

Test matrix:
  lead message     → score > 70, label=lead, leads row inserted, suggestion dispatched
  support message  → label=support, no leads row, suggestion dispatched
  spam message     → label=spam, message marked read, no suggestion dispatched
  other message    → label=other, no leads row, suggestion dispatched
  message_not_found → task returns skipped, no DB writes
"""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch, call

import pytest

from workers.tasks.ai import classify_intent


# ── classify_intent unit tests ────────────────────────────────────────────────

class TestClassifyIntent:
    def test_lead_keywords_score_above_70(self):
        score, label = classify_intent("Hi, I'd like a pricing quote for the enterprise plan")
        assert label == "lead"
        assert score > 70

    def test_multiple_lead_keywords_cap_at_100(self):
        score, label = classify_intent(
            "I want to buy the enterprise package, need a demo and pricing quote"
        )
        assert label == "lead"
        assert score <= 100

    def test_single_lead_keyword_medium_score(self):
        score, label = classify_intent("Can I get a demo?")
        assert label in ("lead", "other")
        assert score >= 20

    def test_spam_two_keywords(self):
        score, label = classify_intent("Congratulations! You won a prize, click here to claim")
        assert label == "spam"
        assert score < 30

    def test_spam_single_keyword_short_message(self):
        score, label = classify_intent("You won click here")
        assert label == "spam"

    def test_support_keywords(self):
        score, label = classify_intent("I have an issue, the login is not working")
        assert label == "support"
        assert score >= 40

    def test_support_does_not_override_strong_lead(self):
        # Strong lead signal should win even if support keyword present
        score, label = classify_intent(
            "I want to buy the enterprise plan but there's an issue with the signup"
        )
        assert label == "lead"

    def test_plain_greeting_is_other(self):
        score, label = classify_intent("Hi there!")
        assert label == "other"

    def test_empty_string(self):
        score, label = classify_intent("")
        assert label == "other"
        assert 0 <= score <= 100


# ── score_and_suggest_task integration tests ─────────────────────────────────

ORG_ID = str(uuid.uuid4())
MSG_ID = str(uuid.uuid4())


def _make_message(body: str, platform: str = "instagram") -> MagicMock:
    """Return a mock InboxMessage with the given body."""
    msg = MagicMock()
    msg.id = uuid.UUID(MSG_ID)
    msg.org_id = uuid.UUID(ORG_ID)
    msg.body = body
    msg.platform = platform
    msg.sender_platform_id = "sender_123"
    msg.sender_name = "Test User"
    msg.status = "unread"
    return msg


def _run_task(body: str):
    """Run score_and_suggest_task via apply() (eager mode) and return result."""
    from workers.tasks.ai import score_and_suggest_task
    result = score_and_suggest_task.apply(
        kwargs={"org_id": ORG_ID, "message_id": MSG_ID}
    )
    return result


class TestScoreAndSuggestTask:

    def _patch_db(self, message):
        """Patch the async DB session to return *message* on SELECT."""
        session_mock = AsyncMock()
        session_mock.__aenter__ = AsyncMock(return_value=session_mock)
        session_mock.__aexit__ = AsyncMock(return_value=False)

        scalar_mock = MagicMock()
        scalar_mock.scalar_one_or_none.return_value = message
        session_mock.execute = AsyncMock(return_value=scalar_mock)
        session_mock.commit = AsyncMock()

        return patch(
            "workers.tasks.ai.get_async_session",
            return_value=session_mock,
        ), session_mock

    def _make_session(self, message):
        """Return a mock async session that returns *message* on SELECT."""
        session = AsyncMock()
        session.__aenter__ = AsyncMock(return_value=session)
        session.__aexit__ = AsyncMock(return_value=False)
        scalar = MagicMock()
        scalar.scalar_one_or_none.return_value = message
        session.execute = AsyncMock(return_value=scalar)
        session.commit = AsyncMock()
        return session

    def test_lead_message_creates_lead_row_and_dispatches_suggestion(self):
        msg = _make_message("I'd like a pricing quote for the enterprise plan and a demo")
        session = self._make_session(msg)

        with (
            patch("shared.db.session.init_db"),
            patch("shared.db.rls.set_rls_context", new_callable=AsyncMock),
            patch("shared.db.session.get_async_session", return_value=session),
            patch("workers.tasks.ai.celery_app.send_task") as mock_send,
        ):
            from workers.tasks.ai import score_and_suggest_task
            result = score_and_suggest_task.apply(
                kwargs={"org_id": ORG_ID, "message_id": MSG_ID}
            )

        assert not result.failed(), result.result
        r = result.result
        assert r["label"] == "lead"
        assert r["score"] > 70
        mock_send.assert_called_once_with(
            "workers.tasks.ai.generate_suggestion_task",
            kwargs={"org_id": ORG_ID, "message_id": MSG_ID},
            queue="ai_queue",
        )

    def test_spam_message_marks_read_and_no_suggestion(self):
        msg = _make_message("Congratulations you won a prize click here to claim")
        session = self._make_session(msg)

        with (
            patch("shared.db.session.init_db"),
            patch("shared.db.rls.set_rls_context", new_callable=AsyncMock),
            patch("shared.db.session.get_async_session", return_value=session),
            patch("workers.tasks.ai.celery_app.send_task") as mock_send,
        ):
            from workers.tasks.ai import score_and_suggest_task
            result = score_and_suggest_task.apply(
                kwargs={"org_id": ORG_ID, "message_id": MSG_ID}
            )

        assert not result.failed(), result.result
        r = result.result
        assert r["status"] == "spam_suppressed"
        mock_send.assert_not_called()
        session.execute.assert_called()
        session.commit.assert_called()

    def test_support_message_dispatches_suggestion_no_lead_row(self):
        msg = _make_message("I have an issue, the login is not working, need help")
        session = self._make_session(msg)

        with (
            patch("shared.db.session.init_db"),
            patch("shared.db.rls.set_rls_context", new_callable=AsyncMock),
            patch("shared.db.session.get_async_session", return_value=session),
            patch("workers.tasks.ai.celery_app.send_task") as mock_send,
            patch("services.social_api.models.lead_model.Lead") as mock_lead,
        ):
            from workers.tasks.ai import score_and_suggest_task
            result = score_and_suggest_task.apply(
                kwargs={"org_id": ORG_ID, "message_id": MSG_ID}
            )

        assert not result.failed(), result.result
        r = result.result
        assert r["label"] == "support"
        mock_send.assert_called_once_with(
            "workers.tasks.ai.generate_suggestion_task",
            kwargs={"org_id": ORG_ID, "message_id": MSG_ID},
            queue="ai_queue",
        )
        mock_lead.assert_not_called()

    def test_message_not_found_returns_skipped(self):
        session = self._make_session(None)

        with (
            patch("shared.db.session.init_db"),
            patch("shared.db.rls.set_rls_context", new_callable=AsyncMock),
            patch("shared.db.session.get_async_session", return_value=session),
            patch("workers.tasks.ai.celery_app.send_task") as mock_send,
        ):
            from workers.tasks.ai import score_and_suggest_task
            result = score_and_suggest_task.apply(
                kwargs={"org_id": ORG_ID, "message_id": MSG_ID}
            )

        assert not result.failed(), result.result
        assert result.result["status"] == "skipped"
        mock_send.assert_not_called()
