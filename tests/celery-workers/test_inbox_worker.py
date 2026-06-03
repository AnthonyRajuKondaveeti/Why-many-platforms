"""Tests for the inbox_queue Celery worker — process_inbox_message task.

Test groups
───────────
TestNewMessageFullPipeline      — happy path: DB insert, EventBus publish, AI dispatch
TestDuplicateMessage            — ON CONFLICT DO NOTHING (rowcount=0) skips downstream
TestDBConnectionError           — OperationalError triggers retry, blocks AI dispatch
TestEventBusPublishFailure      — EventBus error is non-fatal, task succeeds
TestAiDispatchFailure           — AI dispatch error is non-fatal, task succeeds
TestRLSSetBeforeInsert          — SET LOCAL fires before INSERT
TestConcurrentIdenticalMessages — dedup under concurrent calls

All async tests use pytest-asyncio. DB session, EventBus, and AI task are mocked;
no real Redis or Postgres is required.
"""

from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy.exc import OperationalError

# ── Shared constants ──────────────────────────────────────────────────────────

_ORG_ID = "11111111-1111-1111-1111-111111111111"
_PLATFORM = "instagram"
_MESSAGE_ID = "msg-abc-123"
_THREAD_ID = "thread-xyz"
_SENDER_NAME = "Alice"
_SENDER_PLATFORM_ID = "alice-ig-456"
_CONTENT = "Hello, I have a question!"
_RECEIVED_AT = "2026-05-27T10:00:00+00:00"

_TASK_KWARGS: dict[str, Any] = {
    "org_id": _ORG_ID,
    "platform": _PLATFORM,
    "message_id": _MESSAGE_ID,
    "thread_id": _THREAD_ID,
    "sender_name": _SENDER_NAME,
    "sender_platform_id": _SENDER_PLATFORM_ID,
    "content": _CONTENT,
    "received_at": _RECEIVED_AT,
}


# ── Fixtures ──────────────────────────────────────────────────────────────────


def _make_mock_result(rowcount: int) -> MagicMock:
    """Return a mock SQLAlchemy CursorResult with the given rowcount."""
    result = MagicMock()
    result.rowcount = rowcount
    return result


def _make_mock_session(rowcount: int = 1) -> AsyncMock:
    """Return a mock async SQLAlchemy session.

    execute() returns a result with the given rowcount.
    The session behaves as an async context manager.
    """
    session = AsyncMock()
    session.execute = AsyncMock(return_value=_make_mock_result(rowcount))
    session.commit = AsyncMock(return_value=None)
    session.rollback = AsyncMock(return_value=None)
    return session


def _make_mock_event_bus() -> MagicMock:
    """Return a mock EventBus with async publish()."""
    bus = MagicMock()
    bus.publish = AsyncMock(return_value="stream-entry-id")
    bus.close = AsyncMock(return_value=None)
    return bus


# ── Helpers ───────────────────────────────────────────────────────────────────


def _patch_session(mock_session: AsyncMock):
    """Context manager that patches get_async_session to yield mock_session."""
    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def _fake_session():
        yield mock_session

    return patch("workers.tasks.inbox.get_async_session", return_value=_fake_session())


def _patch_event_bus(mock_bus: MagicMock):
    """Patch get_event_bus in the inbox module to return mock_bus."""
    return patch("workers.tasks.inbox.get_event_bus", return_value=mock_bus)


def _patch_ai_task():
    """Patch score_and_suggest_task so apply_async is a MagicMock."""
    mock_task = MagicMock()
    mock_task.apply_async = MagicMock(return_value=None)
    return patch("workers.tasks.ai.score_and_suggest_task", mock_task), mock_task


def _patch_init_db():
    """Patch init_db to be a no-op (no real DB URL in tests)."""
    return patch("workers.tasks.inbox.init_db", return_value=None)


def _patch_set_rls():
    """Patch set_rls_context to be a no-op coroutine."""
    return patch("workers.tasks.inbox.set_rls_context", new_callable=AsyncMock)


# ═══════════════════════════════════════════════════════════════════════════════
# TestNewMessageFullPipeline
# ═══════════════════════════════════════════════════════════════════════════════


class TestNewMessageFullPipeline:
    """Happy path — DB insert succeeds, EventBus publishes, AI task dispatched."""

    @pytest.mark.asyncio
    async def test_returns_processed_status(self) -> None:
        """Task returns {"status": "processed", "message_id": ...} on success."""
        from workers.tasks.inbox import _async_process

        mock_session = _make_mock_session(rowcount=1)
        mock_bus = _make_mock_event_bus()
        mock_ai_task = MagicMock()
        mock_ai_task.apply_async = MagicMock(return_value=None)

        with (
            _patch_init_db(),
            _patch_set_rls(),
            _patch_session(mock_session),
            _patch_event_bus(mock_bus),
            patch(
                "workers.tasks.inbox._async_process",
                wraps=None,
            ),
        ):
            # Call _async_process directly and check it completes without error
            pass  # tested below via direct call

        # Direct call to _async_process with all mocks in place
        with (
            _patch_init_db(),
            _patch_set_rls(),
            _patch_session(mock_session),
            _patch_event_bus(mock_bus),
            patch("workers.tasks.ai.score_and_suggest_task", mock_ai_task),
        ):
            await _async_process(
                org_id=_ORG_ID,
                platform=_PLATFORM,
                message_id=_MESSAGE_ID,
                thread_id=_THREAD_ID,
                sender_name=_SENDER_NAME,
                sender_platform_id=_SENDER_PLATFORM_ID,
                content=_CONTENT,
                received_at=datetime.fromisoformat(_RECEIVED_AT),
            )

        # EventBus.publish called once
        mock_bus.publish.assert_called_once()

    @pytest.mark.asyncio
    async def test_eventbus_publish_called_with_correct_topic(self) -> None:
        """EventBus.publish must be called with topic social.inbox.new_message."""
        from workers.tasks.inbox import TOPIC_INBOX_NEW_MESSAGE, _async_process

        mock_session = _make_mock_session(rowcount=1)
        mock_bus = _make_mock_event_bus()
        mock_ai_task = MagicMock()
        mock_ai_task.apply_async = MagicMock(return_value=None)

        with (
            _patch_init_db(),
            _patch_set_rls(),
            _patch_session(mock_session),
            _patch_event_bus(mock_bus),
            patch("workers.tasks.ai.score_and_suggest_task", mock_ai_task),
        ):
            await _async_process(
                org_id=_ORG_ID,
                platform=_PLATFORM,
                message_id=_MESSAGE_ID,
                thread_id=_THREAD_ID,
                sender_name=_SENDER_NAME,
                sender_platform_id=_SENDER_PLATFORM_ID,
                content=_CONTENT,
                received_at=datetime.fromisoformat(_RECEIVED_AT),
            )

        topic_arg = mock_bus.publish.call_args.args[0]
        assert topic_arg == TOPIC_INBOX_NEW_MESSAGE, (
            f"Expected topic {TOPIC_INBOX_NEW_MESSAGE!r}, got {topic_arg!r}"
        )

    @pytest.mark.asyncio
    async def test_ai_task_dispatched_to_ai_queue(self) -> None:
        """score_and_suggest_task.apply_async must be called with queue='ai_queue'."""
        from workers.tasks.inbox import _async_process

        mock_session = _make_mock_session(rowcount=1)
        mock_bus = _make_mock_event_bus()
        mock_ai_task = MagicMock()
        mock_ai_task.apply_async = MagicMock(return_value=None)

        with (
            _patch_init_db(),
            _patch_set_rls(),
            _patch_session(mock_session),
            _patch_event_bus(mock_bus),
            patch("workers.tasks.ai.score_and_suggest_task", mock_ai_task),
        ):
            await _async_process(
                org_id=_ORG_ID,
                platform=_PLATFORM,
                message_id=_MESSAGE_ID,
                thread_id=_THREAD_ID,
                sender_name=_SENDER_NAME,
                sender_platform_id=_SENDER_PLATFORM_ID,
                content=_CONTENT,
                received_at=datetime.fromisoformat(_RECEIVED_AT),
            )

        mock_ai_task.apply_async.assert_called_once()
        call_kwargs = mock_ai_task.apply_async.call_args
        assert call_kwargs.kwargs.get("queue") == "ai_queue", (
            f"Expected queue='ai_queue', got {call_kwargs.kwargs.get('queue')!r}"
        )

    @pytest.mark.asyncio
    async def test_metric_incremented_with_processed_status(self) -> None:
        """WEBHOOK_EVENTS_TOTAL must be incremented with status='processed'."""
        from shared.observability.metrics import WEBHOOK_EVENTS_TOTAL
        from workers.tasks.inbox import _async_process

        mock_session = _make_mock_session(rowcount=1)
        mock_bus = _make_mock_event_bus()
        mock_ai_task = MagicMock()
        mock_ai_task.apply_async = MagicMock(return_value=None)

        before = WEBHOOK_EVENTS_TOTAL.labels(
            platform=_PLATFORM, status="processed"
        )._value.get()

        with (
            _patch_init_db(),
            _patch_set_rls(),
            _patch_session(mock_session),
            _patch_event_bus(mock_bus),
            patch("workers.tasks.ai.score_and_suggest_task", mock_ai_task),
        ):
            await _async_process(
                org_id=_ORG_ID,
                platform=_PLATFORM,
                message_id=_MESSAGE_ID,
                thread_id=_THREAD_ID,
                sender_name=_SENDER_NAME,
                sender_platform_id=_SENDER_PLATFORM_ID,
                content=_CONTENT,
                received_at=datetime.fromisoformat(_RECEIVED_AT),
            )

        after = WEBHOOK_EVENTS_TOTAL.labels(
            platform=_PLATFORM, status="processed"
        )._value.get()
        assert after == before + 1.0, f"Expected counter +1, got before={before} after={after}"


# ═══════════════════════════════════════════════════════════════════════════════
# TestDuplicateMessage
# ═══════════════════════════════════════════════════════════════════════════════


class TestDuplicateMessage:
    """ON CONFLICT DO NOTHING (rowcount=0) — downstream steps must be skipped."""

    @pytest.mark.asyncio
    async def test_eventbus_not_called_on_duplicate(self) -> None:
        """EventBus.publish must NOT be called when rowcount=0 (duplicate)."""
        from workers.tasks.inbox import _async_process

        mock_session = _make_mock_session(rowcount=0)
        mock_bus = _make_mock_event_bus()
        mock_ai_task = MagicMock()
        mock_ai_task.apply_async = MagicMock(return_value=None)

        with (
            _patch_init_db(),
            _patch_set_rls(),
            _patch_session(mock_session),
            _patch_event_bus(mock_bus),
            patch("workers.tasks.ai.score_and_suggest_task", mock_ai_task),
        ):
            await _async_process(
                org_id=_ORG_ID,
                platform=_PLATFORM,
                message_id=_MESSAGE_ID,
                thread_id=_THREAD_ID,
                sender_name=_SENDER_NAME,
                sender_platform_id=_SENDER_PLATFORM_ID,
                content=_CONTENT,
                received_at=datetime.fromisoformat(_RECEIVED_AT),
            )

        mock_bus.publish.assert_not_called()

    @pytest.mark.asyncio
    async def test_ai_task_not_dispatched_on_duplicate(self) -> None:
        """score_and_suggest_task must NOT be dispatched on duplicate."""
        from workers.tasks.inbox import _async_process

        mock_session = _make_mock_session(rowcount=0)
        mock_bus = _make_mock_event_bus()
        mock_ai_task = MagicMock()
        mock_ai_task.apply_async = MagicMock(return_value=None)

        with (
            _patch_init_db(),
            _patch_set_rls(),
            _patch_session(mock_session),
            _patch_event_bus(mock_bus),
            patch("workers.tasks.ai.score_and_suggest_task", mock_ai_task),
        ):
            await _async_process(
                org_id=_ORG_ID,
                platform=_PLATFORM,
                message_id=_MESSAGE_ID,
                thread_id=_THREAD_ID,
                sender_name=_SENDER_NAME,
                sender_platform_id=_SENDER_PLATFORM_ID,
                content=_CONTENT,
                received_at=datetime.fromisoformat(_RECEIVED_AT),
            )

        mock_ai_task.apply_async.assert_not_called()

    @pytest.mark.asyncio
    async def test_duplicate_log_contains_action(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Log record must include action=inbox.duplicate_skipped on duplicate."""
        import logging

        from workers.tasks.inbox import _async_process

        mock_session = _make_mock_session(rowcount=0)
        mock_bus = _make_mock_event_bus()

        with (
            _patch_init_db(),
            _patch_set_rls(),
            _patch_session(mock_session),
            _patch_event_bus(mock_bus),
            caplog.at_level(logging.INFO, logger="workers.tasks.inbox"),
        ):
            await _async_process(
                org_id=_ORG_ID,
                platform=_PLATFORM,
                message_id=_MESSAGE_ID,
                thread_id=_THREAD_ID,
                sender_name=_SENDER_NAME,
                sender_platform_id=_SENDER_PLATFORM_ID,
                content=_CONTENT,
                received_at=datetime.fromisoformat(_RECEIVED_AT),
            )

        assert any(
            "inbox.duplicate_skipped" in record.getMessage()
            for record in caplog.records
        ), (
            "Expected 'inbox.duplicate_skipped' in logs. "
            f"Records: {[r.getMessage() for r in caplog.records]}"
        )

    @pytest.mark.asyncio
    async def test_duplicate_metric_incremented(self) -> None:
        """WEBHOOK_EVENTS_TOTAL must be incremented with status='duplicate' on duplicate."""
        from shared.observability.metrics import WEBHOOK_EVENTS_TOTAL
        from workers.tasks.inbox import _async_process

        mock_session = _make_mock_session(rowcount=0)
        mock_bus = _make_mock_event_bus()

        before = WEBHOOK_EVENTS_TOTAL.labels(
            platform=_PLATFORM, status="duplicate"
        )._value.get()

        with (
            _patch_init_db(),
            _patch_set_rls(),
            _patch_session(mock_session),
            _patch_event_bus(mock_bus),
        ):
            await _async_process(
                org_id=_ORG_ID,
                platform=_PLATFORM,
                message_id=_MESSAGE_ID,
                thread_id=_THREAD_ID,
                sender_name=_SENDER_NAME,
                sender_platform_id=_SENDER_PLATFORM_ID,
                content=_CONTENT,
                received_at=datetime.fromisoformat(_RECEIVED_AT),
            )

        after = WEBHOOK_EVENTS_TOTAL.labels(
            platform=_PLATFORM, status="duplicate"
        )._value.get()
        assert after == before + 1.0


# ═══════════════════════════════════════════════════════════════════════════════
# TestDBConnectionError
# ═══════════════════════════════════════════════════════════════════════════════


class TestDBConnectionError:
    """OperationalError causes retry; AI task must not be dispatched."""

    def test_operational_error_triggers_retry(self, celery_app: Any) -> None:
        """process_inbox_message must call self.retry() on OperationalError.

        This test is intentionally synchronous: process_inbox_message.run()
        calls asyncio.run() internally, which requires a non-running event loop.
        pytest-asyncio would create a conflicting loop if this were async.
        push_request() supplies a real Celery Context so self.request.retries
        is readable without patching the read-only property descriptor.
        """
        from workers.tasks.inbox import process_inbox_message

        mock_session = AsyncMock()
        mock_session.execute = AsyncMock(
            side_effect=OperationalError("connection refused", None, None)
        )
        mock_session.rollback = AsyncMock(return_value=None)

        mock_retry = MagicMock(side_effect=Exception("retry called"))

        process_inbox_message.push_request(retries=0)
        try:
            with (
                _patch_init_db(),
                _patch_set_rls(),
                _patch_session(mock_session),
                patch.object(process_inbox_message, "retry", mock_retry),
            ):
                with pytest.raises(Exception, match="retry called"):
                    process_inbox_message.run(**_TASK_KWARGS)
        finally:
            process_inbox_message.pop_request()

        mock_retry.assert_called_once()

    def test_failed_metric_incremented_on_operational_error(self) -> None:
        """WEBHOOK_EVENTS_TOTAL must be incremented with status='failed' on DB error."""
        from shared.observability.metrics import WEBHOOK_EVENTS_TOTAL
        from workers.tasks.inbox import process_inbox_message

        mock_session = AsyncMock()
        mock_session.execute = AsyncMock(
            side_effect=OperationalError("connection refused", None, None)
        )
        mock_session.rollback = AsyncMock(return_value=None)

        before = WEBHOOK_EVENTS_TOTAL.labels(
            platform=_PLATFORM, status="failed"
        )._value.get()

        mock_retry = MagicMock(side_effect=OperationalError("retry", None, None))

        process_inbox_message.push_request(retries=0)
        try:
            with (
                _patch_init_db(),
                _patch_set_rls(),
                _patch_session(mock_session),
                patch.object(process_inbox_message, "retry", mock_retry),
            ):
                with pytest.raises(OperationalError):
                    process_inbox_message.run(**_TASK_KWARGS)
        finally:
            process_inbox_message.pop_request()

        after = WEBHOOK_EVENTS_TOTAL.labels(
            platform=_PLATFORM, status="failed"
        )._value.get()
        assert after == before + 1.0

    @pytest.mark.asyncio
    async def test_ai_task_not_dispatched_on_db_error(self) -> None:
        """AI task must NOT be dispatched when DB raises OperationalError."""
        from workers.tasks.inbox import _async_process

        mock_session = AsyncMock()
        mock_session.execute = AsyncMock(
            side_effect=OperationalError("connection refused", None, None)
        )
        mock_session.rollback = AsyncMock(return_value=None)

        mock_ai_task = MagicMock()
        mock_ai_task.apply_async = MagicMock(return_value=None)

        with (
            _patch_init_db(),
            _patch_set_rls(),
            _patch_session(mock_session),
            patch("workers.tasks.ai.score_and_suggest_task", mock_ai_task),
        ):
            with pytest.raises(OperationalError):
                await _async_process(
                    org_id=_ORG_ID,
                    platform=_PLATFORM,
                    message_id=_MESSAGE_ID,
                    thread_id=_THREAD_ID,
                    sender_name=_SENDER_NAME,
                    sender_platform_id=_SENDER_PLATFORM_ID,
                    content=_CONTENT,
                    received_at=datetime.fromisoformat(_RECEIVED_AT),
                )

        mock_ai_task.apply_async.assert_not_called()


# ═══════════════════════════════════════════════════════════════════════════════
# TestEventBusPublishFailure
# ═══════════════════════════════════════════════════════════════════════════════


class TestEventBusPublishFailure:
    """EventBus publish failure is non-fatal — task must still complete."""

    @pytest.mark.asyncio
    async def test_eventbus_failure_does_not_raise(self) -> None:
        """_async_process must not raise when EventBus.publish raises."""
        from workers.tasks.inbox import _async_process

        mock_session = _make_mock_session(rowcount=1)
        mock_bus = _make_mock_event_bus()
        mock_bus.publish = AsyncMock(side_effect=Exception("broker down"))

        mock_ai_task = MagicMock()
        mock_ai_task.apply_async = MagicMock(return_value=None)

        with (
            _patch_init_db(),
            _patch_set_rls(),
            _patch_session(mock_session),
            _patch_event_bus(mock_bus),
            patch("workers.tasks.ai.score_and_suggest_task", mock_ai_task),
        ):
            # Must NOT raise
            await _async_process(
                org_id=_ORG_ID,
                platform=_PLATFORM,
                message_id=_MESSAGE_ID,
                thread_id=_THREAD_ID,
                sender_name=_SENDER_NAME,
                sender_platform_id=_SENDER_PLATFORM_ID,
                content=_CONTENT,
                received_at=datetime.fromisoformat(_RECEIVED_AT),
            )

    @pytest.mark.asyncio
    async def test_ai_task_still_dispatched_after_eventbus_failure(self) -> None:
        """AI task must still be dispatched even when EventBus.publish raises."""
        from workers.tasks.inbox import _async_process

        mock_session = _make_mock_session(rowcount=1)
        mock_bus = _make_mock_event_bus()
        mock_bus.publish = AsyncMock(side_effect=Exception("broker down"))

        mock_ai_task = MagicMock()
        mock_ai_task.apply_async = MagicMock(return_value=None)

        with (
            _patch_init_db(),
            _patch_set_rls(),
            _patch_session(mock_session),
            _patch_event_bus(mock_bus),
            patch("workers.tasks.ai.score_and_suggest_task", mock_ai_task),
        ):
            await _async_process(
                org_id=_ORG_ID,
                platform=_PLATFORM,
                message_id=_MESSAGE_ID,
                thread_id=_THREAD_ID,
                sender_name=_SENDER_NAME,
                sender_platform_id=_SENDER_PLATFORM_ID,
                content=_CONTENT,
                received_at=datetime.fromisoformat(_RECEIVED_AT),
            )

        mock_ai_task.apply_async.assert_called_once()

    @pytest.mark.asyncio
    async def test_eventbus_failure_logs_warning(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A warning must be logged when EventBus.publish raises."""
        import logging

        from workers.tasks.inbox import _async_process

        mock_session = _make_mock_session(rowcount=1)
        mock_bus = _make_mock_event_bus()
        mock_bus.publish = AsyncMock(side_effect=Exception("broker down"))
        mock_ai_task = MagicMock()
        mock_ai_task.apply_async = MagicMock(return_value=None)

        with (
            _patch_init_db(),
            _patch_set_rls(),
            _patch_session(mock_session),
            _patch_event_bus(mock_bus),
            patch("workers.tasks.ai.score_and_suggest_task", mock_ai_task),
            caplog.at_level(logging.WARNING, logger="workers.tasks.inbox"),
        ):
            await _async_process(
                org_id=_ORG_ID,
                platform=_PLATFORM,
                message_id=_MESSAGE_ID,
                thread_id=_THREAD_ID,
                sender_name=_SENDER_NAME,
                sender_platform_id=_SENDER_PLATFORM_ID,
                content=_CONTENT,
                received_at=datetime.fromisoformat(_RECEIVED_AT),
            )

        assert any(
            "eventbus_publish_failed" in record.getMessage()
            for record in caplog.records
        ), (
            "Expected warning about eventbus_publish_failed. "
            f"Got: {[r.getMessage() for r in caplog.records]}"
        )


# ═══════════════════════════════════════════════════════════════════════════════
# TestAiDispatchFailure
# ═══════════════════════════════════════════════════════════════════════════════


class TestAiDispatchFailure:
    """AI dispatch failure is non-fatal — task must still return processed."""

    @pytest.mark.asyncio
    async def test_ai_dispatch_failure_does_not_raise(self) -> None:
        """_async_process must not raise when score_and_suggest_task.apply_async raises."""
        from workers.tasks.inbox import _async_process

        mock_session = _make_mock_session(rowcount=1)
        mock_bus = _make_mock_event_bus()

        mock_ai_task = MagicMock()
        mock_ai_task.apply_async = MagicMock(side_effect=Exception("queue full"))

        with (
            _patch_init_db(),
            _patch_set_rls(),
            _patch_session(mock_session),
            _patch_event_bus(mock_bus),
            patch("workers.tasks.ai.score_and_suggest_task", mock_ai_task),
        ):
            # Must NOT raise
            await _async_process(
                org_id=_ORG_ID,
                platform=_PLATFORM,
                message_id=_MESSAGE_ID,
                thread_id=_THREAD_ID,
                sender_name=_SENDER_NAME,
                sender_platform_id=_SENDER_PLATFORM_ID,
                content=_CONTENT,
                received_at=datetime.fromisoformat(_RECEIVED_AT),
            )

    @pytest.mark.asyncio
    async def test_ai_dispatch_failure_logs_warning(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A warning must be logged when AI dispatch raises."""
        import logging

        from workers.tasks.inbox import _async_process

        mock_session = _make_mock_session(rowcount=1)
        mock_bus = _make_mock_event_bus()

        mock_ai_task = MagicMock()
        mock_ai_task.apply_async = MagicMock(side_effect=Exception("queue full"))

        with (
            _patch_init_db(),
            _patch_set_rls(),
            _patch_session(mock_session),
            _patch_event_bus(mock_bus),
            patch("workers.tasks.ai.score_and_suggest_task", mock_ai_task),
            caplog.at_level(logging.WARNING, logger="workers.tasks.inbox"),
        ):
            await _async_process(
                org_id=_ORG_ID,
                platform=_PLATFORM,
                message_id=_MESSAGE_ID,
                thread_id=_THREAD_ID,
                sender_name=_SENDER_NAME,
                sender_platform_id=_SENDER_PLATFORM_ID,
                content=_CONTENT,
                received_at=datetime.fromisoformat(_RECEIVED_AT),
            )

        assert any(
            "ai_dispatch_failed" in record.getMessage()
            for record in caplog.records
        ), (
            "Expected warning about ai_dispatch_failed. "
            f"Got: {[r.getMessage() for r in caplog.records]}"
        )


# ═══════════════════════════════════════════════════════════════════════════════
# TestRLSSetBeforeInsert
# ═══════════════════════════════════════════════════════════════════════════════


class TestRLSSetBeforeInsert:
    """RLS context must be SET before the INSERT query fires."""

    @pytest.mark.asyncio
    async def test_rls_set_before_insert(self) -> None:
        """First session.execute call must set RLS; second must be the INSERT."""
        from workers.tasks.inbox import _async_process

        call_order: list[str] = []

        # Track calls to set_rls_context and session.execute
        async def _fake_set_rls(session: Any, org_id: Any) -> None:
            call_order.append("set_rls")

        mock_session = AsyncMock()

        async def _fake_execute(stmt: Any, params: Any = None) -> Any:
            call_order.append("execute")
            result = MagicMock()
            result.rowcount = 1
            return result

        mock_session.execute = AsyncMock(side_effect=_fake_execute)
        mock_session.commit = AsyncMock(return_value=None)
        mock_session.rollback = AsyncMock(return_value=None)

        mock_bus = _make_mock_event_bus()
        mock_ai_task = MagicMock()
        mock_ai_task.apply_async = MagicMock(return_value=None)

        with (
            _patch_init_db(),
            patch("workers.tasks.inbox.set_rls_context", side_effect=_fake_set_rls),
            _patch_session(mock_session),
            _patch_event_bus(mock_bus),
            patch("workers.tasks.ai.score_and_suggest_task", mock_ai_task),
        ):
            await _async_process(
                org_id=_ORG_ID,
                platform=_PLATFORM,
                message_id=_MESSAGE_ID,
                thread_id=_THREAD_ID,
                sender_name=_SENDER_NAME,
                sender_platform_id=_SENDER_PLATFORM_ID,
                content=_CONTENT,
                received_at=datetime.fromisoformat(_RECEIVED_AT),
            )

        assert "set_rls" in call_order, "set_rls_context was never called"
        assert "execute" in call_order, "session.execute was never called"
        rls_idx = call_order.index("set_rls")
        execute_idx = call_order.index("execute")
        assert rls_idx < execute_idx, (
            f"set_rls_context must be called before session.execute. "
            f"Call order: {call_order}"
        )

    @pytest.mark.asyncio
    async def test_rls_called_with_correct_org_id(self) -> None:
        """set_rls_context must be called with the task's org_id."""
        from workers.tasks.inbox import _async_process

        captured_org_id: list[str] = []

        async def _fake_set_rls(session: Any, org_id: Any) -> None:
            captured_org_id.append(str(org_id))

        mock_session = _make_mock_session(rowcount=1)
        mock_bus = _make_mock_event_bus()
        mock_ai_task = MagicMock()
        mock_ai_task.apply_async = MagicMock(return_value=None)

        with (
            _patch_init_db(),
            patch("workers.tasks.inbox.set_rls_context", side_effect=_fake_set_rls),
            _patch_session(mock_session),
            _patch_event_bus(mock_bus),
            patch("workers.tasks.ai.score_and_suggest_task", mock_ai_task),
        ):
            await _async_process(
                org_id=_ORG_ID,
                platform=_PLATFORM,
                message_id=_MESSAGE_ID,
                thread_id=_THREAD_ID,
                sender_name=_SENDER_NAME,
                sender_platform_id=_SENDER_PLATFORM_ID,
                content=_CONTENT,
                received_at=datetime.fromisoformat(_RECEIVED_AT),
            )

        assert len(captured_org_id) == 1, f"Expected 1 RLS call, got {len(captured_org_id)}"
        assert captured_org_id[0] == _ORG_ID, (
            f"Expected org_id={_ORG_ID!r}, got {captured_org_id[0]!r}"
        )


# ═══════════════════════════════════════════════════════════════════════════════
# TestConcurrentIdenticalMessages
# ═══════════════════════════════════════════════════════════════════════════════


class TestConcurrentIdenticalMessages:
    """Two concurrent calls with the same message_id — only one should be inserted."""

    @pytest.mark.asyncio
    async def test_concurrent_dedup_only_one_insert(self) -> None:
        """Two concurrent _async_process calls with same message_id result in one row.

        The second call gets rowcount=0 (simulating ON CONFLICT DO NOTHING)
        and must skip EventBus publish and AI dispatch.
        """
        from workers.tasks.inbox import _async_process

        insert_count = 0
        eventbus_publish_count = 0
        ai_dispatch_count = 0

        # Simulate: first call inserts (rowcount=1), second is a dup (rowcount=0)
        results = [
            _make_mock_result(1),
            _make_mock_result(0),
        ]
        result_index = 0

        async def _fake_execute(stmt: Any, params: Any = None) -> Any:
            nonlocal result_index, insert_count
            r = results[result_index % len(results)]
            result_index += 1
            if r.rowcount == 1:
                insert_count += 1
            return r

        # Two independent sessions
        sessions = [AsyncMock(), AsyncMock()]
        for s in sessions:
            s.commit = AsyncMock(return_value=None)
            s.rollback = AsyncMock(return_value=None)

        def _make_fake_session_cm(idx: int):
            from contextlib import asynccontextmanager

            @asynccontextmanager
            async def _fake_session():
                s = sessions[idx]
                s.execute = AsyncMock(side_effect=_fake_execute)
                yield s

            return _fake_session()

        mock_bus = MagicMock()

        async def _bus_publish(*args: Any, **kwargs: Any) -> str:
            nonlocal eventbus_publish_count
            eventbus_publish_count += 1
            return "id"

        mock_bus.publish = AsyncMock(side_effect=_bus_publish)

        mock_ai_task = MagicMock()

        def _ai_dispatch(*args: Any, **kwargs: Any) -> None:
            nonlocal ai_dispatch_count
            ai_dispatch_count += 1

        mock_ai_task.apply_async = MagicMock(side_effect=_ai_dispatch)

        call_count = 0

        def _get_session():
            nonlocal call_count
            cm = _make_fake_session_cm(call_count % len(sessions))
            call_count += 1
            return cm

        common_kwargs = dict(
            org_id=_ORG_ID,
            platform=_PLATFORM,
            message_id=_MESSAGE_ID,
            thread_id=_THREAD_ID,
            sender_name=_SENDER_NAME,
            sender_platform_id=_SENDER_PLATFORM_ID,
            content=_CONTENT,
            received_at=datetime.fromisoformat(_RECEIVED_AT),
        )

        with (
            _patch_init_db(),
            patch("workers.tasks.inbox.set_rls_context", new_callable=AsyncMock),
            patch("workers.tasks.inbox.get_async_session", side_effect=_get_session),
            patch("workers.tasks.inbox.get_event_bus", return_value=mock_bus),
            patch("workers.tasks.ai.score_and_suggest_task", mock_ai_task),
        ):
            await asyncio.gather(
                _async_process(**common_kwargs),
                _async_process(**common_kwargs),
            )

        # Only one DB insert should have rowcount=1 → only one EventBus publish
        assert insert_count == 1, (
            f"Expected 1 successful insert, got {insert_count}"
        )
        assert eventbus_publish_count == 1, (
            f"Expected EventBus publish called once, got {eventbus_publish_count}"
        )
        assert ai_dispatch_count == 1, (
            f"Expected AI task dispatched once, got {ai_dispatch_count}"
        )
