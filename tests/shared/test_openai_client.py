"""test_openai_client.py — unit tests for shared.ai.openai_client.generate_reply.

Tests:
  • streams chunks when API succeeds
  • yields "" and returns on APIError (inbox unaffected)
  • no API key → generator is empty (no exception)
  • message content never appears in logs at INFO or above
"""

from __future__ import annotations

import asyncio
import logging
import os
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

ORG_ID = uuid.uuid4()


def _collect(agen):
    """Collect all chunks from an async generator synchronously."""
    async def _inner():
        return [chunk async for chunk in agen]
    return asyncio.get_event_loop().run_until_complete(_inner())


def _make_stream_chunk(content: str | None):
    chunk = MagicMock()
    chunk.choices = [MagicMock()]
    chunk.choices[0].delta.content = content
    return chunk


# ── streams chunks when API succeeds ─────────────────────────────────────────

def test_generate_reply_streams_chunks():
    async def _fake_stream():
        for c in ["Hello", " there", "!"]:
            yield _make_stream_chunk(c)

    mock_client = AsyncMock()
    mock_client.chat.completions.create = AsyncMock(return_value=_fake_stream())

    with (
        patch.dict(os.environ, {"OPENAI_API_KEY": "test-key"}),
        patch("openai.AsyncOpenAI", return_value=mock_client),
    ):
        from shared.ai.openai_client import generate_reply
        chunks = _collect(generate_reply("hi", "", ORG_ID))

    assert "".join(chunks) == "Hello there!"


# ── APIError → yields "" and returns ─────────────────────────────────────────

def test_generate_reply_api_error_yields_empty_string():
    mock_client = AsyncMock()
    mock_client.chat.completions.create = AsyncMock(
        side_effect=Exception("APIError: service unavailable")
    )

    with (
        patch.dict(os.environ, {"OPENAI_API_KEY": "test-key"}),
        patch("openai.AsyncOpenAI", return_value=mock_client),
    ):
        from shared.ai.openai_client import generate_reply
        chunks = _collect(generate_reply("hi", "", ORG_ID))

    assert chunks == [""]


# ── no API key → empty generator ─────────────────────────────────────────────

def test_generate_reply_no_api_key_returns_empty():
    with patch.dict(os.environ, {}, clear=True):
        os.environ.pop("OPENAI_API_KEY", None)
        from shared.ai.openai_client import generate_reply
        chunks = _collect(generate_reply("hi", "", ORG_ID))

    assert chunks == []


# ── message content never logged at INFO or above ────────────────────────────

def test_message_content_never_logged(caplog):
    """Sensitive message text must not appear in INFO-level logs."""
    secret_text = "SENSITIVE_DM_CONTENT_XYZ"

    mock_client = AsyncMock()
    mock_client.chat.completions.create = AsyncMock(
        side_effect=Exception("API down")
    )

    with (
        caplog.at_level(logging.INFO, logger="shared.ai.openai_client"),
        patch.dict(os.environ, {"OPENAI_API_KEY": "test-key"}),
        patch("openai.AsyncOpenAI", return_value=mock_client),
    ):
        from shared.ai.openai_client import generate_reply
        _collect(generate_reply(secret_text, "context with " + secret_text, ORG_ID))

    assert secret_text not in caplog.text
