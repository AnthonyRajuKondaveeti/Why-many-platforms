"""test_connectors.py — Unit tests for WhatsAppConnector and LinkedInConnector."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json

import httpx
import pytest

from shared.connectors.base import PublishRequest, TokenPair
from shared.connectors.linkedin import LinkedInConnector
from shared.connectors.whatsapp import WhatsAppConnector

pytestmark = pytest.mark.asyncio


# ── Helpers ───────────────────────────────────────────────────────────────────


def _mock_response(status_code: int = 200, body: dict | None = None) -> httpx.Response:
    content = json.dumps(body or {}).encode()
    return httpx.Response(status_code=status_code, content=content)


def _mock_response_with_headers(
    status_code: int,
    headers: dict,
    body: dict | None = None,
) -> httpx.Response:
    content = json.dumps(body or {}).encode()
    return httpx.Response(status_code=status_code, headers=headers, content=content)


def _make_connector():
    """Return (WhatsAppConnector, mock AsyncClient)."""
    from unittest.mock import AsyncMock
    mock_http = AsyncMock(spec=httpx.AsyncClient)
    connector = WhatsAppConnector(client=mock_http)
    return connector, mock_http


def _make_token_pair(phone_number_id: str = "12345678") -> TokenPair:
    return TokenPair(
        access_token="EAAtest_token",
        platform_user_id=phone_number_id,
        platform_username="Test Business",
    )


_WEBHOOK_SECRET = "super_secret_key"


def _make_signature(payload: bytes, *, prefix: bool = True) -> str:
    hex_digest = hmac.new(
        _WEBHOOK_SECRET.encode(), payload, hashlib.sha256
    ).hexdigest()
    return f"sha256={hex_digest}" if prefix else hex_digest


# ── connect() ─────────────────────────────────────────────────────────────────


class TestConnect:
    async def test_success_returns_token_pair(self):
        connector, mock_http = _make_connector()
        mock_http.get.return_value = _mock_response(
            200, {"verified_name": "Acme Corp", "display_phone_number": "+1 555-0100"}
        )

        result = await connector.connect("12345678", "EAAtoken")

        assert result.success
        assert result.data is not None
        assert result.data.platform_user_id == "12345678"
        assert result.data.platform_username == "Acme Corp"
        assert result.data.access_token == "EAAtoken"
        assert result.data.expires_at is None
        assert "whatsapp_business_messaging" in result.data.scopes

    async def test_fallback_username_to_display_phone(self):
        """When verified_name absent, fall back to display_phone_number."""
        connector, mock_http = _make_connector()
        mock_http.get.return_value = _mock_response(
            200, {"display_phone_number": "+1 555-0199"}
        )

        result = await connector.connect("12345678", "EAAtoken")

        assert result.success
        assert result.data.platform_username == "+1 555-0199"

    async def test_fallback_username_to_phone_number_id(self):
        """When neither name field present, phone_number_id becomes username."""
        connector, mock_http = _make_connector()
        mock_http.get.return_value = _mock_response(200, {})

        result = await connector.connect("12345678", "EAAtoken")

        assert result.success
        assert result.data.platform_username == "12345678"

    async def test_unauthorized_401(self):
        connector, mock_http = _make_connector()
        mock_http.get.return_value = _mock_response(
            401, {"error": {"message": "Invalid OAuth access token"}}
        )

        result = await connector.connect("12345678", "bad_token")

        assert not result.success
        assert result.error_code == "unauthorized"
        assert "Invalid OAuth access token" in (result.error_message or "")

    async def test_unauthorized_403(self):
        connector, mock_http = _make_connector()
        mock_http.get.return_value = _mock_response(
            403, {"error": {"message": "Permission denied"}}
        )

        result = await connector.connect("12345678", "limited_token")

        assert not result.success
        assert result.error_code == "unauthorized"

    async def test_platform_error_500(self):
        connector, mock_http = _make_connector()
        mock_http.get.return_value = _mock_response(500)

        result = await connector.connect("12345678", "EAAtoken")

        assert not result.success
        assert result.error_code == "platform_error"

    async def test_network_error(self):
        connector, mock_http = _make_connector()
        mock_http.get.side_effect = httpx.ConnectError("Connection refused")

        result = await connector.connect("12345678", "EAAtoken")

        assert not result.success
        assert result.error_code == "network_error"


# ── refresh_token() ───────────────────────────────────────────────────────────


class TestRefreshToken:
    async def test_returns_same_object_unchanged(self):
        """System User tokens are permanent — refresh must be a no-op."""
        connector, _ = _make_connector()
        token_pair = _make_token_pair()

        result = await connector.refresh_token(token_pair)

        assert result.success
        assert result.data is token_pair


# ── reply() ───────────────────────────────────────────────────────────────────


class TestReply:
    async def test_success_returns_wamid(self):
        connector, mock_http = _make_connector()
        mock_http.post.return_value = _mock_response(
            200, {"messages": [{"id": "wamid.test123"}]}
        )
        token_pair = _make_token_pair()

        result = await connector.reply("acct-1", token_pair, "+15550100", "Hello")

        assert result.success
        assert result.data == "wamid.test123"

    async def test_payload_contains_recipient_and_body(self):
        connector, mock_http = _make_connector()
        mock_http.post.return_value = _mock_response(200, {"messages": [{"id": "wamid.x"}]})
        token_pair = _make_token_pair("99999")

        await connector.reply("acct-1", token_pair, "+447700900000", "Buy now!")

        posted_json = mock_http.post.call_args.kwargs.get("json") or mock_http.post.call_args[1].get("json")
        assert posted_json["to"] == "+447700900000"
        assert posted_json["text"]["body"] == "Buy now!"
        assert posted_json["messaging_product"] == "whatsapp"

    async def test_rate_limited_429_sets_retry_after(self):
        connector, mock_http = _make_connector()
        mock_http.post.return_value = _mock_response_with_headers(
            429, {"Retry-After": "45"}
        )
        token_pair = _make_token_pair()

        result = await connector.reply("acct-1", token_pair, "+15550100", "Hi")

        assert not result.success
        assert result.error_code == "rate_limited"
        assert result.retry_after == 45

    async def test_unauthorized_401(self):
        connector, mock_http = _make_connector()
        mock_http.post.return_value = _mock_response(
            401, {"error": {"message": "Token expired"}}
        )
        token_pair = _make_token_pair()

        result = await connector.reply("acct-1", token_pair, "+15550100", "Hi")

        assert not result.success
        assert result.error_code == "unauthorized"
        assert "Token expired" in (result.error_message or "")

    async def test_platform_error_500(self):
        connector, mock_http = _make_connector()
        mock_http.post.return_value = _mock_response(500)
        token_pair = _make_token_pair()

        result = await connector.reply("acct-1", token_pair, "+15550100", "Hi")

        assert not result.success
        assert result.error_code == "platform_error"

    async def test_network_error(self):
        connector, mock_http = _make_connector()
        mock_http.post.side_effect = httpx.TimeoutException("Timed out")
        token_pair = _make_token_pair()

        result = await connector.reply("acct-1", token_pair, "+15550100", "Hi")

        assert not result.success
        assert result.error_code == "network_error"

    async def test_empty_messages_array_returns_empty_string(self):
        """API returns 200 but messages array is empty — wamid is empty string."""
        connector, mock_http = _make_connector()
        mock_http.post.return_value = _mock_response(200, {"messages": []})
        token_pair = _make_token_pair()

        result = await connector.reply("acct-1", token_pair, "+15550100", "Hi")

        assert result.success
        assert result.data == ""


# ── publish_post() ────────────────────────────────────────────────────────────


class TestPublishPost:
    async def test_success_wraps_reply(self):
        connector, mock_http = _make_connector()
        mock_http.post.return_value = _mock_response(
            200, {"messages": [{"id": "wamid.pub_001"}]}
        )
        token_pair = _make_token_pair()
        request = PublishRequest(content="Hello from publish!")
        request.thread_id = "+15550199"  # type: ignore[attr-defined]

        result = await connector.publish_post("acct-1", token_pair, request)

        assert result.success
        assert result.data is not None
        assert result.data.platform_post_id == "wamid.pub_001"
        assert result.data.url is None
        assert result.data.published_at is not None

    async def test_missing_thread_id_returns_invalid_request(self):
        connector, _ = _make_connector()
        token_pair = _make_token_pair()
        request = PublishRequest(content="No recipient set")

        result = await connector.publish_post("acct-1", token_pair, request)

        assert not result.success
        assert result.error_code == "invalid_request"

    async def test_propagates_reply_rate_limit(self):
        connector, mock_http = _make_connector()
        mock_http.post.return_value = _mock_response_with_headers(429, {"Retry-After": "30"})
        token_pair = _make_token_pair()
        request = PublishRequest(content="Hi")
        request.thread_id = "+15550100"  # type: ignore[attr-defined]

        result = await connector.publish_post("acct-1", token_pair, request)

        assert not result.success
        assert result.error_code == "rate_limited"


# ── fetch_messages() ─────────────────────────────────────────────────────────


class TestFetchMessages:
    async def test_returns_not_supported(self):
        """WhatsApp Cloud API is webhook-only; polling is not supported."""
        connector, _ = _make_connector()

        result = await connector.fetch_messages("acct-1", _make_token_pair())

        assert not result.success
        assert result.error_code == "not_supported"

    async def test_returns_not_supported_with_since(self):
        from datetime import UTC, datetime
        connector, _ = _make_connector()

        result = await connector.fetch_messages(
            "acct-1", _make_token_pair(), since=datetime.now(UTC)
        )

        assert not result.success
        assert result.error_code == "not_supported"


# ── fetch_comments() ─────────────────────────────────────────────────────────


class TestFetchComments:
    async def test_returns_not_supported(self):
        """WhatsApp has no concept of post comments."""
        connector, _ = _make_connector()

        result = await connector.fetch_comments("acct-1", _make_token_pair(), "post_xyz")

        assert not result.success
        assert result.error_code == "not_supported"


# ── fetch_analytics() ────────────────────────────────────────────────────────


class TestFetchAnalytics:
    async def test_returns_not_supported(self):
        connector, _ = _make_connector()

        result = await connector.fetch_analytics("acct-1", _make_token_pair(), "wamid.001")

        assert not result.success
        assert result.error_code == "not_supported"


# ── validate_webhook() ────────────────────────────────────────────────────────


class TestValidateWebhook:
    async def test_valid_signature_with_sha256_prefix(self):
        connector, _ = _make_connector()
        payload = b'{"object":"whatsapp_business_account","entry":[]}'
        sig = _make_signature(payload, prefix=True)

        result = await connector.validate_webhook(payload, sig, _WEBHOOK_SECRET)

        assert result.success
        assert result.data is not None
        assert result.data.valid is True
        assert result.data.reason == ""

    async def test_valid_signature_without_prefix(self):
        """Bare hex digest (no 'sha256=' prefix) must also validate."""
        connector, _ = _make_connector()
        payload = b'{"object":"whatsapp_business_account","entry":[]}'
        sig = _make_signature(payload, prefix=False)

        result = await connector.validate_webhook(payload, sig, _WEBHOOK_SECRET)

        assert result.success
        assert result.data.valid is True

    async def test_invalid_signature_mismatch(self):
        connector, _ = _make_connector()
        payload = b'{"object":"whatsapp_business_account","entry":[]}'

        result = await connector.validate_webhook(payload, "sha256=deadbeef00", _WEBHOOK_SECRET)

        assert result.success
        assert result.data.valid is False
        assert result.data.reason != ""

    async def test_tampered_payload_fails(self):
        connector, _ = _make_connector()
        original = b'{"object":"whatsapp_business_account"}'
        sig = _make_signature(original, prefix=True)
        tampered = b'{"object":"whatsapp_business_account","injected":true}'

        result = await connector.validate_webhook(tampered, sig, _WEBHOOK_SECRET)

        assert result.success
        assert result.data.valid is False

    async def test_wrong_secret_fails(self):
        connector, _ = _make_connector()
        payload = b'{"object":"whatsapp_business_account"}'
        sig = _make_signature(payload, prefix=True)

        result = await connector.validate_webhook(payload, sig, "wrong_secret")

        assert result.success
        assert result.data.valid is False


# ═════════════════════════════════════════════════════════════════════════════
# LinkedInConnector tests
# ═════════════════════════════════════════════════════════════════════════════

_LI_SECRET = "li_client_secret"
_LI_CLIENT_ID = "li_client_id_123"


class _MockLISecretProvider:
    async def get(self, key: str) -> str:
        if key == "LINKEDIN_CLIENT_SECRET":
            return _LI_SECRET
        raise KeyError(key)


class _FailingSecretProvider:
    async def get(self, key: str) -> str:
        raise RuntimeError("vault unavailable")


def _make_li_connector(fail_secret: bool = False):
    from unittest.mock import AsyncMock
    mock_http = AsyncMock(spec=httpx.AsyncClient)
    provider = _FailingSecretProvider() if fail_secret else _MockLISecretProvider()
    connector = LinkedInConnector(
        client_id=_LI_CLIENT_ID,
        secret_provider=provider,
        client=mock_http,
    )
    return connector, mock_http


def _make_li_token_pair(sub: str = "li_sub_abc") -> TokenPair:
    return TokenPair(
        access_token="li_access_token",
        refresh_token="li_refresh_token",
        platform_user_id=sub,
        platform_username="Alice LinkedIn",
    )


def _li_signature(payload: bytes, *, prefix: bool = True) -> str:
    digest = hmac.new(_LI_SECRET.encode(), payload, hashlib.sha256).digest()
    b64 = base64.b64encode(digest).decode()
    return f"sha256={b64}" if prefix else b64


# ── build_auth_url ────────────────────────────────────────────────────────────


class TestLinkedInBuildAuthUrl:
    def test_contains_client_id_and_pkce(self):
        connector, _ = _make_li_connector()
        url = connector.build_auth_url(
            redirect_uri="https://example.com/callback",
            state="state_xyz",
            code_challenge="challenge_abc",
        )
        assert _LI_CLIENT_ID in url
        assert "code_challenge=challenge_abc" in url
        assert "code_challenge_method=S256" in url
        assert "state=state_xyz" in url

    def test_default_scopes_include_w_member_social(self):
        connector, _ = _make_li_connector()
        url = connector.build_auth_url("https://x.com/cb", "s", "c")
        assert "w_member_social" in url
        assert "openid" in url

    def test_custom_scopes(self):
        connector, _ = _make_li_connector()
        url = connector.build_auth_url("https://x.com/cb", "s", "c", scopes=["openid"])
        assert "openid" in url
        assert "w_member_social" not in url


# ── exchange_code ─────────────────────────────────────────────────────────────


class TestLinkedInExchangeCode:
    async def test_success(self):
        connector, mock_http = _make_li_connector()
        mock_http.post.return_value = _mock_response(
            200,
            {
                "access_token": "new_access",
                "refresh_token": "new_refresh",
                "expires_in": 5183944,
                "scope": "openid profile email w_member_social",
            },
        )
        mock_http.get.return_value = _mock_response(
            200, {"sub": "user_123", "name": "Alice"}
        )

        result = await connector.exchange_code("auth_code", "https://cb.com", "verifier")

        assert result.success
        assert result.data.access_token == "new_access"
        assert result.data.refresh_token == "new_refresh"
        assert result.data.platform_user_id == "user_123"
        assert result.data.platform_username == "Alice"
        assert result.data.expires_at is not None

    async def test_invalid_code_400(self):
        connector, mock_http = _make_li_connector()
        mock_http.post.return_value = _mock_response(
            400, {"error": "invalid_grant", "error_description": "Code expired"}
        )

        result = await connector.exchange_code("bad_code", "https://cb.com", "v")

        assert not result.success
        assert result.error_code == "invalid_code"
        assert "Code expired" in (result.error_message or "")

    async def test_network_error(self):
        connector, mock_http = _make_li_connector()
        mock_http.post.side_effect = httpx.ConnectError("refused")

        result = await connector.exchange_code("code", "https://cb.com", "v")

        assert not result.success
        assert result.error_code == "network_error"

    async def test_secret_load_failure(self):
        connector, _ = _make_li_connector(fail_secret=True)

        result = await connector.exchange_code("code", "https://cb.com", "v")

        assert not result.success
        assert result.error_code == "platform_error"

    async def test_userinfo_failure_still_succeeds(self):
        """Token exchange succeeds even if userinfo endpoint is unreachable."""
        connector, mock_http = _make_li_connector()
        mock_http.post.return_value = _mock_response(
            200, {"access_token": "tok", "expires_in": 3600}
        )
        mock_http.get.side_effect = httpx.ConnectError("unreachable")

        result = await connector.exchange_code("code", "https://cb.com", "v")

        assert result.success
        assert result.data.platform_user_id == ""


# ── refresh_token ─────────────────────────────────────────────────────────────


class TestLinkedInRefreshToken:
    async def test_success_rotates_token(self):
        connector, mock_http = _make_li_connector()
        mock_http.post.return_value = _mock_response(
            200, {"access_token": "refreshed_tok", "refresh_token": "new_rt", "expires_in": 5183944}
        )
        token_pair = _make_li_token_pair()

        result = await connector.refresh_token(token_pair)

        assert result.success
        assert result.data.access_token == "refreshed_tok"
        assert result.data.refresh_token == "new_rt"
        assert result.data.platform_user_id == token_pair.platform_user_id

    async def test_no_refresh_token_returns_unauthorized(self):
        connector, _ = _make_li_connector()
        token_pair = TokenPair(access_token="tok", platform_user_id="sub", refresh_token=None)

        result = await connector.refresh_token(token_pair)

        assert not result.success
        assert result.error_code == "unauthorized"

    async def test_expired_refresh_token_401(self):
        connector, mock_http = _make_li_connector()
        mock_http.post.return_value = _mock_response(401, {"error": "invalid_token"})
        token_pair = _make_li_token_pair()

        result = await connector.refresh_token(token_pair)

        assert not result.success
        assert result.error_code == "unauthorized"

    async def test_falls_back_to_current_refresh_token_if_not_rotated(self):
        """When LinkedIn does not return a new refresh token, keep the current one."""
        connector, mock_http = _make_li_connector()
        mock_http.post.return_value = _mock_response(
            200, {"access_token": "new_tok", "expires_in": 3600}
            # no refresh_token in response
        )
        token_pair = _make_li_token_pair()

        result = await connector.refresh_token(token_pair)

        assert result.success
        assert result.data.refresh_token == token_pair.refresh_token


# ── publish_post ──────────────────────────────────────────────────────────────


class TestLinkedInPublishPost:
    async def test_success_text_only(self):
        connector, mock_http = _make_li_connector()
        mock_http.post.return_value = httpx.Response(
            status_code=201,
            headers={"X-RestLi-Id": "urn:li:ugcPost:9999"},
            content=b"{}",
        )
        token_pair = _make_li_token_pair()

        result = await connector.publish_post(
            "acct-1", token_pair, PublishRequest(content="Hello LinkedIn!")
        )

        assert result.success
        assert result.data.platform_post_id == "urn:li:ugcPost:9999"
        assert "linkedin.com" in (result.data.url or "")

    async def test_post_body_contains_author_urn(self):
        connector, mock_http = _make_li_connector()
        mock_http.post.return_value = httpx.Response(
            status_code=201,
            headers={"X-RestLi-Id": "urn:li:ugcPost:1"},
            content=b"{}",
        )
        token_pair = _make_li_token_pair(sub="my_sub_123")

        await connector.publish_post("a", token_pair, PublishRequest(content="Test"))

        posted = mock_http.post.call_args.kwargs.get("json", {})
        assert posted["author"] == "urn:li:person:my_sub_123"

    async def test_rate_limited_429(self):
        connector, mock_http = _make_li_connector()
        mock_http.post.return_value = _mock_response_with_headers(429, {"Retry-After": "120"})

        result = await connector.publish_post(
            "a", _make_li_token_pair(), PublishRequest(content="Hi")
        )

        assert not result.success
        assert result.error_code == "rate_limited"
        assert result.retry_after == 120

    async def test_unauthorized_401(self):
        connector, mock_http = _make_li_connector()
        mock_http.post.return_value = _mock_response(401)

        result = await connector.publish_post(
            "a", _make_li_token_pair(), PublishRequest(content="Hi")
        )

        assert not result.success
        assert result.error_code == "unauthorized"

    async def test_network_error(self):
        connector, mock_http = _make_li_connector()
        mock_http.post.side_effect = httpx.TimeoutException("timeout")

        result = await connector.publish_post(
            "a", _make_li_token_pair(), PublishRequest(content="Hi")
        )

        assert not result.success
        assert result.error_code == "network_error"


# ── fetch_messages ────────────────────────────────────────────────────────────


class TestLinkedInFetchMessages:
    async def test_returns_not_supported(self):
        connector, _ = _make_li_connector()

        result = await connector.fetch_messages("a", _make_li_token_pair())

        assert not result.success
        assert result.error_code == "not_supported"


# ── fetch_comments ────────────────────────────────────────────────────────────


class TestLinkedInFetchComments:
    _POST_URN = "urn:li:ugcPost:1234567890"

    async def test_success_returns_comments(self):
        connector, mock_http = _make_li_connector()
        mock_http.get.return_value = _mock_response(200, {
            "elements": [
                {
                    "$URN": "urn:li:comment:1",
                    "actor": "urn:li:person:alice",
                    "message": {"text": "Great post!"},
                    "created": {"time": 1700000000000},
                },
                {
                    "$URN": "urn:li:comment:2",
                    "actor": "urn:li:person:bob",
                    "message": {"text": "Thanks for sharing"},
                    "created": {"time": 1700000001000},
                },
            ]
        })

        result = await connector.fetch_comments("a", _make_li_token_pair(), self._POST_URN)

        assert result.success
        assert len(result.data) == 2
        # Newest first
        assert result.data[0].platform_message_id == "urn:li:comment:2"
        assert result.data[0].sender_platform_id == "bob"
        assert result.data[0].message_type == "comment"

    async def test_not_found_404(self):
        connector, mock_http = _make_li_connector()
        mock_http.get.return_value = _mock_response(404)

        result = await connector.fetch_comments("a", _make_li_token_pair(), self._POST_URN)

        assert not result.success
        assert result.error_code == "not_found"

    async def test_rate_limited_429(self):
        connector, mock_http = _make_li_connector()
        mock_http.get.return_value = _mock_response_with_headers(429, {"Retry-After": "60"})

        result = await connector.fetch_comments("a", _make_li_token_pair(), self._POST_URN)

        assert not result.success
        assert result.error_code == "rate_limited"

    async def test_network_error(self):
        connector, mock_http = _make_li_connector()
        mock_http.get.side_effect = httpx.ConnectError("refused")

        result = await connector.fetch_comments("a", _make_li_token_pair(), self._POST_URN)

        assert not result.success
        assert result.error_code == "network_error"


# ── reply ─────────────────────────────────────────────────────────────────────


class TestLinkedInReply:
    _POST_URN = "urn:li:ugcPost:1234567890"

    async def test_success_returns_comment_id(self):
        connector, mock_http = _make_li_connector()
        mock_http.post.return_value = httpx.Response(
            status_code=201,
            headers={"X-RestLi-Id": "urn:li:comment:999"},
            content=b"{}",
        )

        result = await connector.reply("a", _make_li_token_pair(), self._POST_URN, "Nice!")

        assert result.success
        assert result.data == "urn:li:comment:999"

    async def test_reply_body_contains_author_and_message(self):
        connector, mock_http = _make_li_connector()
        mock_http.post.return_value = httpx.Response(
            status_code=201, headers={"X-RestLi-Id": "urn:li:comment:1"}, content=b"{}"
        )
        token_pair = _make_li_token_pair(sub="my_sub")

        await connector.reply("a", token_pair, self._POST_URN, "Great!")

        posted = mock_http.post.call_args.kwargs.get("json", {})
        assert posted["actor"] == "urn:li:person:my_sub"
        assert posted["message"]["text"] == "Great!"

    async def test_rate_limited_429(self):
        connector, mock_http = _make_li_connector()
        mock_http.post.return_value = _mock_response_with_headers(429, {"Retry-After": "30"})

        result = await connector.reply("a", _make_li_token_pair(), self._POST_URN, "Hi")

        assert not result.success
        assert result.error_code == "rate_limited"

    async def test_unauthorized_403(self):
        connector, mock_http = _make_li_connector()
        mock_http.post.return_value = _mock_response(403)

        result = await connector.reply("a", _make_li_token_pair(), self._POST_URN, "Hi")

        assert not result.success
        assert result.error_code == "unauthorized"


# ── fetch_analytics ───────────────────────────────────────────────────────────


class TestLinkedInFetchAnalytics:
    _POST_URN = "urn:li:ugcPost:1234567890"

    async def test_success_returns_likes_and_comments(self):
        connector, mock_http = _make_li_connector()
        mock_http.get.return_value = _mock_response(200, {
            "likeSummary": {"totalLikes": 42},
            "commentSummary": {"totalFirstLevelComments": 7},
        })

        result = await connector.fetch_analytics("a", _make_li_token_pair(), self._POST_URN)

        assert result.success
        assert result.data.likes == 42
        assert result.data.comments == 7
        assert result.data.impressions == 0  # not available without Marketing API

    async def test_not_found_404(self):
        connector, mock_http = _make_li_connector()
        mock_http.get.return_value = _mock_response(404)

        result = await connector.fetch_analytics("a", _make_li_token_pair(), self._POST_URN)

        assert not result.success
        assert result.error_code == "not_found"

    async def test_network_error(self):
        connector, mock_http = _make_li_connector()
        mock_http.get.side_effect = httpx.ConnectError("refused")

        result = await connector.fetch_analytics("a", _make_li_token_pair(), self._POST_URN)

        assert not result.success
        assert result.error_code == "network_error"


# ── validate_webhook ──────────────────────────────────────────────────────────


class TestLinkedInValidateWebhook:
    async def test_valid_signature_with_prefix(self):
        connector, _ = _make_li_connector()
        payload = b'{"events":[{"eventType":"COMMENT_ADDED"}]}'
        sig = _li_signature(payload, prefix=True)

        result = await connector.validate_webhook(payload, sig)

        assert result.success
        assert result.data.valid is True
        assert result.data.reason == ""

    async def test_valid_signature_without_prefix(self):
        connector, _ = _make_li_connector()
        payload = b'{"events":[{"eventType":"COMMENT_ADDED"}]}'
        sig = _li_signature(payload, prefix=False)

        result = await connector.validate_webhook(payload, sig)

        assert result.success
        assert result.data.valid is True

    async def test_invalid_signature(self):
        connector, _ = _make_li_connector()
        payload = b'{"events":[]}'

        result = await connector.validate_webhook(payload, "sha256=bm90YXJlYWxzaWc=")

        assert result.success
        assert result.data.valid is False
        assert result.data.reason != ""

    async def test_tampered_payload_fails(self):
        connector, _ = _make_li_connector()
        original = b'{"events":[]}'
        sig = _li_signature(original, prefix=True)
        tampered = b'{"events":[],"injected":true}'

        result = await connector.validate_webhook(tampered, sig)

        assert result.success
        assert result.data.valid is False

    async def test_secret_load_failure(self):
        connector, _ = _make_li_connector(fail_secret=True)
        payload = b'{"events":[]}'

        result = await connector.validate_webhook(payload, "sha256=abc")

        assert not result.success
        assert result.error_code == "platform_error"
