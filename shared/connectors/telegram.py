"""TelegramConnector — Telegram Bot API integration.

Telegram uses bot tokens instead of OAuth. A bot token is a permanent credential
(no expiry, no refresh) created via @BotFather. It is stored encrypted as
access_token_enc in ConnectedAccount just like any other platform token.

Connect flow (no OAuth popup)
──────────────────────────────
1. User creates a bot via @BotFather, copies the token.
2. Frontend POSTs the token to POST /api/v1/social/accounts/telegram/connect.
3. Server calls connect_bot() → getMe validates the token and returns bot identity.
4. Token is encrypted and saved to ConnectedAccount.
5. Server calls set_webhook() so Telegram pushes messages to our endpoint.

Webhook validation
──────────────────
When registering a webhook, we pass a secret_token parameter. Telegram includes
X-Telegram-Bot-Api-Secret-Token: {secret} on every inbound webhook request.
validate_webhook_token() compares this header value (constant-time) against the
expected secret stored in settings.

Analytics
─────────
Telegram has no public engagement analytics API. fetch_analytics() always returns
error_code='not_supported'. The analytics worker skips not_supported platforms.
"""

from __future__ import annotations

import hmac
import logging
from datetime import UTC, datetime
from typing import Any

import httpx

from shared.connectors.base import (
    AnalyticsSnapshot,
    ConnectorResult,
    InboxMessage,
    PublishRequest,
    PublishResult,
    TokenPair,
    WebhookValidationResult,
)

logger = logging.getLogger(__name__)

_API_BASE = "https://api.telegram.org/bot{token}"
_TIMEOUT = httpx.Timeout(connect=5.0, read=20.0, write=10.0, pool=5.0)


class TelegramConnector:
    """Telegram Bot API connector.

    Stateless — all credentials are passed as arguments. The httpx.AsyncClient
    can be injected for testing; otherwise a shared client is created per
    instance.
    """

    platform: str = "telegram"

    def __init__(self, client: httpx.AsyncClient | None = None) -> None:
        self._http = client or httpx.AsyncClient(
            timeout=_TIMEOUT,
            headers={"User-Agent": "PyCore-SocialHub/1.0"},
        )

    # ── Token connect (replaces OAuth flow) ──────────────────────────────────

    async def connect_bot(self, bot_token: str) -> ConnectorResult[TokenPair]:
        """Validate a bot token via getMe and return a TokenPair.

        This is the entry-point for connecting a Telegram account — there is no
        OAuth redirect. The caller passes the raw bot token directly.

        Returns:
            ConnectorResult[TokenPair] on success.
            error_code "unauthorized" if the token is invalid.
            error_code "network_error" on connectivity failure.
        """
        url = f"{_API_BASE.format(token=bot_token)}/getMe"
        try:
            resp = await self._http.get(url)
        except httpx.RequestError as exc:
            return ConnectorResult.err(
                "network_error", f"getMe failed: {type(exc).__name__}"
            )

        if resp.status_code == 401:
            return ConnectorResult.err("unauthorized", "invalid bot token")

        if resp.status_code != 200:
            return ConnectorResult.err(
                "platform_error", f"getMe returned {resp.status_code}"
            )

        body = resp.json()
        if not body.get("ok"):
            return ConnectorResult.err(
                "platform_error", body.get("description", "getMe returned ok=false")
            )

        bot: dict[str, Any] = body.get("result", {})
        return ConnectorResult.ok(
            TokenPair(
                access_token=bot_token,
                platform_user_id=str(bot.get("id", "")),
                platform_username=bot.get("username"),
                refresh_token=None,
                expires_at=None,
                scopes=["bot"],
            )
        )

    # ── Webhook registration ──────────────────────────────────────────────────

    async def set_webhook(
        self,
        bot_token: str,
        webhook_url: str,
        secret_token: str,
    ) -> ConnectorResult[bool]:
        """Register a webhook URL with Telegram.

        Telegram will POST all updates to webhook_url with header
        X-Telegram-Bot-Api-Secret-Token: {secret_token}.

        Call this once on account connect; re-registration is idempotent.
        """
        url = f"{_API_BASE.format(token=bot_token)}/setWebhook"
        try:
            resp = await self._http.post(
                url,
                json={
                    "url": webhook_url,
                    "secret_token": secret_token,
                    "allowed_updates": ["message"],
                    "drop_pending_updates": True,
                },
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err(
                "network_error", f"setWebhook failed: {type(exc).__name__}"
            )

        if resp.status_code != 200:
            return ConnectorResult.err(
                "platform_error", f"setWebhook returned {resp.status_code}"
            )

        body = resp.json()
        if not body.get("ok"):
            return ConnectorResult.err(
                "platform_error", body.get("description", "setWebhook failed")
            )

        logger.info("telegram: webhook registered url=%s", webhook_url)
        return ConnectorResult.ok(True)

    # ── Token refresh (no-op) ─────────────────────────────────────────────────

    async def refresh_token(
        self,
        current_token_pair: TokenPair,
    ) -> ConnectorResult[TokenPair]:
        """Telegram bot tokens do not expire — return the same pair unchanged."""
        return ConnectorResult.ok(current_token_pair)

    # ── Publishing ────────────────────────────────────────────────────────────

    async def publish_post(
        self,
        account_id: str,
        token_pair: TokenPair,
        request: PublishRequest,
    ) -> ConnectorResult[PublishResult]:
        """Send a message to a Telegram chat or channel.

        For channels: set request.thread_id to @channelname or numeric ID.
        For direct reply to an inbox message: use connector.reply() instead.

        The chat_id to broadcast to should be passed as a custom field on
        request or set up as a default broadcast target when connecting.
        This implementation uses platform_user_id as the default target
        (useful for self-testing), or request.thread_id if provided.
        """
        chat_id = getattr(request, "thread_id", None) or token_pair.platform_user_id
        return await self._send_message(
            bot_token=token_pair.access_token,
            chat_id=str(chat_id),
            text=request.content,
        )

    async def send_dm(
        self,
        account_id: str,
        token_pair: TokenPair,
        recipient_id: str,
        content: str,
    ) -> ConnectorResult[str]:
        """Send a DM to a Telegram chat. recipient_id is the chat_id (== user_id for private chats)."""
        return await self.reply(account_id, token_pair, recipient_id, content)

    async def reply(
        self,
        account_id: str,
        token_pair: TokenPair,
        thread_id: str,
        content: str,
    ) -> ConnectorResult[str]:
        """Send a reply to a Telegram chat.

        thread_id is the Telegram chat_id (str of the numeric ID) — this is
        stored on InboxMessage.thread_id when the webhook handler processes
        an incoming message.

        Returns:
            ConnectorResult[str] with the platform message_id on success.
        """
        result = await self._send_message(
            bot_token=token_pair.access_token,
            chat_id=thread_id,
            text=content,
        )
        if not result.success:
            return ConnectorResult.err(
                result.error_code or "platform_error",
                result.error_message or "sendMessage failed",
            )
        assert result.data is not None
        return ConnectorResult.ok(str(result.data.platform_post_id))

    async def _send_message(
        self,
        bot_token: str,
        chat_id: str,
        text: str,
    ) -> ConnectorResult[PublishResult]:
        url = f"{_API_BASE.format(token=bot_token)}/sendMessage"
        try:
            resp = await self._http.post(
                url,
                json={"chat_id": chat_id, "text": text},
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err(
                "network_error", f"sendMessage failed: {type(exc).__name__}"
            )

        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", "30"))
            return ConnectorResult.err(
                "rate_limited", "Telegram rate limit hit", retry_after=retry_after
            )

        if resp.status_code == 403:
            return ConnectorResult.err(
                "unauthorized",
                "bot was blocked by user or lacks channel permission",
            )

        if resp.status_code != 200:
            body = self._safe_json(resp)
            return ConnectorResult.err(
                "platform_error",
                f"sendMessage returned {resp.status_code}: {body.get('description', '')}",
            )

        body = resp.json()
        msg = body.get("result", {})
        return ConnectorResult.ok(
            PublishResult(
                platform_post_id=str(msg.get("message_id", "")),
                url=None,
                published_at=datetime.now(UTC),
            )
        )

    # ── Inbox / polling fallback ──────────────────────────────────────────────

    async def fetch_messages(
        self,
        account_id: str,
        token_pair: TokenPair,
        since: datetime | None = None,
    ) -> ConnectorResult[list[InboxMessage]]:
        """Poll for recent updates via getUpdates.

        This is the fallback path when webhooks are not available. In production
        webhooks are preferred — set them up via set_webhook() on connect.

        Does not manage the update offset (stateless call). Returns all pending
        updates; the caller is responsible for deduplication.
        """
        url = f"{_API_BASE.format(token=token_pair.access_token)}/getUpdates"
        try:
            resp = await self._http.get(
                url, params={"limit": 100, "timeout": 0, "allowed_updates": ["message"]}
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err(
                "network_error", f"getUpdates failed: {type(exc).__name__}"
            )

        if resp.status_code == 401:
            return ConnectorResult.err("unauthorized", "invalid bot token")
        if resp.status_code != 200:
            return ConnectorResult.err(
                "platform_error", f"getUpdates returned {resp.status_code}"
            )

        body = resp.json()
        if not body.get("ok"):
            return ConnectorResult.err("platform_error", "getUpdates returned ok=false")

        messages: list[InboxMessage] = []
        for update in body.get("result", []):
            msg = update.get("message")
            if not msg:
                continue  # edited messages, reactions, etc.

            text = msg.get("text", "")
            if not text:
                continue  # photo-only, stickers, etc.

            received_at = datetime.fromtimestamp(msg.get("date", 0), tz=UTC)
            if since and received_at <= since:
                continue

            sender = msg.get("from", {})
            sender_id = str(sender.get("id", ""))
            name_parts = filter(None, [sender.get("first_name"), sender.get("last_name")])
            sender_name: str | None = " ".join(name_parts) or sender.get("username")

            messages.append(
                InboxMessage(
                    platform_message_id=str(msg.get("message_id", "")),
                    thread_id=str(msg.get("chat", {}).get("id", sender_id)),
                    sender_platform_id=sender_id,
                    sender_name=sender_name,
                    content=text,
                    message_type="dm",
                    received_at=received_at,
                )
            )

        return ConnectorResult.ok(messages)

    # ── Analytics (not supported) ─────────────────────────────────────────────

    async def fetch_analytics(
        self,
        account_id: str,
        token_pair: TokenPair,
        post_id: str,
    ) -> ConnectorResult[AnalyticsSnapshot]:
        """Telegram has no public analytics API."""
        return ConnectorResult.err(
            "not_supported",
            "Telegram does not expose post engagement analytics",
        )

    # ── Webhook token validation ──────────────────────────────────────────────

    async def validate_webhook_token(
        self,
        received_token: str,
        expected_token: str,
    ) -> ConnectorResult[WebhookValidationResult]:
        """Compare X-Telegram-Bot-Api-Secret-Token header against expected value.

        Uses hmac.compare_digest for constant-time comparison.
        """
        valid = hmac.compare_digest(received_token, expected_token)
        return ConnectorResult.ok(
            WebhookValidationResult(
                valid=valid,
                reason="" if valid else "secret token mismatch",
            )
        )

    # ── Private helpers ───────────────────────────────────────────────────────

    @staticmethod
    def _safe_json(resp: httpx.Response) -> dict[str, Any]:
        try:
            return resp.json()
        except Exception:
            return {}
