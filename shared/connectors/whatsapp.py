"""WhatsAppConnector — Meta WhatsApp Business Cloud API integration.

Connect flow (no OAuth popup):
  1. User gets their Phone Number ID and a System User Access Token from
     Meta Developer Portal → WhatsApp → API Setup.
  2. Frontend POSTs both to POST /api/v1/social/accounts/whatsapp/connect.
  3. Server validates credentials via GET /{phone_number_id}?fields=...
  4. Token is AES-256-GCM encrypted and saved to ConnectedAccount with
     platform_user_id = phone_number_id.

Webhook events arrive at the existing /webhooks/meta endpoint.
  object: "whatsapp_business_account"
  entry[].changes[].value.messages[]  — inbound customer messages
  entry[].changes[].value.statuses[]  — delivery receipts (ignored)

Replying:
  POST /{phone_number_id}/messages
  { "messaging_product": "whatsapp", "to": "{customer_wa_id}",
    "type": "text", "text": { "body": "..." } }
"""

from __future__ import annotations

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

_GRAPH_BASE = "https://graph.facebook.com/v20.0"
_TIMEOUT = httpx.Timeout(connect=5.0, read=20.0, write=10.0, pool=5.0)


class WhatsAppConnector:
    """WhatsApp Business Cloud API connector.

    Stateless — all credentials are passed as arguments. phone_number_id is
    stored as platform_user_id in ConnectedAccount; the access token is the
    System User Access Token (permanent token from Meta Business Manager).
    """

    platform: str = "whatsapp"

    def __init__(self, client: httpx.AsyncClient | None = None) -> None:
        self._http = client or httpx.AsyncClient(
            timeout=_TIMEOUT,
            headers={"User-Agent": "PyCore-SocialHub/1.0"},
        )

    # ── Token connect (replaces OAuth flow) ──────────────────────────────────

    async def connect(
        self,
        phone_number_id: str,
        access_token: str,
    ) -> ConnectorResult[TokenPair]:
        """Validate credentials and return a TokenPair.

        Calls GET /{phone_number_id}?fields=verified_name,display_phone_number
        to verify the token has access to the phone number.

        Returns:
            ConnectorResult[TokenPair] on success.
            error_code "unauthorized" if the token is invalid or lacks access.
            error_code "network_error" on connectivity failure.
        """
        url = f"{_GRAPH_BASE}/{phone_number_id}"
        try:
            resp = await self._http.get(
                url,
                params={"fields": "verified_name,display_phone_number"},
                headers={"Authorization": f"Bearer {access_token}"},
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err(
                "network_error", f"Graph API request failed: {type(exc).__name__}"
            )

        if resp.status_code in (400, 401, 403):
            body = self._safe_json(resp)
            msg = body.get("error", {}).get("message", f"HTTP {resp.status_code}")
            return ConnectorResult.err("unauthorized", msg)

        if resp.status_code != 200:
            return ConnectorResult.err(
                "platform_error", f"Graph API returned {resp.status_code}"
            )

        data = resp.json()
        verified_name: str | None = data.get("verified_name")
        display_phone: str | None = data.get("display_phone_number")
        username = verified_name or display_phone or phone_number_id

        return ConnectorResult.ok(
            TokenPair(
                access_token=access_token,
                platform_user_id=phone_number_id,
                platform_username=username,
                refresh_token=None,
                expires_at=None,
                scopes=["whatsapp_business_messaging"],
            )
        )

    # ── Token refresh (System User Tokens do not expire) ──────────────────────

    async def refresh_token(
        self,
        current_token_pair: TokenPair,
    ) -> ConnectorResult[TokenPair]:
        """System User Access Tokens are permanent — return unchanged."""
        return ConnectorResult.ok(current_token_pair)

    # ── Reply to a customer DM ────────────────────────────────────────────────

    async def reply(
        self,
        account_id: str,
        token_pair: TokenPair,
        thread_id: str,
        content: str,
    ) -> ConnectorResult[str]:
        """Send a text reply to a WhatsApp customer.

        thread_id is the customer's WhatsApp phone number (wa_id) stored on
        InboxMessage.sender_platform_id when the webhook was processed.

        Returns ConnectorResult[str] with the platform message ID on success.
        """
        phone_number_id = token_pair.platform_user_id
        url = f"{_GRAPH_BASE}/{phone_number_id}/messages"
        payload = {
            "messaging_product": "whatsapp",
            "recipient_type": "individual",
            "to": thread_id,
            "type": "text",
            "text": {"preview_url": False, "body": content},
        }
        try:
            resp = await self._http.post(
                url,
                json=payload,
                headers={"Authorization": f"Bearer {token_pair.access_token}"},
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err(
                "network_error", f"messages API failed: {type(exc).__name__}"
            )

        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", "30"))
            return ConnectorResult.err(
                "rate_limited", "WhatsApp rate limit hit", retry_after=retry_after
            )

        if resp.status_code in (400, 401, 403):
            body = self._safe_json(resp)
            msg = body.get("error", {}).get("message", f"HTTP {resp.status_code}")
            return ConnectorResult.err("unauthorized", msg)

        if resp.status_code != 200:
            return ConnectorResult.err(
                "platform_error", f"messages API returned {resp.status_code}"
            )

        body = resp.json()
        messages = body.get("messages", [{}])
        wamid: str = messages[0].get("id", "") if messages else ""
        return ConnectorResult.ok(wamid)

    # ── publish_post (broadcasts or replies) ─────────────────────────────────

    async def publish_post(
        self,
        account_id: str,
        token_pair: TokenPair,
        request: PublishRequest,
    ) -> ConnectorResult[PublishResult]:
        """Publish a post or reply via WhatsApp.

        Uses thread_id as the recipient wa_id (phone number).
        """
        recipient = getattr(request, "thread_id", None) or ""
        if not recipient:
            return ConnectorResult.err(
                "invalid_request", "thread_id (recipient wa_id) is required for WhatsApp"
            )
        result = await self.reply(account_id, token_pair, recipient, request.content)
        if not result.success:
            return ConnectorResult.err(
                result.error_code or "platform_error",
                result.error_message or "send failed",
            )
        return ConnectorResult.ok(
            PublishResult(
                platform_post_id=result.data or "",
                url=None,
                published_at=datetime.now(UTC),
            )
        )

    # ── Inbox polling (fallback; webhooks are preferred) ─────────────────────

    async def fetch_messages(
        self,
        account_id: str,
        token_pair: TokenPair,
        since: datetime | None = None,
    ) -> ConnectorResult[list[InboxMessage]]:
        """WhatsApp Cloud API is webhook-only; polling is not supported."""
        return ConnectorResult.err(
            "not_supported",
            "WhatsApp Cloud API does not support message polling; use webhooks",
        )

    # ── Post comments (not supported — WhatsApp has no comment model) ────────

    async def fetch_comments(
        self,
        account_id: str,
        token_pair: TokenPair,
        post_id: str,
        since: datetime | None = None,
    ) -> ConnectorResult[list[InboxMessage]]:
        """WhatsApp Business API has no concept of post comments."""
        return ConnectorResult.err(
            "not_supported",
            "WhatsApp does not support post comments",
        )

    # ── Analytics (not supported at MVP) ─────────────────────────────────────

    async def fetch_analytics(
        self,
        account_id: str,
        token_pair: TokenPair,
        post_id: str,
    ) -> ConnectorResult[AnalyticsSnapshot]:
        """WhatsApp Business API has no per-message engagement analytics."""
        return ConnectorResult.err(
            "not_supported",
            "WhatsApp does not expose per-message engagement analytics",
        )

    # ── Webhook validation (HMAC via shared Meta app secret) ─────────────────

    async def validate_webhook(
        self,
        payload: bytes,
        signature: str,
        secret: str,
    ) -> ConnectorResult[WebhookValidationResult]:
        """WhatsApp uses the same X-Hub-Signature-256 HMAC as Instagram/Facebook.

        Validation is handled centrally in the Meta webhook router; this method
        is provided for completeness.
        """
        import hashlib  # noqa: PLC0415
        import hmac as _hmac  # noqa: PLC0415

        hex_sig = signature.removeprefix("sha256=")
        expected = _hmac.new(
            secret.encode(), payload, hashlib.sha256
        ).hexdigest()
        valid = _hmac.compare_digest(expected, hex_sig)
        return ConnectorResult.ok(
            WebhookValidationResult(
                valid=valid,
                reason="" if valid else "HMAC mismatch",
            )
        )

    # ── Private helpers ───────────────────────────────────────────────────────

    @staticmethod
    def _safe_json(resp: httpx.Response) -> dict[str, Any]:
        try:
            return resp.json()
        except Exception:
            return {}
