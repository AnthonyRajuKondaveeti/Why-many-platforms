"""FacebookConnector — Facebook Graph API v20.0 implementation.

OAuth flow: Standard Authorization Code (state-only CSRF, no PKCE — FB does not
require it, but we still protect with a Redis state token).

Token lifecycle:
  1. exchange_code()  — code → short-lived user token → long-lived user token
                        → Page access token (permanent for Pages)
  2. refresh_token()  — long-lived user token renewal via fb_exchange_token

Webhook validation uses X-Hub-Signature-256 (identical to Instagram / Meta).

Security rules
──────────────
• App secret is fetched from SecretProvider, never hardcoded.
• HMAC-SHA256 webhook validation uses hmac.compare_digest (constant-time).
• All API errors map to ConnectorResult.err() — never raises on API failures.
• TokenPair fields are never logged.
"""

from __future__ import annotations

import hashlib
import hmac
import logging
from datetime import UTC, datetime, timedelta
from urllib.parse import urlencode

import httpx

from shared.config.secrets import SecretProvider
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

# ── Facebook Graph API constants ──────────────────────────────────────────────

_GRAPH_BASE = "https://graph.facebook.com/v20.0"
_AUTH_URL = "https://www.facebook.com/v20.0/dialog/oauth"
_TOKEN_URL = f"{_GRAPH_BASE}/oauth/access_token"

_LONG_LIVED_TOKEN_TTL_DAYS = 60

_CLIENT_SECRET_KEY = "FACEBOOK_CLIENT_SECRET"


class FacebookConnector:
    """Facebook Graph API v20.0 connector.

    Connects to Facebook Pages (business accounts). After the user grants
    permission, we exchange for a long-lived user token, then fetch the Page
    access token (permanent) for the selected page.

    Usage:
        async with httpx.AsyncClient() as http:
            connector = FacebookConnector(
                client_id=settings.facebook_client_id,
                secret_provider=get_secret_provider(),
                client=http,
            )
            result = await connector.exchange_code(code, redirect_uri)
    """

    platform: str = "facebook"

    def __init__(
        self,
        client_id: str,
        secret_provider: SecretProvider,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self._client_id = client_id
        self._secret_provider = secret_provider
        self._http = client or httpx.AsyncClient(
            timeout=httpx.Timeout(connect=5.0, read=30.0, write=10.0, pool=5.0),
            headers={"User-Agent": "PyCore-SocialHub/1.0"},
        )

    # ── Authorization URL builder ─────────────────────────────────────────────

    def build_auth_url(
        self,
        redirect_uri: str,
        state: str,
        config_id: str | None = None,
        scopes: list[str] | None = None,
        code_challenge: str | None = None,
        code_challenge_method: str | None = None,
    ) -> str:
        """Construct the Facebook OAuth authorization URL.

        Supports both flows:
        - Business Login (preferred for live apps): pass config_id — permissions
          are defined in the Meta portal configuration, scope is omitted.
        - Standard Login: pass scopes — for legacy or development use.

        Args:
            redirect_uri:          Must match the app's registered callback URI exactly.
            state:                 CSRF state token (stored in Redis by the caller).
            config_id:             Business Login Configuration ID from Meta portal.
            scopes:                Fallback scope list when config_id is not provided.
            code_challenge:        S256 code challenge for PKCE.
            code_challenge_method: Must be "S256" when code_challenge is provided.

        Returns:
            Full authorization URL to open in the browser popup.
        """
        params: dict[str, str] = {
            "client_id": self._client_id,
            "redirect_uri": redirect_uri,
            "response_type": "code",
            "state": state,
        }
        if config_id:
            # Business Login flow — permissions defined in the portal config
            params["config_id"] = config_id
        else:
            # Standard login fallback
            if scopes is None:
                scopes = [
                    "pages_show_list",
                    "pages_manage_posts",
                    "pages_read_engagement",
                    "pages_messaging",
                    "pages_manage_metadata",
                ]
            params["scope"] = ",".join(scopes)

        if code_challenge and code_challenge_method:
            params["code_challenge"] = code_challenge
            params["code_challenge_method"] = code_challenge_method
        return f"{_AUTH_URL}?{urlencode(params)}"

    # ── OAuth: exchange_code ──────────────────────────────────────────────────

    async def exchange_code(
        self,
        code: str,
        redirect_uri: str,
        code_verifier: str | None = None,
    ) -> ConnectorResult[TokenPair]:
        """Exchange authorization code → long-lived Page TokenPair.

        Step 1: code → short-lived user token (with PKCE code_verifier if provided)
        Step 2: short-lived → long-lived user token (60 days)
        Step 3: long-lived user token → Page access token (permanent)

        Args:
            code_verifier: PKCE verifier matching the code_challenge sent in build_auth_url.

        Returns:
            ConnectorResult[TokenPair] with the first connected Page token.
            error_codes: "invalid_code", "network_error", "platform_error".
        """
        try:
            client_secret = await self._secret_provider.get(_CLIENT_SECRET_KEY)
        except Exception as exc:
            logger.error("facebook exchange_code: secret load failed: %s", type(exc).__name__)
            return ConnectorResult.err("platform_error", "failed to load credentials")

        # Step 1 — short-lived user token
        short_result = await self._fetch_short_lived_token(code, redirect_uri, client_secret, code_verifier)
        if not short_result.success:
            return short_result
        assert short_result.data is not None
        short_token = short_result.data.access_token

        # Step 2 — long-lived user token
        long_result = await self._fetch_long_lived_token(short_token, client_secret)
        if not long_result.success:
            return long_result
        assert long_result.data is not None
        long_token = long_result.data

        # Step 3 — Page access token (permanent)
        return await self._fetch_page_token(long_token)

    async def _fetch_short_lived_token(
        self,
        code: str,
        redirect_uri: str,
        client_secret: str,
        code_verifier: str | None = None,
    ) -> ConnectorResult[TokenPair]:
        try:
            params: dict[str, str] = {
                "client_id": self._client_id,
                "client_secret": client_secret,
                "redirect_uri": redirect_uri,
                "code": code,
            }
            if code_verifier:
                params["code_verifier"] = code_verifier
            resp = await self._http.get(_TOKEN_URL, params=params)
        except httpx.RequestError as exc:
            return ConnectorResult.err(
                "network_error", f"token request failed: {type(exc).__name__}"
            )

        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", "60"))
            return ConnectorResult.err("rate_limited", "rate limited by Facebook", retry_after=retry_after)

        if resp.status_code != 200:
            body = self._safe_json(resp)
            err_type = body.get("error", {}).get("type", "") if isinstance(body, dict) else ""
            logger.warning(
                "facebook: short-lived token exchange failed status=%d type=%s",
                resp.status_code, err_type,
            )
            if resp.status_code in (400, 401):
                return ConnectorResult.err("invalid_code", "authorization code rejected by Facebook")
            return ConnectorResult.err("platform_error", f"token endpoint returned {resp.status_code}")

        body = resp.json()
        return ConnectorResult.ok(
            TokenPair(access_token=body["access_token"], platform_user_id="")
        )

    async def _fetch_long_lived_token(
        self,
        short_lived_token: str,
        client_secret: str,
    ) -> ConnectorResult[TokenPair]:
        try:
            resp = await self._http.get(
                _TOKEN_URL,
                params={
                    "grant_type": "fb_exchange_token",
                    "client_id": self._client_id,
                    "client_secret": client_secret,
                    "fb_exchange_token": short_lived_token,
                },
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err(
                "network_error", f"long-lived exchange failed: {type(exc).__name__}"
            )

        if resp.status_code != 200:
            logger.warning("facebook: fb_exchange_token returned status=%d", resp.status_code)
            return ConnectorResult.err("platform_error", f"fb_exchange_token returned {resp.status_code}")

        body = resp.json()
        access_token: str = body.get("access_token", "")
        expires_in_sec = int(body.get("expires_in", _LONG_LIVED_TOKEN_TTL_DAYS * 86400))
        expires_at = datetime.now(UTC) + timedelta(seconds=expires_in_sec)

        return ConnectorResult.ok(
            TokenPair(access_token=access_token, platform_user_id="", expires_at=expires_at)
        )

    async def _fetch_page_token(
        self,
        user_token_pair: TokenPair,
    ) -> ConnectorResult[TokenPair]:
        """Fetch the first authorized Page's permanent access token."""
        try:
            resp = await self._http.get(
                f"{_GRAPH_BASE}/me/accounts",
                params={
                    "fields": "id,name,access_token",
                    "access_token": user_token_pair.access_token,
                },
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err(
                "network_error", f"me/accounts failed: {type(exc).__name__}"
            )

        if resp.status_code != 200:
            logger.warning("facebook: me/accounts returned status=%d", resp.status_code)
            return ConnectorResult.err("platform_error", f"me/accounts returned {resp.status_code}")

        pages = resp.json().get("data", [])
        if not pages:
            return ConnectorResult.err(
                "not_found",
                "No Facebook Pages found. Make sure your account manages at least one Page.",
            )

        # Use the first Page; multi-page selection can be added in the UI later.
        page = pages[0]
        return ConnectorResult.ok(
            TokenPair(
                access_token=page["access_token"],
                platform_user_id=str(page["id"]),
                platform_username=page.get("name"),
                # Page access tokens do not expire (None signals no expiry)
                expires_at=None,
                scopes=["pages_show_list", "pages_manage_posts", "pages_read_engagement", "pages_messaging", "pages_manage_metadata"],
            )
        )

    # ── OAuth: refresh_token ──────────────────────────────────────────────────

    async def refresh_token(
        self,
        current_token_pair: TokenPair,
    ) -> ConnectorResult[TokenPair]:
        """Refresh a long-lived Facebook user token via fb_exchange_token.

        Long-lived user tokens are valid for 60 days.  Calling this endpoint
        before expiry resets the 60-day window (no new token is issued for
        permanent Page tokens, but user tokens stored directly must be renewed).

        Reference: developers.facebook.com/docs/facebook-login/guides/access-tokens/get-long-lived/
        """
        try:
            client_secret = await self._secret_provider.get(_CLIENT_SECRET_KEY)
        except Exception as exc:
            return ConnectorResult.err("config_error", f"Missing Facebook client secret: {exc}")

        try:
            resp = await self._http.get(
                _TOKEN_URL,
                params={
                    "grant_type": "fb_exchange_token",
                    "client_id": self._client_id,
                    "client_secret": client_secret,
                    "fb_exchange_token": current_token_pair.access_token,
                },
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err("network_error", f"token refresh failed: {type(exc).__name__}")

        if resp.status_code in (400, 401):
            return ConnectorResult.err("unauthorized", "Facebook token revoked or expired")
        if resp.status_code != 200:
            return ConnectorResult.err(
                "platform_error", f"fb_exchange_token returned {resp.status_code}"
            )

        body = resp.json()
        new_access_token: str = body.get("access_token", "")
        if not new_access_token:
            return ConnectorResult.err("platform_error", "fb_exchange_token returned no access_token")

        expires_in = int(body.get("expires_in", _LONG_LIVED_TOKEN_TTL_DAYS * 86400))
        return ConnectorResult.ok(
            TokenPair(
                access_token=new_access_token,
                refresh_token=None,    # Facebook long-lived tokens carry no refresh token
                platform_user_id=current_token_pair.platform_user_id,
                platform_username=current_token_pair.platform_username,
                expires_at=datetime.now(UTC) + timedelta(seconds=expires_in),
                scopes=current_token_pair.scopes,
            )
        )

    # ── Publishing ─────────────────────────────────────────────────────────────

    async def publish_post(
        self,
        account_id: str,
        token_pair: TokenPair,
        request: PublishRequest,
    ) -> ConnectorResult[PublishResult]:
        """Publish a post to a Facebook Page."""
        page_id = token_pair.platform_user_id
        params: dict = {"access_token": token_pair.access_token, "message": request.content}

        try:
            if request.media_urls:
                # Photo post
                resp = await self._http.post(
                    f"{_GRAPH_BASE}/{page_id}/photos",
                    params={**params, "url": request.media_urls[0]},
                )
            else:
                resp = await self._http.post(f"{_GRAPH_BASE}/{page_id}/feed", params=params)
        except httpx.RequestError as exc:
            return ConnectorResult.err("network_error", f"publish failed: {type(exc).__name__}")

        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", "60"))
            return ConnectorResult.err("rate_limited", "rate limited", retry_after=retry_after)

        if resp.status_code not in (200, 201):
            return ConnectorResult.err("platform_error", f"feed/photos returned {resp.status_code}")

        post_id = resp.json().get("id", "")
        return ConnectorResult.ok(
            PublishResult(
                platform_post_id=post_id,
                url=f"https://www.facebook.com/{post_id}",
                published_at=datetime.now(UTC),
            )
        )

    # ── Inbox / messaging ──────────────────────────────────────────────────────

    async def fetch_messages(
        self,
        account_id: str,
        token_pair: TokenPair,
        since: datetime | None = None,
    ) -> ConnectorResult[list[InboxMessage]]:
        """Fetch Facebook Page conversations (Messenger DMs)."""
        page_id = token_pair.platform_user_id
        try:
            resp = await self._http.get(
                f"{_GRAPH_BASE}/{page_id}/conversations",
                params={
                    "fields": "messages{id,created_time,from,message}",
                    "access_token": token_pair.access_token,
                },
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err("network_error", f"fetch_messages failed: {type(exc).__name__}")

        if resp.status_code == 429:
            return ConnectorResult.err("rate_limited", "rate limited")

        if resp.status_code != 200:
            return ConnectorResult.err("platform_error", f"conversations returned {resp.status_code}")

        messages: list[InboxMessage] = []
        for conv in resp.json().get("data", []):
            thread_id = conv.get("id", "")
            for msg in conv.get("messages", {}).get("data", []):
                received_at = self._parse_dt(msg.get("created_time", ""))
                if since and received_at <= since:
                    continue
                sender = msg.get("from", {})
                messages.append(InboxMessage(
                    platform_message_id=msg.get("id", ""),
                    thread_id=thread_id,
                    sender_platform_id=str(sender.get("id", "")),
                    sender_name=sender.get("name"),
                    content=msg.get("message", ""),
                    message_type="dm",
                    received_at=received_at,
                ))

        messages.sort(key=lambda m: m.received_at, reverse=True)
        return ConnectorResult.ok(messages)

    async def send_dm(
        self,
        account_id: str,
        token_pair: TokenPair,
        recipient_id: str,
        content: str,
    ) -> ConnectorResult[str]:
        """Send a Messenger DM reply to a user (PSID) from the Page.

        Uses messaging_type=RESPONSE which is required for replies within the
        24-hour standard messaging window.
        """
        page_id = token_pair.platform_user_id
        try:
            resp = await self._http.post(
                f"{_GRAPH_BASE}/{page_id}/messages",
                params={"access_token": token_pair.access_token},
                json={
                    "recipient": {"id": recipient_id},
                    "message": {"text": content},
                    "messaging_type": "RESPONSE",
                },
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err("network_error", f"send_dm failed: {type(exc).__name__}")

        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", "60"))
            return ConnectorResult.err("rate_limited", "rate limited by Facebook", retry_after=retry_after)

        if resp.status_code not in (200, 201):
            body = self._safe_json(resp)
            err_msg = (
                body.get("error", {}).get("message", f"send_dm returned {resp.status_code}")
                if isinstance(body, dict)
                else f"send_dm returned {resp.status_code}"
            )
            logger.warning("facebook: send_dm failed status=%d msg=%s", resp.status_code, err_msg)
            return ConnectorResult.err("platform_error", err_msg)

        return ConnectorResult.ok(resp.json().get("message_id", ""))

    async def reply(
        self,
        account_id: str,
        token_pair: TokenPair,
        thread_id: str,
        content: str,
    ) -> ConnectorResult[str]:
        """Reply to a Facebook post comment using the Graph API comments endpoint."""
        try:
            resp = await self._http.post(
                f"{_GRAPH_BASE}/{thread_id}/comments",
                params={"access_token": token_pair.access_token},
                json={"message": content},
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err("network_error", f"reply failed: {type(exc).__name__}")

        if resp.status_code not in (200, 201):
            return ConnectorResult.err("platform_error", f"reply returned {resp.status_code}: {resp.text}")

        data = resp.json()
        return ConnectorResult.ok(data.get("id", ""))

    # ── Analytics ──────────────────────────────────────────────────────────────

    async def fetch_analytics(
        self,
        account_id: str,
        token_pair: TokenPair,
        post_id: str,
    ) -> ConnectorResult[AnalyticsSnapshot]:
        """Fetch engagement metrics for a published Facebook Page post."""
        try:
            resp = await self._http.get(
                f"{_GRAPH_BASE}/{post_id}/insights",
                params={
                    "metric": "post_impressions,post_impressions_unique,post_reactions_by_type_total,post_clicks",
                    "access_token": token_pair.access_token,
                },
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err("network_error", f"fetch_analytics failed: {type(exc).__name__}")

        if resp.status_code == 404:
            return ConnectorResult.err("not_found", f"post {post_id} not found on Facebook")

        if resp.status_code != 200:
            return ConnectorResult.err("platform_error", f"insights returned {resp.status_code}")

        metrics: dict[str, int] = {}
        for item in resp.json().get("data", []):
            vals = item.get("values", [{}])
            metrics[item["name"]] = vals[-1].get("value", 0) if vals else 0

        reactions = metrics.get("post_reactions_by_type_total", 0)
        likes = reactions if isinstance(reactions, int) else sum(reactions.values()) if isinstance(reactions, dict) else 0

        return ConnectorResult.ok(
            AnalyticsSnapshot(
                platform_post_id=post_id,
                reach=metrics.get("post_impressions_unique", 0),
                impressions=metrics.get("post_impressions", 0),
                likes=likes,
                comments=0,
                shares=0,
                saves=0,
                synced_at=datetime.now(UTC),
            )
        )

    # ── Webhook validation ─────────────────────────────────────────────────────

    async def validate_webhook(
        self,
        payload: bytes,
        signature: str,
    ) -> ConnectorResult[WebhookValidationResult]:
        """Validate Facebook webhook via HMAC-SHA256 (X-Hub-Signature-256).

        Facebook sends: ``X-Hub-Signature-256: sha256=<hex>``
        Uses app secret (not page token) for signing — same pattern as Instagram.
        """
        try:
            app_secret = await self._secret_provider.get(_CLIENT_SECRET_KEY)
        except Exception as exc:
            logger.error("facebook: webhook secret load failed: %s", type(exc).__name__)
            return ConnectorResult.err("platform_error", "could not load webhook secret")

        hex_sig = signature.removeprefix("sha256=")
        expected = hmac.new(
            app_secret.encode("utf-8"),
            payload,
            hashlib.sha256,
        ).hexdigest()

        valid = hmac.compare_digest(expected, hex_sig)
        return ConnectorResult.ok(
            WebhookValidationResult(
                valid=valid,
                reason="" if valid else "HMAC-SHA256 mismatch",
            )
        )

    # ── Private helpers ────────────────────────────────────────────────────────

    @staticmethod
    def _parse_dt(dt_str: str) -> datetime:
        try:
            return datetime.fromisoformat(dt_str.replace("Z", "+00:00"))
        except (ValueError, AttributeError):
            return datetime.now(UTC)

    @staticmethod
    def _safe_json(resp: httpx.Response):
        try:
            return resp.json()
        except Exception:
            return {}
