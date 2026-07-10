"""InstagramConnector — Instagram Graph API v20.0 implementation.

OAuth flow: PKCE Authorization Code (no implicit grant).
Token lifecycle:
  1. exchange_code()   — short-lived token → long-lived token (ig_exchange_token)
  2. refresh_token()   — long-lived token renewal (ig_refresh_token, every 60 days)

Security rules
──────────────
• App secret is fetched from the SecretProvider, never hardcoded or env-var.
• HMAC-SHA256 webhook validation uses hmac.compare_digest (constant-time).
• All API errors map to ConnectorResult.err() — this class never raises on
  API-level failures.
• TokenPair fields are never logged — the class __repr__ redacts them.
• The httpx.AsyncClient is injected at construction for testability.
• Access tokens are passed via ``Authorization: Bearer`` header, NOT as URL
  query parameters, so they do not appear in httpx request logs or server
  access logs.

Bearer vs query-param: which endpoints require query-param
──────────────────────────────────────────────────────────
Three OAuth token-exchange calls cannot use Bearer because they either have
no token yet or are the Meta-defined endpoints that only accept the token as
a query parameter per their published spec:

  1. _fetch_short_lived_token  → POST api.instagram.com/oauth/access_token
       No token exists yet; uses client_id + client_secret + code in the
       form body.  Not applicable.

  2. _fetch_long_lived_token   → GET graph.instagram.com/v20.0/access_token
       Meta's ig_exchange_token endpoint requires ``access_token=`` as a
       query parameter.  Authorization: Bearer is not accepted here.

  3. refresh_token             → GET graph.instagram.com/v20.0/refresh_access_token
       Meta's ig_refresh_token endpoint requires ``access_token=`` as a
       query parameter.  Authorization: Bearer is not accepted here.

All other Graph API calls (messaging, publishing, comments, analytics, /me)
use ``Authorization: Bearer`` exclusively.

Rate limiting (Instagram Graph API)
• Standard limit: 200 calls/hour/token.
• Responses include X-Business-Use-Case-Usage or x-app-usage headers.
• On 429: parse Retry-After header; set retry_after on ConnectorResult.
"""

from __future__ import annotations

import hashlib
import hmac
import logging
from datetime import UTC, datetime, timedelta
from typing import Any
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

# ── Instagram Graph API constants ─────────────────────────────────────────────

_GRAPH_BASE = "https://graph.instagram.com/v20.0"
_AUTH_URL = "https://www.instagram.com/oauth/authorize"
_TOKEN_URL = "https://api.instagram.com/oauth/access_token"
_EXCHANGE_URL = f"{_GRAPH_BASE}/access_token"       # ig_exchange_token
_REFRESH_URL = f"{_GRAPH_BASE}/refresh_access_token"  # ig_refresh_token

# Long-lived tokens valid for 60 days
_LONG_LIVED_TOKEN_TTL_DAYS = 60

# Secret provider keys
_APP_SECRET_KEY = "INSTAGRAM_APP_SECRET"
_CLIENT_SECRET_KEY = "INSTAGRAM_CLIENT_SECRET"


class InstagramConnector:
    """Instagram Graph API v20.0 connector.

    Stateless — credentials are passed as method arguments (never stored on self).
    The injected httpx.AsyncClient is shared across method calls for connection
    pooling; callers manage its lifecycle.

    Usage:
        async with httpx.AsyncClient() as http:
            connector = InstagramConnector(
                client_id=settings.instagram_client_id,
                secret_provider=get_secret_provider(),
                client=http,
            )
            result = await connector.exchange_code(code, redirect_uri, verifier)
    """

    platform: str = "instagram"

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
        code_challenge: str,
        scopes: list[str] | None = None,
    ) -> str:
        """Construct the Instagram OAuth authorization URL.

        Args:
            redirect_uri:   Must match the app's registered callback URI exactly.
            state:          CSRF/PKCE state token (stored in Redis by the caller).
            code_challenge: base64url(sha256(code_verifier)) for PKCE S256.
            scopes:         Requested permission scopes (defaults to DM + basic).

        Returns:
            The full authorization URL to open in the browser popup.
        """
        if scopes is None:
            scopes = [
                "instagram_business_basic",
                "instagram_business_manage_messages",
                "instagram_business_manage_comments",
            ]
        params = {
            "client_id": self._client_id,
            "redirect_uri": redirect_uri,
            "scope": ",".join(scopes),
            "response_type": "code",
            "state": state,
            "code_challenge": code_challenge,
            "code_challenge_method": "S256",
        }
        return f"{_AUTH_URL}?{urlencode(params)}"

    # ── OAuth: exchange_code ──────────────────────────────────────────────────

    async def exchange_code(
        self,
        code: str,
        redirect_uri: str,
        code_verifier: str,
    ) -> ConnectorResult[TokenPair]:
        """Exchange authorization code → long-lived TokenPair (PKCE).

        Step 1: Exchange code for short-lived token via POST to _TOKEN_URL.
        Step 2: Upgrade to long-lived token via ig_exchange_token.

        Returns:
            ConnectorResult[TokenPair] with long-lived token on success.
            error_codes: "invalid_code", "network_error", "platform_error".
        """
        try:
            client_secret = await self._secret_provider.get(_CLIENT_SECRET_KEY)
        except Exception as exc:
            logger.error("instagram exchange_code: secret load failed: %s", type(exc).__name__)
            return ConnectorResult.err("platform_error", "failed to load credentials")

        # Step 1 — short-lived token
        short_result = await self._fetch_short_lived_token(
            code, redirect_uri, code_verifier, client_secret
        )
        if not short_result.success:
            return short_result

        assert short_result.data is not None
        short_token = short_result.data.access_token

        # Step 2 — long-lived token
        return await self._fetch_long_lived_token(short_token, client_secret)

    async def _fetch_short_lived_token(
        self,
        code: str,
        redirect_uri: str,
        code_verifier: str,
        client_secret: str,
    ) -> ConnectorResult[TokenPair]:
        try:
            resp = await self._http.post(
                _TOKEN_URL,
                data={
                    "client_id": self._client_id,
                    "client_secret": client_secret,
                    "grant_type": "authorization_code",
                    "redirect_uri": redirect_uri,
                    "code": code,
                    "code_verifier": code_verifier,
                },
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err(
                "network_error", f"token request failed: {type(exc).__name__}"
            )

        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", "60"))
            return ConnectorResult.err(
                "rate_limited", "rate limited by Instagram", retry_after=retry_after
            )

        if resp.status_code != 200:
            body = self._safe_json(resp)
            err_type = (body.get("error_type", "") if isinstance(body, dict) else "")
            logger.warning(
                "instagram: short-lived token exchange failed status=%d error_type=%s",
                resp.status_code, err_type,
            )
            if resp.status_code in (400, 401):
                return ConnectorResult.err(
                    "invalid_code", "authorization code rejected by Instagram"
                )
            return ConnectorResult.err(
                "platform_error", f"token endpoint returned {resp.status_code}"
            )

        body = resp.json()
        return ConnectorResult.ok(
            TokenPair(
                access_token=body["access_token"],
                platform_user_id=str(body.get("user_id", "")),
            )
        )

    async def _fetch_long_lived_token(
        self,
        short_lived_token: str,
        client_secret: str,
    ) -> ConnectorResult[TokenPair]:
        try:
            resp = await self._http.get(
                _EXCHANGE_URL,
                params={
                    "grant_type": "ig_exchange_token",
                    "client_secret": client_secret,
                    "access_token": short_lived_token,
                },
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err(
                "network_error", f"long-lived exchange failed: {type(exc).__name__}"
            )

        if resp.status_code != 200:
            logger.warning("instagram: ig_exchange_token returned status=%d", resp.status_code)
            return ConnectorResult.err(
                "platform_error", f"ig_exchange_token returned {resp.status_code}"
            )

        body = resp.json()
        access_token: str = body.get("access_token", "")
        expires_in_sec = int(body.get("expires_in", _LONG_LIVED_TOKEN_TTL_DAYS * 86400))
        expires_at = datetime.now(UTC) + timedelta(seconds=expires_in_sec)

        # Fetch profile to resolve user_id and username
        platform_user_id, platform_username = await self._fetch_basic_profile(access_token)

        return ConnectorResult.ok(
            TokenPair(
                access_token=access_token,
                platform_user_id=platform_user_id,
                platform_username=platform_username,
                expires_at=expires_at,
                scopes=body.get("permissions", "").split(",") if body.get("permissions") else [],
            )
        )

    # ── OAuth: refresh_token ──────────────────────────────────────────────────

    async def refresh_token(
        self,
        current_token_pair: TokenPair,
    ) -> ConnectorResult[TokenPair]:
        """Refresh a long-lived Instagram token via ig_refresh_token.

        Instagram long-lived tokens can be refreshed while still valid.
        They expire after 60 days with no refresh — re-auth is required.

        Returns:
            ConnectorResult[TokenPair] with a fresh token on success.
            error_code "unauthorized" if the token is expired/revoked.
        """
        try:
            resp = await self._http.get(
                _REFRESH_URL,
                params={
                    "grant_type": "ig_refresh_token",
                    "access_token": current_token_pair.access_token,
                },
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err(
                "network_error", f"token refresh failed: {type(exc).__name__}"
            )

        if resp.status_code == 400:
            logger.warning("instagram: ig_refresh_token rejected (400) — token expired or revoked")
            return ConnectorResult.err(
                "unauthorized", "Instagram token expired or revoked; re-auth required"
            )

        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", "300"))
            return ConnectorResult.err(
                "rate_limited", "rate limited during token refresh", retry_after=retry_after
            )

        if resp.status_code != 200:
            return ConnectorResult.err(
                "platform_error", f"ig_refresh_token returned {resp.status_code}"
            )

        body = resp.json()
        access_token: str = body.get("access_token", "")
        expires_in_sec = int(body.get("expires_in", _LONG_LIVED_TOKEN_TTL_DAYS * 86400))
        expires_at = datetime.now(UTC) + timedelta(seconds=expires_in_sec)

        return ConnectorResult.ok(
            TokenPair(
                access_token=access_token,
                platform_user_id=current_token_pair.platform_user_id,
                platform_username=current_token_pair.platform_username,
                refresh_token=current_token_pair.refresh_token,
                expires_at=expires_at,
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
        """Publish a post via the Instagram Graph API (two-step: create → publish)."""
        user_id = token_pair.platform_user_id

        # Step 1: Create media container
        create_params: dict[str, Any] = {"caption": request.content}
        if request.media_urls:
            create_params["image_url"] = request.media_urls[0]
            create_params["media_type"] = "IMAGE"
        else:
            # Instagram requires media; text-only not supported in Graph API
            create_params["media_type"] = "IMAGE"

        try:
            create_resp = await self._http.post(
                f"{_GRAPH_BASE}/{user_id}/media",
                params=create_params,
                headers=self._bearer_headers(token_pair.access_token),
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err(
                "network_error", f"media create failed: {type(exc).__name__}"
            )

        if create_resp.status_code == 429:
            retry_after, remaining = self._parse_rate_limit(create_resp)
            return ConnectorResult.err(
                "rate_limited", "rate limited",
                retry_after=retry_after, rate_limit_remaining=remaining,
            )

        if create_resp.status_code not in (200, 201):
            return ConnectorResult.err(
                "platform_error", f"media create returned {create_resp.status_code}"
            )

        creation_id = create_resp.json().get("id", "")

        # Step 2: Publish the container
        try:
            pub_resp = await self._http.post(
                f"{_GRAPH_BASE}/{user_id}/media_publish",
                params={"creation_id": creation_id},
                headers=self._bearer_headers(token_pair.access_token),
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err(
                "network_error", f"media publish failed: {type(exc).__name__}"
            )

        if pub_resp.status_code == 429:
            retry_after, remaining = self._parse_rate_limit(pub_resp)
            return ConnectorResult.err(
                "rate_limited", "rate limited",
                retry_after=retry_after, rate_limit_remaining=remaining,
            )

        if pub_resp.status_code not in (200, 201):
            return ConnectorResult.err(
                "platform_error", f"media_publish returned {pub_resp.status_code}"
            )

        post_id = pub_resp.json().get("id", "")
        return ConnectorResult.ok(
            PublishResult(
                platform_post_id=post_id,
                url=f"https://www.instagram.com/p/{post_id}/",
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
        """Fetch Instagram Direct Messages via the Conversations API."""
        user_id = token_pair.platform_user_id
        try:
            resp = await self._http.get(
                f"{_GRAPH_BASE}/{user_id}/conversations",
                params={"fields": "messages{id,created_time,from,message}"},
                headers=self._bearer_headers(token_pair.access_token),
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err(
                "network_error", f"fetch_messages failed: {type(exc).__name__}"
            )

        if resp.status_code == 429:
            retry_after, remaining = self._parse_rate_limit(resp)
            return ConnectorResult.err(
                "rate_limited", "rate limited",
                retry_after=retry_after, rate_limit_remaining=remaining,
            )

        if resp.status_code != 200:
            return ConnectorResult.err(
                "platform_error", f"conversations returned {resp.status_code}"
            )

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

    async def fetch_comments(
        self,
        account_id: str,
        token_pair: TokenPair,
        post_id: str,
        since: datetime | None = None,
    ) -> ConnectorResult[list[InboxMessage]]:
        """Fetch comments on a specific Instagram post."""
        try:
            resp = await self._http.get(
                f"{_GRAPH_BASE}/{post_id}/comments",
                params={"fields": "id,text,timestamp,from"},
                headers=self._bearer_headers(token_pair.access_token),
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err(
                "network_error", f"fetch_comments failed: {type(exc).__name__}"
            )

        if resp.status_code == 429:
            retry_after, remaining = self._parse_rate_limit(resp)
            return ConnectorResult.err(
                "rate_limited", "rate limited",
                retry_after=retry_after, rate_limit_remaining=remaining,
            )

        if resp.status_code != 200:
            return ConnectorResult.err("platform_error", f"comments returned {resp.status_code}")

        comments: list[InboxMessage] = []
        for item in resp.json().get("data", []):
            received_at = self._parse_dt(item.get("timestamp", ""))
            if since and received_at <= since:
                continue
            sender = item.get("from", {})
            comments.append(InboxMessage(
                platform_message_id=item.get("id", ""),
                thread_id=post_id,
                sender_platform_id=str(sender.get("id", "")),
                sender_name=sender.get("name"),
                content=item.get("text", ""),
                message_type="comment",
                received_at=received_at,
            ))

        comments.sort(key=lambda m: m.received_at, reverse=True)
        return ConnectorResult.ok(comments)

    async def send_dm(
        self,
        account_id: str,
        token_pair: TokenPair,
        recipient_id: str,
        content: str,
    ) -> ConnectorResult[str]:
        """Send an Instagram Direct Message via the Messaging API.

        Uses POST /{ig-user-id}/messages — distinct from the comment reply
        endpoint.  recipient_id is the sender's Instagram-scoped user ID
        (stored on InboxMessage.sender_platform_id).
        """
        user_id = token_pair.platform_user_id
        try:
            resp = await self._http.post(
                f"{_GRAPH_BASE}/{user_id}/messages",
                json={
                    "recipient": {"id": recipient_id},
                    "message": {"text": content},
                },
                headers=self._bearer_headers(token_pair.access_token),
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err("network_error", f"send_dm failed: {type(exc).__name__}")

        if resp.status_code == 429:
            retry_after, remaining = self._parse_rate_limit(resp)
            return ConnectorResult.err(
                "rate_limited", "rate limited",
                retry_after=retry_after, rate_limit_remaining=remaining,
            )

        if resp.status_code not in (200, 201):
            return ConnectorResult.err("platform_error", f"send_dm returned {resp.status_code}")

        return ConnectorResult.ok(resp.json().get("message_id", ""))

    async def reply(
        self,
        account_id: str,
        token_pair: TokenPair,
        thread_id: str,
        content: str,
    ) -> ConnectorResult[str]:
        """Post a reply to an Instagram comment thread."""
        try:
            resp = await self._http.post(
                f"{_GRAPH_BASE}/{thread_id}/replies",
                params={"message": content},
                headers=self._bearer_headers(token_pair.access_token),
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err("network_error", f"reply failed: {type(exc).__name__}")

        if resp.status_code == 429:
            retry_after, remaining = self._parse_rate_limit(resp)
            return ConnectorResult.err(
                "rate_limited", "rate limited",
                retry_after=retry_after, rate_limit_remaining=remaining,
            )

        if resp.status_code not in (200, 201):
            return ConnectorResult.err("platform_error", f"reply returned {resp.status_code}")

        return ConnectorResult.ok(resp.json().get("id", ""))

    # ── Analytics ──────────────────────────────────────────────────────────────

    async def fetch_analytics(
        self,
        account_id: str,
        token_pair: TokenPair,
        post_id: str,
    ) -> ConnectorResult[AnalyticsSnapshot]:
        """Fetch engagement metrics for a published Instagram post."""
        try:
            resp = await self._http.get(
                f"{_GRAPH_BASE}/{post_id}/insights",
                params={"metric": "reach,impressions,likes_count,comments_count,shares,saved"},
                headers=self._bearer_headers(token_pair.access_token),
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err(
                "network_error", f"fetch_analytics failed: {type(exc).__name__}"
            )

        if resp.status_code == 404:
            return ConnectorResult.err("not_found", f"post {post_id} not found on Instagram")

        if resp.status_code == 429:
            retry_after, remaining = self._parse_rate_limit(resp)
            return ConnectorResult.err(
                "rate_limited", "rate limited",
                retry_after=retry_after, rate_limit_remaining=remaining,
            )

        if resp.status_code != 200:
            return ConnectorResult.err("platform_error", f"insights returned {resp.status_code}")

        metrics: dict[str, int] = {}
        for item in resp.json().get("data", []):
            val = item.get("values", [{}])
            metrics[item["name"]] = val[0].get("value", 0) if val else 0

        return ConnectorResult.ok(
            AnalyticsSnapshot(
                platform_post_id=post_id,
                reach=metrics.get("reach", 0),
                impressions=metrics.get("impressions", 0),
                likes=metrics.get("likes_count", 0),
                comments=metrics.get("comments_count", 0),
                shares=metrics.get("shares", 0),
                saves=metrics.get("saved", 0),
                synced_at=datetime.now(UTC),
            )
        )

    # ── Webhook validation ─────────────────────────────────────────────────────

    async def validate_webhook(
        self,
        payload: bytes,
        signature: str,
    ) -> ConnectorResult[WebhookValidationResult]:
        """Validate Instagram webhook via HMAC-SHA256 (X-Hub-Signature-256).

        Instagram sends: ``X-Hub-Signature-256: sha256=<hex>``
        Comparison uses hmac.compare_digest for constant-time equality.

        Returns:
            success=True, data.valid=True  — valid signature
            success=True, data.valid=False — invalid signature (not an error)
            success=False                  — internal error (secret load failure)
        """
        try:
            app_secret = await self._secret_provider.get(_APP_SECRET_KEY)
        except Exception as exc:
            logger.error("instagram: webhook secret load failed: %s", type(exc).__name__)
            return ConnectorResult.err("platform_error", "could not load webhook secret")

        # Strip "sha256=" prefix if present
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
    def _bearer_headers(access_token: str) -> dict[str, str]:
        """Return the Authorization header for Graph API calls.

        All Graph API endpoints (messaging, publishing, comments, analytics,
        /me) accept Bearer tokens.  The three OAuth token-exchange endpoints
        do not — see module docstring for the full list.
        """
        return {"Authorization": f"Bearer {access_token}"}

    async def _fetch_basic_profile(self, access_token: str) -> tuple[str, str | None]:
        """Fetch platform_user_id and username from /me (best-effort)."""
        try:
            resp = await self._http.get(
                f"{_GRAPH_BASE}/me",
                params={"fields": "id,username"},
                headers=self._bearer_headers(access_token),
            )
            if resp.status_code == 200:
                body = resp.json()
                return str(body.get("id", "")), body.get("username")
        except Exception:
            pass
        return "", None

    @staticmethod
    def _parse_rate_limit(resp: httpx.Response) -> tuple[int, int | None]:
        """Extract retry_after and rate_limit_remaining from response headers."""
        retry_after = int(resp.headers.get("Retry-After", "60"))
        return retry_after, None

    @staticmethod
    def _parse_dt(dt_str: str) -> datetime:
        """Parse ISO-8601 datetime string, returning now() on failure."""
        try:
            return datetime.fromisoformat(dt_str.replace("Z", "+00:00"))
        except (ValueError, AttributeError):
            return datetime.now(UTC)

    @staticmethod
    def _safe_json(resp: httpx.Response) -> Any:
        """Parse JSON body without raising."""
        try:
            return resp.json()
        except Exception:
            return {}
