"""LinkedInConnector — LinkedIn OAuth 2.0 + REST API v2.

OAuth flow: Authorization Code with PKCE (S256).
Token lifecycle:
  1. exchange_code()  — code → access token (60 days) + refresh token (365 days)
  2. refresh_token()  — refresh token → new access + refresh token pair

Scopes required (add Products in LinkedIn Developer Portal):
  openid, profile, email, w_member_social, offline_access

Posting:
  UGC Posts API — POST /v2/ugcPosts
  Author URN derived from platform_user_id (OpenID sub claim).

Messaging:
  LinkedIn does not expose a public DM API.
  fetch_messages() returns not_supported.

Webhook validation:
  LinkedIn event subscriptions sign payloads with HMAC-SHA256 using the
  client secret. The signature is base64-encoded (not hex) and arrives in
  X-LI-Signature: sha256={base64_digest}.
  Only available for approved Marketing API partners.

Security rules
──────────────
• Client secret fetched from SecretProvider; never hardcoded.
• HMAC comparison uses hmac.compare_digest (constant-time).
• All API errors map to ConnectorResult.err() — never raises on API failures.
• TokenPair fields are never logged.
"""

from __future__ import annotations

import base64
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

_API_BASE = "https://api.linkedin.com/v2"
_AUTH_URL = "https://www.linkedin.com/oauth/v2/authorization"
_TOKEN_URL = "https://www.linkedin.com/oauth/v2/accessToken"
_USERINFO_URL = "https://api.linkedin.com/v2/userinfo"

_RESTLI_HEADERS = {"X-Restli-Protocol-Version": "2.0.0"}

_ACCESS_TOKEN_TTL_DAYS = 60
_REFRESH_TOKEN_TTL_DAYS = 365

_CLIENT_SECRET_KEY = "LINKEDIN_CLIENT_SECRET"
_PRIMARY_SECRET_KEY = "LINKEDIN_PRIMARY_CLIENT_SECRET"
_SECONDARY_SECRET_KEY = "LINKEDIN_SECONDARY_CLIENT_SECRET"
_SECRET_KEYS = [_PRIMARY_SECRET_KEY, _CLIENT_SECRET_KEY, _SECONDARY_SECRET_KEY]

_ORG_URN_PREFIX = "urn:li:organization:"


class LinkedInConnector:
    """LinkedIn REST API v2 connector.

    Stateless — credentials are passed as method arguments. The injected
    httpx.AsyncClient is shared across method calls for connection pooling;
    callers manage its lifecycle.
    """

    platform: str = "linkedin"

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
        code_challenge: str | None = None,
        scopes: list[str] | None = None,
    ) -> str:
        """Construct the LinkedIn OAuth authorization URL.

        LinkedIn standard apps use the Authorization Code flow with client_secret
        (no PKCE). The code_challenge parameter is accepted for compatibility but
        omitted from the URL when None — do not pass it for server-side apps.

        Args:
            redirect_uri:   Must match the app's registered callback URI exactly.
            state:          CSRF state token (stored in Redis by the caller).
            code_challenge: Unused for server-side apps — pass None.
            scopes:         Requested permission scopes (defaults to full set).

        Returns:
            The full authorization URL to open in the browser popup.
        """
        if scopes is None:
            scopes = ["openid", "profile", "email", "w_member_social"]
        params: dict[str, str] = {
            "response_type": "code",
            "client_id": self._client_id,
            "redirect_uri": redirect_uri,
            "state": state,
            "scope": " ".join(scopes),
        }
        return f"{_AUTH_URL}?{urlencode(params)}"

    # ── Credential helpers ────────────────────────────────────────────────────

    async def _load_secrets(self) -> list[str]:
        """Return all configured LinkedIn client secrets in priority order."""
        secrets: list[str] = []
        seen: set[str] = set()
        for key in _SECRET_KEYS:
            try:
                value = await self._secret_provider.get(key)
                if value and value not in seen:
                    secrets.append(value)
                    seen.add(value)
            except Exception:
                pass
        return secrets

    # ── OAuth: exchange_code ──────────────────────────────────────────────────

    async def exchange_code(
        self,
        code: str,
        redirect_uri: str,
        code_verifier: str | None = None,
    ) -> ConnectorResult[TokenPair]:
        """Exchange authorization code → TokenPair (PKCE).

        Calls LinkedIn token endpoint, then fetches the user profile via
        the OpenID Connect userinfo endpoint to populate platform_user_id
        and platform_username.

        Returns:
            ConnectorResult[TokenPair] on success.
            error_codes: "invalid_code", "network_error", "platform_error".
        """
        secrets = await self._load_secrets()
        if not secrets:
            logger.error("linkedin exchange_code: no client secret configured")
            return ConnectorResult.err("platform_error", "failed to load credentials")

        last_result: ConnectorResult[TokenPair] | None = None
        for client_secret in secrets:
            token_data: dict[str, str] = {
                "grant_type": "authorization_code",
                "code": code,
                "redirect_uri": redirect_uri,
                "client_id": self._client_id,
                "client_secret": client_secret,
            }
            if code_verifier:
                token_data["code_verifier"] = code_verifier

            try:
                resp = await self._http.post(
                    _TOKEN_URL,
                    data=token_data,
                    headers={"Content-Type": "application/x-www-form-urlencoded"},
                )
            except httpx.RequestError as exc:
                logger.warning(
                    "linkedin exchange_code: request error with current secret, trying next: %s",
                    type(exc).__name__,
                )
                last_result = ConnectorResult.err(
                    "network_error", f"token request failed: {type(exc).__name__}"
                )
                continue

            if resp.status_code == 429:
                retry_after = int(resp.headers.get("Retry-After", "60"))
                return ConnectorResult.err(
                    "rate_limited", "rate limited by LinkedIn", retry_after=retry_after
                )

            if resp.status_code in (400, 401):
                body = self._safe_json(resp)
                msg = (
                    body.get("error_description")
                    or body.get("error")
                    or f"HTTP {resp.status_code}"
                )
                logger.warning(
                    "linkedin: token exchange failed status=%d error=%s, trying next secret",
                    resp.status_code,
                    msg,
                )
                last_result = ConnectorResult.err("invalid_code", msg)
                continue

            if resp.status_code != 200:
                last_result = ConnectorResult.err(
                    "platform_error", f"token endpoint returned {resp.status_code}"
                )
                continue

            body = resp.json()
            access_token: str = body.get("access_token", "")
            refresh_token: str | None = body.get("refresh_token")
            expires_in = int(body.get("expires_in", _ACCESS_TOKEN_TTL_DAYS * 86400))
            expires_at = datetime.now(UTC) + timedelta(seconds=expires_in)

            platform_user_id, platform_username = await self._fetch_userinfo(access_token)

            return ConnectorResult.ok(
                TokenPair(
                    access_token=access_token,
                    refresh_token=refresh_token,
                    platform_user_id=platform_user_id,
                    platform_username=platform_username,
                    expires_at=expires_at,
                    scopes=body.get("scope", "").split(" ") if body.get("scope") else [],
                )
            )

        return last_result or ConnectorResult.err("platform_error", "all credential attempts failed")

    # ── OAuth: refresh_token ──────────────────────────────────────────────────

    async def refresh_token(
        self,
        current_token_pair: TokenPair,
    ) -> ConnectorResult[TokenPair]:
        """Refresh a LinkedIn access token using the stored refresh token.

        LinkedIn refresh tokens are valid for 365 days. If no refresh token
        is present the user must re-authenticate.

        Returns:
            ConnectorResult[TokenPair] with a fresh token pair on success.
            error_code "unauthorized" if the refresh token is expired/revoked.
        """
        if not current_token_pair.refresh_token:
            return ConnectorResult.err(
                "unauthorized",
                "No refresh token available; user must re-authenticate",
            )

        secrets = await self._load_secrets()
        if not secrets:
            logger.error("linkedin refresh_token: no client secret configured")
            return ConnectorResult.err("platform_error", "failed to load credentials")

        last_result: ConnectorResult[TokenPair] | None = None
        for client_secret in secrets:
            try:
                resp = await self._http.post(
                    _TOKEN_URL,
                    data={
                        "grant_type": "refresh_token",
                        "refresh_token": current_token_pair.refresh_token,
                        "client_id": self._client_id,
                        "client_secret": client_secret,
                    },
                    headers={"Content-Type": "application/x-www-form-urlencoded"},
                )
            except httpx.RequestError as exc:
                logger.warning(
                    "linkedin refresh_token: request error with current secret, trying next: %s",
                    type(exc).__name__,
                )
                last_result = ConnectorResult.err(
                    "network_error", f"token refresh failed: {type(exc).__name__}"
                )
                continue

            if resp.status_code == 429:
                retry_after = int(resp.headers.get("Retry-After", "300"))
                return ConnectorResult.err(
                    "rate_limited", "rate limited during token refresh", retry_after=retry_after
                )

            if resp.status_code in (400, 401):
                logger.warning(
                    "linkedin: refresh_token rejected status=%d — token revoked or expired, trying next secret",
                    resp.status_code,
                )
                last_result = ConnectorResult.err(
                    "unauthorized",
                    "LinkedIn refresh token expired or revoked; re-auth required",
                )
                continue

            if resp.status_code != 200:
                last_result = ConnectorResult.err(
                    "platform_error", f"token refresh returned {resp.status_code}"
                )
                continue

            body = resp.json()
            access_token: str = body.get("access_token", "")
            # LinkedIn may rotate the refresh token; fall back to current if not rotated.
            new_refresh: str | None = body.get("refresh_token") or current_token_pair.refresh_token
            expires_in = int(body.get("expires_in", _ACCESS_TOKEN_TTL_DAYS * 86400))
            expires_at = datetime.now(UTC) + timedelta(seconds=expires_in)

            return ConnectorResult.ok(
                TokenPair(
                    access_token=access_token,
                    refresh_token=new_refresh,
                    platform_user_id=current_token_pair.platform_user_id,
                    platform_username=current_token_pair.platform_username,
                    expires_at=expires_at,
                    scopes=current_token_pair.scopes,
                )
            )

        return last_result or ConnectorResult.err("platform_error", "all credential attempts failed")

    # ── Publishing ─────────────────────────────────────────────────────────────

    async def publish_post(
        self,
        account_id: str,
        token_pair: TokenPair,
        request: PublishRequest,
    ) -> ConnectorResult[PublishResult]:
        """Publish a post to the LinkedIn feed via the UGC Posts API.

        Supports text-only posts and article link shares (first media_url
        used as the article URL). LinkedIn does not support image-only posts
        without the Media Upload API — images are treated as article URLs.
        """
        if token_pair.platform_user_id.startswith(_ORG_URN_PREFIX):
            author_urn = token_pair.platform_user_id
        else:
            author_urn = f"urn:li:person:{token_pair.platform_user_id}"

        if request.media_urls:
            media_category = "ARTICLE"
            media: list[dict] = [
                {
                    "status": "READY",
                    "originalUrl": request.media_urls[0],
                }
            ]
        else:
            media_category = "NONE"
            media = []

        post_body: dict[str, Any] = {
            "author": author_urn,
            "lifecycleState": "PUBLISHED",
            "specificContent": {
                "com.linkedin.ugc.ShareContent": {
                    "shareCommentary": {"text": request.content},
                    "shareMediaCategory": media_category,
                    **({"media": media} if media else {}),
                }
            },
            "visibility": {
                "com.linkedin.ugc.MemberNetworkVisibility": "PUBLIC"
            },
        }

        try:
            resp = await self._http.post(
                f"{_API_BASE}/ugcPosts",
                json=post_body,
                headers={
                    **_RESTLI_HEADERS,
                    "Authorization": f"Bearer {token_pair.access_token}",
                },
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err("network_error", f"publish failed: {type(exc).__name__}")

        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", "60"))
            return ConnectorResult.err(
                "rate_limited", "LinkedIn rate limit hit", retry_after=retry_after
            )

        if resp.status_code in (401, 403):
            return ConnectorResult.err(
                "unauthorized", f"ugcPosts returned {resp.status_code}"
            )

        if resp.status_code not in (200, 201):
            return ConnectorResult.err(
                "platform_error", f"ugcPosts returned {resp.status_code}"
            )

        # LinkedIn returns the URN in the X-RestLi-Id response header.
        post_id: str = (
            resp.headers.get("X-RestLi-Id", "")
            or self._safe_json(resp).get("id", "")
        )
        return ConnectorResult.ok(
            PublishResult(
                platform_post_id=post_id,
                url=f"https://www.linkedin.com/feed/update/{post_id}/",
                published_at=datetime.now(UTC),
            )
        )

    # ── Organization Pages ────────────────────────────────────────────────────

    async def fetch_organization_pages(
        self,
        access_token: str,
    ) -> ConnectorResult[list[dict[str, str]]]:
        """Return the organization pages the authenticated member administers.

        Requires: r_organization_admin scope.
        Each element: {"urn": "urn:li:organization:12345678", "name": "Acme Corp"}.

        Returns an empty list (not an error) when the scope is missing or the
        member admins no pages — the caller should treat this as "no pages".
        """
        try:
            resp = await self._http.get(
                f"{_API_BASE}/organizationalEntityAcls",
                params={"q": "roleAssignee", "role": "ADMINISTRATOR", "state": "APPROVED"},
                headers={**_RESTLI_HEADERS, "Authorization": f"Bearer {access_token}"},
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err(
                "network_error", f"fetch_organization_pages failed: {type(exc).__name__}"
            )

        if resp.status_code in (401, 403):
            logger.warning(
                "linkedin fetch_organization_pages: %d — missing r_organization_admin scope; "
                "org pages will not be linked to this account",
                resp.status_code,
            )
            return ConnectorResult.ok([])

        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", "60"))
            return ConnectorResult.err("rate_limited", "rate limited", retry_after=retry_after)

        if resp.status_code != 200:
            return ConnectorResult.err(
                "platform_error", f"organizationalEntityAcls returned {resp.status_code}"
            )

        elements = resp.json().get("elements", [])
        org_urns: list[str] = [
            el.get("organizationalTarget", "")
            for el in elements
            if el.get("organizationalTarget", "").startswith(_ORG_URN_PREFIX)
        ]

        if not org_urns:
            return ConnectorResult.ok([])

        # Fetch org names for each URN — best effort; fall back to URN on error.
        pages: list[dict[str, str]] = []
        for org_urn in org_urns:
            org_id_str = org_urn.removeprefix(_ORG_URN_PREFIX)
            name = await self._fetch_org_name(access_token, org_id_str)
            pages.append({"urn": org_urn, "id": org_id_str, "name": name or org_urn})

        return ConnectorResult.ok(pages)

    async def fetch_recent_posts_for_author(
        self,
        author_urn: str,
        access_token: str,
        count: int = 20,
    ) -> ConnectorResult[list[str]]:
        """Return the URNs of recent UGC posts authored by a member or organization.

        Requires: r_organization_social scope for org authors; w_member_social
        for personal authors (LinkedIn grants post read access alongside write).

        Returns a list of post URN strings.
        """
        try:
            resp = await self._http.get(
                f"{_API_BASE}/ugcPosts",
                params={
                    "q": "authors",
                    "authors": f"List({author_urn})",
                    "count": str(count),
                },
                headers={**_RESTLI_HEADERS, "Authorization": f"Bearer {access_token}"},
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err(
                "network_error", f"fetch_recent_posts_for_author failed: {type(exc).__name__}"
            )

        if resp.status_code in (401, 403):
            logger.warning(
                "linkedin fetch_recent_posts_for_author: %d — missing r_organization_social scope "
                "or token expired; org comments will not be polled",
                resp.status_code,
            )
            return ConnectorResult.ok([])

        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", "60"))
            return ConnectorResult.err("rate_limited", "rate limited", retry_after=retry_after)

        if resp.status_code != 200:
            return ConnectorResult.err(
                "platform_error", f"ugcPosts returned {resp.status_code}"
            )

        urns: list[str] = [
            el.get("id", "")
            for el in resp.json().get("elements", [])
            if el.get("id")
        ]
        return ConnectorResult.ok(urns)

    # ── Inbox (DMs not available via public API) ──────────────────────────────

    async def fetch_messages(
        self,
        account_id: str,
        token_pair: TokenPair,
        since: datetime | None = None,
    ) -> ConnectorResult[list[InboxMessage]]:
        """LinkedIn DM API is restricted to approved partner applications."""
        return ConnectorResult.err(
            "not_supported",
            "LinkedIn does not expose a public messaging API",
        )

    # ── Comments ───────────────────────────────────────────────────────────────

    async def fetch_comments(
        self,
        account_id: str,
        token_pair: TokenPair,
        post_id: str,
        since: datetime | None = None,
    ) -> ConnectorResult[list[InboxMessage]]:
        """Fetch comments on a LinkedIn post via the Social Actions API.

        Args:
            post_id: Full post URN, e.g. urn:li:ugcPost:1234567890.

        Returns:
            ConnectorResult[list[InboxMessage]] ordered newest-first.
        """
        encoded_urn = post_id.replace(":", "%3A")
        try:
            resp = await self._http.get(
                f"{_API_BASE}/socialActions/{encoded_urn}/comments",
                params={"count": "50"},
                headers={
                    **_RESTLI_HEADERS,
                    "Authorization": f"Bearer {token_pair.access_token}",
                },
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err(
                "network_error", f"fetch_comments failed: {type(exc).__name__}"
            )

        if resp.status_code == 404:
            return ConnectorResult.err("not_found", f"post {post_id} not found on LinkedIn")

        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", "60"))
            return ConnectorResult.err("rate_limited", "rate limited", retry_after=retry_after)

        if resp.status_code != 200:
            return ConnectorResult.err(
                "platform_error", f"comments returned {resp.status_code}"
            )

        comments: list[InboxMessage] = []
        for item in resp.json().get("elements", []):
            msg_id = item.get("$URN", "") or str(item.get("id", ""))
            actor: str = item.get("actor", "")
            created_ms = item.get("created", {}).get("time", 0)
            received_at = (
                datetime.fromtimestamp(created_ms / 1000, tz=UTC)
                if created_ms
                else datetime.now(UTC)
            )
            if since and received_at <= since:
                continue
            content = item.get("message", {}).get("text", "")
            # actor is a person URN: urn:li:person:abc123 — extract the ID suffix.
            sender_id = actor.split(":")[-1] if actor else ""
            comments.append(InboxMessage(
                platform_message_id=msg_id,
                thread_id=post_id,
                sender_platform_id=sender_id,
                sender_name=None,
                content=content,
                message_type="comment",
                received_at=received_at,
            ))

        comments.sort(key=lambda m: m.received_at, reverse=True)
        return ConnectorResult.ok(comments)

    # ── Reply to comment ──────────────────────────────────────────────────────

    async def reply(
        self,
        account_id: str,
        token_pair: TokenPair,
        thread_id: str,
        content: str,
    ) -> ConnectorResult[str]:
        """Post a comment on a LinkedIn post.

        thread_id is the post URN (urn:li:ugcPost:...) stored on InboxMessage.thread_id.

        Returns:
            ConnectorResult[str] with the new comment URN on success.
        """
        encoded_urn = thread_id.replace(":", "%3A")
        if token_pair.platform_user_id.startswith(_ORG_URN_PREFIX):
            author_urn = token_pair.platform_user_id
        else:
            author_urn = f"urn:li:person:{token_pair.platform_user_id}"
        payload = {
            "actor": author_urn,
            "message": {"text": content},
        }
        try:
            resp = await self._http.post(
                f"{_API_BASE}/socialActions/{encoded_urn}/comments",
                json=payload,
                headers={
                    **_RESTLI_HEADERS,
                    "Authorization": f"Bearer {token_pair.access_token}",
                },
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err("network_error", f"reply failed: {type(exc).__name__}")

        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", "60"))
            return ConnectorResult.err("rate_limited", "rate limited", retry_after=retry_after)

        if resp.status_code in (401, 403):
            return ConnectorResult.err("unauthorized", f"reply returned {resp.status_code}")

        if resp.status_code not in (200, 201):
            return ConnectorResult.err(
                "platform_error", f"reply returned {resp.status_code}"
            )

        comment_id: str = (
            resp.headers.get("X-RestLi-Id", "")
            or str(self._safe_json(resp).get("id", ""))
        )
        return ConnectorResult.ok(comment_id)

    # ── Analytics ──────────────────────────────────────────────────────────────

    async def fetch_analytics(
        self,
        account_id: str,
        token_pair: TokenPair,
        post_id: str,
    ) -> ConnectorResult[AnalyticsSnapshot]:
        """Fetch engagement counts for a LinkedIn post via Social Actions API.

        Returns like count and comment count. Impression and reach data
        require the Marketing API (company pages only) and are not available
        for personal member posts.
        """
        encoded_urn = post_id.replace(":", "%3A")
        try:
            resp = await self._http.get(
                f"{_API_BASE}/socialActions/{encoded_urn}",
                headers={
                    **_RESTLI_HEADERS,
                    "Authorization": f"Bearer {token_pair.access_token}",
                },
            )
        except httpx.RequestError as exc:
            return ConnectorResult.err(
                "network_error", f"fetch_analytics failed: {type(exc).__name__}"
            )

        if resp.status_code == 404:
            return ConnectorResult.err("not_found", f"post {post_id} not found on LinkedIn")

        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", "60"))
            return ConnectorResult.err("rate_limited", "rate limited", retry_after=retry_after)

        if resp.status_code != 200:
            return ConnectorResult.err(
                "platform_error", f"socialActions returned {resp.status_code}"
            )

        body = resp.json()
        like_count = body.get("likeSummary", {}).get("totalLikes", 0)
        comment_count = body.get("commentSummary", {}).get("totalFirstLevelComments", 0)

        return ConnectorResult.ok(
            AnalyticsSnapshot(
                platform_post_id=post_id,
                reach=0,
                impressions=0,
                likes=like_count,
                comments=comment_count,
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
        """Validate a LinkedIn event subscription webhook payload.

        LinkedIn sends: X-LI-Signature: sha256={base64(HMAC-SHA256(secret, body))}
        Note: LinkedIn uses base64 encoding, not hex (unlike Meta platforms).

        Returns:
            success=True, data.valid=True  — valid signature
            success=True, data.valid=False — invalid signature
            success=False                  — could not load secret
        """
        try:
            client_secret = await self._secret_provider.get(_CLIENT_SECRET_KEY)
        except Exception as exc:
            logger.error("linkedin: webhook secret load failed: %s", type(exc).__name__)
            return ConnectorResult.err("platform_error", "could not load webhook secret")

        b64_sig = signature.removeprefix("sha256=")

        expected_digest = hmac.new(
            client_secret.encode("utf-8"),
            payload,
            hashlib.sha256,
        ).digest()
        expected_b64 = base64.b64encode(expected_digest).decode()

        valid = hmac.compare_digest(expected_b64, b64_sig)
        return ConnectorResult.ok(
            WebhookValidationResult(
                valid=valid,
                reason="" if valid else "HMAC-SHA256 mismatch",
            )
        )

    # ── Private helpers ────────────────────────────────────────────────────────

    async def _fetch_org_name(self, access_token: str, org_id: str) -> str | None:
        """Fetch the localized name of a LinkedIn organization. Best-effort."""
        try:
            resp = await self._http.get(
                f"{_API_BASE}/organizations/{org_id}",
                params={"fields": "id,localizedName,vanityName"},
                headers={**_RESTLI_HEADERS, "Authorization": f"Bearer {access_token}"},
            )
            if resp.status_code == 200:
                body = resp.json()
                return body.get("localizedName") or body.get("vanityName")
        except Exception:
            pass
        return None

    async def _fetch_userinfo(self, access_token: str) -> tuple[str, str | None]:
        """Fetch sub and name from the OpenID Connect userinfo endpoint."""
        try:
            resp = await self._http.get(
                _USERINFO_URL,
                headers={"Authorization": f"Bearer {access_token}"},
            )
            if resp.status_code == 200:
                body = resp.json()
                sub = str(body.get("sub", ""))
                name = body.get("name") or body.get("given_name")
                return sub, name
        except Exception:
            pass
        return "", None

    @staticmethod
    def _safe_json(resp: httpx.Response) -> dict[str, Any]:
        try:
            return resp.json()
        except Exception:
            return {}
