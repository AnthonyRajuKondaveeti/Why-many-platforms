"""X (Twitter) platform connector — OAuth 2.0 PKCE."""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from urllib.parse import urlencode

import httpx

from shared.config.secrets import SecretProvider
from shared.connectors.base import (
    AnalyticsData,
    ConnectorResult,
    InboxMessage,
    PublishRequest,
    PublishResult,
    TokenPair,
)

logger = logging.getLogger(__name__)

_AUTH_URL = "https://twitter.com/i/oauth2/authorize"
_TOKEN_URL = "https://api.twitter.com/2/oauth2/token"
_USERS_ME_URL = "https://api.twitter.com/2/users/me"
_TWEETS_URL = "https://api.twitter.com/2/tweets"

_CLIENT_SECRET_KEY = "X_CLIENT_SECRET"
_DEFAULT_SCOPES = ["tweet.read", "tweet.write", "users.read", "offline.access"]


class XConnector:
    platform = "x"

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

    def build_auth_url(
        self,
        redirect_uri: str,
        state: str,
        code_challenge: str,
        scopes: list[str] | None = None,
    ) -> str:
        params = {
            "response_type": "code",
            "client_id": self._client_id,
            "redirect_uri": redirect_uri,
            "scope": " ".join(scopes or _DEFAULT_SCOPES),
            "state": state,
            "code_challenge": code_challenge,
            "code_challenge_method": "S256",
        }
        return f"{_AUTH_URL}?{urlencode(params)}"

    async def exchange_code(
        self, code: str, redirect_uri: str, code_verifier: str
    ) -> ConnectorResult[TokenPair]:
        try:
            client_secret = await self._secret_provider.get(_CLIENT_SECRET_KEY)
        except Exception as exc:
            return ConnectorResult.err("config_error", f"Missing X client secret: {exc}")

        try:
            resp = await self._http.post(
                _TOKEN_URL,
                auth=(self._client_id, client_secret),
                data={
                    "grant_type": "authorization_code",
                    "code": code,
                    "redirect_uri": redirect_uri,
                    "code_verifier": code_verifier,
                },
            )
        except httpx.HTTPError as exc:
            return ConnectorResult.err("network_error", str(exc))

        if resp.status_code != 200:
            return ConnectorResult.err("platform_error", f"Token exchange failed: {resp.text}")

        token_data = resp.json()
        access_token = token_data.get("access_token", "")
        refresh_token = token_data.get("refresh_token")
        expires_in = token_data.get("expires_in", 7200)
        scopes = token_data.get("scope", "").split()

        platform_user_id = ""
        platform_username = None
        try:
            user_resp = await self._http.get(
                _USERS_ME_URL,
                params={"user.fields": "username,name"},
                headers={"Authorization": f"Bearer {access_token}"},
            )
            user_data = user_resp.json().get("data", {})
            platform_user_id = user_data.get("id", "")
            platform_username = user_data.get("username") or user_data.get("name")
        except Exception:
            pass

        return ConnectorResult.ok(TokenPair(
            access_token=access_token,
            refresh_token=refresh_token,
            platform_user_id=platform_user_id,
            platform_username=platform_username,
            expires_at=datetime.now(UTC) + timedelta(seconds=expires_in),
            scopes=scopes,
        ))

    async def refresh_token(self, refresh_token: str) -> ConnectorResult[TokenPair]:
        try:
            client_secret = await self._secret_provider.get(_CLIENT_SECRET_KEY)
        except Exception as exc:
            return ConnectorResult.err("config_error", f"Missing X client secret: {exc}")

        try:
            resp = await self._http.post(
                _TOKEN_URL,
                auth=(self._client_id, client_secret),
                data={"grant_type": "refresh_token", "refresh_token": refresh_token},
            )
        except httpx.HTTPError as exc:
            return ConnectorResult.err("network_error", str(exc))

        if resp.status_code == 401:
            return ConnectorResult.err("unauthorized", "Refresh token revoked")
        if resp.status_code != 200:
            return ConnectorResult.err("platform_error", f"Token refresh failed: {resp.text}")

        token_data = resp.json()
        expires_in = token_data.get("expires_in", 7200)
        return ConnectorResult.ok(TokenPair(
            access_token=token_data["access_token"],
            refresh_token=token_data.get("refresh_token", refresh_token),
            platform_user_id="",
            platform_username=None,
            expires_at=datetime.now(UTC) + timedelta(seconds=expires_in),
            scopes=token_data.get("scope", "").split(),
        ))

    async def publish_post(
        self,
        account_id: str,
        token_pair: TokenPair,
        request: PublishRequest,
    ) -> ConnectorResult[PublishResult]:
        """Publish a tweet.

        Matches the BaseSocialConnector Protocol's publish_post signature
        (shared/connectors/base.py:268-285) and the call convention every
        other connector implements and workers/tasks/publishing.py:581-589
        actually uses. Previously this method took (access_token: str,
        content: str) directly — incompatible with the real worker call,
        which raised TypeError after the post's point-of-no-return
        status='publishing' write (see docs/audit/2026-Q3-audit.md, Flow 2,
        issue #3).
        """
        try:
            resp = await self._http.post(
                _TWEETS_URL,
                json={"text": request.content},
                headers={"Authorization": f"Bearer {token_pair.access_token}"},
            )
        except httpx.HTTPError as exc:
            return ConnectorResult.err("network_error", str(exc))

        if resp.status_code == 429:
            retry_after = int(resp.headers.get("retry-after", 60))
            return ConnectorResult.err("rate_limited", "Rate limited", retry_after=retry_after)
        if resp.status_code in (401, 403):
            return ConnectorResult.err("unauthorized", f"Tweet failed: {resp.text}")
        if resp.status_code not in (200, 201):
            return ConnectorResult.err("platform_error", f"Tweet failed: {resp.text}")

        tweet_id = resp.json().get("data", {}).get("id", "")
        return ConnectorResult.ok(PublishResult(platform_post_id=tweet_id))
