"""YouTube platform connector — Google OAuth 2.0 PKCE."""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import urlencode

import httpx

from shared.config.secrets import SecretProvider
from shared.connectors.base import ConnectorResult, TokenPair

logger = logging.getLogger(__name__)

_AUTH_URL = "https://accounts.google.com/o/oauth2/v2/auth"
_TOKEN_URL = "https://oauth2.googleapis.com/token"
_USERINFO_URL = "https://www.googleapis.com/oauth2/v3/userinfo"

_CLIENT_SECRET_KEY = "YOUTUBE_CLIENT_SECRET"
_DEFAULT_SCOPES = [
    "openid",
    "email",
    "profile",
    "https://www.googleapis.com/auth/youtube.force-ssl",
    "https://www.googleapis.com/auth/youtube.upload",
]
_CHANNELS_URL = "https://www.googleapis.com/youtube/v3/channels"
_COMMENT_THREADS_URL = "https://www.googleapis.com/youtube/v3/commentThreads"
_COMMENTS_URL = "https://www.googleapis.com/youtube/v3/comments"


class YoutubeConnector:
    platform = "youtube"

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
            "access_type": "offline",
            "prompt": "consent",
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
            return ConnectorResult.err("config_error", f"Missing YouTube client secret: {exc}")

        try:
            resp = await self._http.post(
                _TOKEN_URL,
                data={
                    "grant_type": "authorization_code",
                    "code": code,
                    "redirect_uri": redirect_uri,
                    "client_id": self._client_id,
                    "client_secret": client_secret,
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
        expires_in = token_data.get("expires_in", 3600)
        scopes = token_data.get("scope", "").split()

        # Use YouTube channel ID as platform_user_id (needed for comment polling)
        platform_user_id = ""
        platform_username = None
        try:
            ch_resp = await self._http.get(
                _CHANNELS_URL,
                params={"part": "id,snippet", "mine": "true"},
                headers={"Authorization": f"Bearer {access_token}"},
            )
            items = ch_resp.json().get("items", [])
            if items:
                platform_user_id = items[0].get("id", "")
                platform_username = items[0].get("snippet", {}).get("title")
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

    async def fetch_comment_threads(
        self,
        channel_id: str,
        access_token: str,
        since: datetime | None = None,
        max_results: int = 100,
    ) -> ConnectorResult[list]:
        """Fetch recent public comment threads for a YouTube channel."""
        params: dict = {
            "part": "snippet",
            "allThreadsRelatedToChannelId": channel_id,
            "maxResults": max_results,
            "order": "time",
            "textFormat": "plainText",
        }
        try:
            resp = await self._http.get(
                _COMMENT_THREADS_URL,
                params=params,
                headers={"Authorization": f"Bearer {access_token}"},
            )
        except httpx.HTTPError as exc:
            return ConnectorResult.err("network_error", str(exc))

        if resp.status_code == 403:
            body = resp.json()
            reason = body.get("error", {}).get("errors", [{}])[0].get("reason", "")
            if reason == "commentsDisabled":
                return ConnectorResult.ok([])
            return ConnectorResult.err("unauthorized", f"YouTube 403: {reason}")
        if resp.status_code == 429:
            retry_after = int(resp.headers.get("retry-after", 60))
            return ConnectorResult.err("rate_limited", "Quota exceeded", retry_after=retry_after)
        if resp.status_code != 200:
            return ConnectorResult.err("platform_error", f"YouTube API error: {resp.text}")

        items = resp.json().get("items", [])
        comments = []
        for item in items:
            top = item.get("snippet", {}).get("topLevelComment", {})
            snip = top.get("snippet", {})
            published_at_str = snip.get("publishedAt", "")
            try:
                published_at = datetime.fromisoformat(published_at_str.replace("Z", "+00:00"))
            except Exception:
                published_at = datetime.now(UTC)

            if since and published_at < since:
                continue

            comments.append({
                "id": top.get("id", ""),
                "thread_id": item.get("id", ""),
                "video_id": item.get("snippet", {}).get("videoId", ""),
                "text": snip.get("textDisplay", ""),
                "author_name": snip.get("authorDisplayName", ""),
                "author_channel_id": snip.get("authorChannelId", {}).get("value", ""),
                "published_at": published_at,
            })

        return ConnectorResult.ok(comments)

    async def reply(
        self,
        account_id: str,
        token_pair: Any,
        thread_id: str,
        content: str,
    ) -> ConnectorResult[str]:
        """Connector interface — called by the publishing pipeline for comment replies."""
        return await self.reply_to_comment(
            parent_id=thread_id,
            text=content,
            access_token=token_pair.access_token,
        )

    async def reply_to_comment(
        self,
        parent_id: str,
        text: str,
        access_token: str,
    ) -> ConnectorResult[str]:
        """Post a reply to a YouTube comment thread."""
        try:
            resp = await self._http.post(
                f"{_COMMENTS_URL}?part=snippet",
                json={"snippet": {"parentId": parent_id, "textOriginal": text}},
                headers={
                    "Authorization": f"Bearer {access_token}",
                    "Content-Type": "application/json",
                },
            )
        except httpx.HTTPError as exc:
            return ConnectorResult.err("network_error", str(exc))

        if resp.status_code == 429:
            retry_after = int(resp.headers.get("retry-after", 60))
            return ConnectorResult.err("rate_limited", "Quota exceeded", retry_after=retry_after)
        if resp.status_code not in (200, 201):
            return ConnectorResult.err("platform_error", f"Reply failed: {resp.text}")

        comment_id = resp.json().get("id", "")
        return ConnectorResult.ok(comment_id)

    async def refresh_token(self, refresh_token: str) -> ConnectorResult[TokenPair]:
        try:
            client_secret = await self._secret_provider.get(_CLIENT_SECRET_KEY)
        except Exception as exc:
            return ConnectorResult.err("config_error", f"Missing YouTube client secret: {exc}")

        try:
            resp = await self._http.post(
                _TOKEN_URL,
                data={
                    "grant_type": "refresh_token",
                    "refresh_token": refresh_token,
                    "client_id": self._client_id,
                    "client_secret": client_secret,
                },
            )
        except httpx.HTTPError as exc:
            return ConnectorResult.err("network_error", str(exc))

        if resp.status_code == 401:
            return ConnectorResult.err("unauthorized", "Refresh token revoked")
        if resp.status_code != 200:
            return ConnectorResult.err("platform_error", f"Token refresh failed: {resp.text}")

        token_data = resp.json()
        expires_in = token_data.get("expires_in", 3600)
        return ConnectorResult.ok(TokenPair(
            access_token=token_data["access_token"],
            refresh_token=refresh_token,
            platform_user_id="",
            platform_username=None,
            expires_at=datetime.now(UTC) + timedelta(seconds=expires_in),
            scopes=token_data.get("scope", "").split(),
        ))
