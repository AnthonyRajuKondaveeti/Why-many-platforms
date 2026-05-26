"""BaseSocialConnector Protocol — canonical interface for all platform connectors.

Design rules
────────────
• All connector methods return ConnectorResult[T] — never raise on API errors.
  Raise only for programming errors (missing required args, None where forbidden).
• TokenPair carries credentials in plaintext in memory ONLY. Never log, serialize,
  or transmit a TokenPair. Encrypt before persistence (shared.security.token_encryption).
• ConnectorResult is Generic[T]; import and use typed aliases in callers:
    result: ConnectorResult[TokenPair] = await connector.exchange_code(...)
• @runtime_checkable lets tests use isinstance(connector, BaseSocialConnector).

Standard error codes
────────────────────
  "invalid_code"    OAuth code was already used or is expired
  "rate_limited"    Platform returned 429; retry_after is set in ConnectorResult
  "network_error"   TCP/TLS failure or DNS timeout
  "platform_error"  HTTP 5xx from the platform
  "unauthorized"    Token revoked or account disconnected
  "not_found"       Resource no longer exists on the platform
  "not_supported"   Operation not available for this connector/plan
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol, TypeVar, runtime_checkable

from typing import TypedDict

T = TypeVar("T")


# ── ConnectorResult[T] ─────────────────────────────────────────────────────────

@dataclass
class ConnectorResult[T]:
    """Typed result envelope returned by every connector method.

    Callers MUST check ``result.success`` before accessing ``result.data``.
    ``data`` is None when ``success`` is False.

    Attributes:
        success:              True if the API call completed without error.
        data:                 The response payload; None on failure.
        error_code:           Machine-readable error category; None on success.
        error_message:        Human-readable description for logging (no PII);
                              None on success.
        rate_limit_remaining: Requests left in the current window; None if not
                              provided by the platform.
        retry_after:          Seconds to wait before retrying a rate-limited
                              request; None if not rate-limited.
    """

    success: bool
    data: T | None = None
    error_code: str | None = None
    error_message: str | None = None
    rate_limit_remaining: int | None = None
    retry_after: int | None = None

    @classmethod
    def ok(
        cls,
        data: T,
        *,
        rate_limit_remaining: int | None = None,
    ) -> ConnectorResult[T]:
        """Construct a successful result with the given payload."""
        return cls(success=True, data=data, rate_limit_remaining=rate_limit_remaining)

    @classmethod
    def err(
        cls,
        code: str,
        message: str,
        *,
        retry_after: int | None = None,
        rate_limit_remaining: int | None = None,
    ) -> ConnectorResult[T]:
        """Construct a failure result.

        Args:
            code:    One of the standard error codes listed in the module docstring.
            message: Safe-to-log description (no tokens, no PII).
        """
        return cls(
            success=False,
            error_code=code,
            error_message=message,
            retry_after=retry_after,
            rate_limit_remaining=rate_limit_remaining,
        )


# ── TokenPair ──────────────────────────────────────────────────────────────────

@dataclass
class TokenPair:
    """OAuth token pair returned by exchange_code() and refresh_token().

    !! SECURITY — PLAINTEXT IN MEMORY ONLY !!
    This dataclass holds raw credential strings. It MUST NOT be:
      • logged (repr is overridden to redact tokens)
      • serialized to JSON / MessagePack for storage or transmission
      • passed across a process boundary
    Encrypt with shared.security.token_encryption.encrypt_token() before writing
    to the database.

    Attributes:
        access_token:      Short-lived OAuth access token.
        platform_user_id:  The social platform's user identifier.
        refresh_token:     Long-lived refresh token (None if not issued).
        expires_at:        UTC expiry of the access token (None = unknown).
        scopes:            Permission scopes granted by the user.
        platform_username: Display handle / username (None if unavailable).
    """

    access_token: str
    platform_user_id: str
    refresh_token: str | None = None
    expires_at: datetime | None = None
    scopes: list[str] = field(default_factory=list)
    platform_username: str | None = None

    def __repr__(self) -> str:
        """Redact token values in repr so they never appear in tracebacks or logs."""
        return (
            f"TokenPair("
            f"platform_user_id={self.platform_user_id!r}, "
            f"platform_username={self.platform_username!r}, "
            f"scopes={self.scopes!r}, "
            f"expires_at={self.expires_at!r}, "
            f"access_token=<redacted>, "
            f"refresh_token=<redacted>)"
        )

    def __str__(self) -> str:
        return self.__repr__()


# ── Publishing types ───────────────────────────────────────────────────────────

@dataclass
class PublishRequest:
    """Input parameters for publish_post()."""

    content: str
    media_urls: list[str] = field(default_factory=list)
    scheduled_at: datetime | None = None


@dataclass
class PublishResult:
    """Success payload for publish_post()."""

    platform_post_id: str
    url: str | None = None
    published_at: datetime | None = None


# ── Inbox / messaging types ────────────────────────────────────────────────────

@dataclass
class InboxMessage:
    """A single inbound message, comment, or mention from the platform.

    PII warning: ``sender_name`` and ``sender_platform_id`` are personally
    identifiable. The PII scrubber log processor strips these fields from
    structured log records at INFO level and above.
    """

    platform_message_id: str
    thread_id: str
    sender_platform_id: str
    sender_name: str | None
    content: str
    message_type: str       # "dm" | "comment" | "mention" | "reaction"
    received_at: datetime


# ── Analytics types ────────────────────────────────────────────────────────────


class AnalyticsData(TypedDict, total=False):
    """Generic analytics dict returned by stub connectors."""

    followers: int
    impressions: int
    reach: int
    engagement_rate: float


@dataclass
class AnalyticsSnapshot:
    """Engagement metrics for a single published post."""

    platform_post_id: str
    reach: int = 0
    impressions: int = 0
    likes: int = 0
    comments: int = 0
    shares: int = 0
    saves: int = 0
    synced_at: datetime | None = None


# ── Webhook types ──────────────────────────────────────────────────────────────

@dataclass
class WebhookValidationResult:
    """Result of validating an inbound webhook's HMAC signature."""

    valid: bool
    reason: str = ""   # safe to log — no secret material


# ── Protocol ───────────────────────────────────────────────────────────────────

@runtime_checkable
class BaseSocialConnector(Protocol):
    """Interface all social platform connectors must implement.

    Connector instances are stateless — they receive token credentials as method
    arguments and do not store them internally. This makes them safe to reuse
    across multiple accounts on the same platform.

    ``platform`` is a class-level string attribute identifying the network
    (e.g. ``"instagram"``, ``"facebook"``, ``"linkedin"``).
    """

    platform: str

    async def exchange_code(
        self,
        code: str,
        redirect_uri: str,
        code_verifier: str,
    ) -> ConnectorResult[TokenPair]:
        """Exchange an OAuth authorization code for a TokenPair (PKCE flow).

        Args:
            code:          The authorization_code query parameter from the callback.
            redirect_uri:  Must exactly match the URI registered with the platform.
            code_verifier: The PKCE code_verifier that produced the code_challenge.

        Returns:
            ConnectorResult[TokenPair] — success=True with a fresh TokenPair.
            Failure error_codes: "invalid_code", "network_error", "platform_error".
        """
        ...

    async def refresh_token(
        self,
        current_token_pair: TokenPair,
    ) -> ConnectorResult[TokenPair]:
        """Refresh an expiring or expired access token.

        Args:
            current_token_pair: The account's current token pair (access + refresh).

        Returns:
            ConnectorResult[TokenPair] — fresh TokenPair on success.
            error_code "not_supported" if the platform does not support refresh.
            error_code "unauthorized" if the refresh token has been revoked.
        """
        ...

    async def publish_post(
        self,
        account_id: str,
        token_pair: TokenPair,
        request: PublishRequest,
    ) -> ConnectorResult[PublishResult]:
        """Publish content to the social platform.

        Args:
            account_id: ConnectedAccount UUID string (for idempotency tracking).
            token_pair: Valid credentials for the target account.
            request:    Content and optional scheduling parameters.

        Returns:
            ConnectorResult[PublishResult] — platform_post_id on success.
            error_code "rate_limited" includes retry_after in seconds.
        """
        ...

    async def fetch_messages(
        self,
        account_id: str,
        token_pair: TokenPair,
        since: datetime | None = None,
    ) -> ConnectorResult[list[InboxMessage]]:
        """Fetch direct messages / inbox items since a timestamp cursor.

        Args:
            account_id: ConnectedAccount UUID.
            token_pair: Valid credentials.
            since:      Fetch only messages received after this UTC datetime.
                        None returns the most recent page.

        Returns:
            ConnectorResult[list[InboxMessage]] — ordered newest-first.
        """
        ...

    async def fetch_comments(
        self,
        account_id: str,
        token_pair: TokenPair,
        post_id: str,
        since: datetime | None = None,
    ) -> ConnectorResult[list[InboxMessage]]:
        """Fetch comments on a specific post.

        Args:
            account_id: ConnectedAccount UUID.
            token_pair: Valid credentials.
            post_id:    Platform-specific post identifier.
            since:      Fetch only comments received after this UTC datetime.

        Returns:
            ConnectorResult[list[InboxMessage]] — ordered newest-first.
        """
        ...

    async def reply(
        self,
        account_id: str,
        token_pair: TokenPair,
        thread_id: str,
        content: str,
    ) -> ConnectorResult[str]:
        """Post a reply to a message thread or comment.

        Args:
            account_id: ConnectedAccount UUID (used for audit log).
            token_pair: Valid credentials.
            thread_id:  Platform message or comment thread ID.
            content:    Reply text.

        Returns:
            ConnectorResult[str] — platform reply ID on success.
        """
        ...

    async def fetch_analytics(
        self,
        account_id: str,
        token_pair: TokenPair,
        post_id: str,
    ) -> ConnectorResult[AnalyticsSnapshot]:
        """Fetch engagement metrics for a published post.

        Args:
            account_id: ConnectedAccount UUID.
            token_pair: Valid credentials.
            post_id:    Platform post ID (from PublishResult.platform_post_id).

        Returns:
            ConnectorResult[AnalyticsSnapshot].
            error_code "not_found" if the post was deleted on the platform.
        """
        ...

    async def validate_webhook(
        self,
        payload: bytes,
        signature: str,
    ) -> ConnectorResult[WebhookValidationResult]:
        """Validate an inbound webhook request's HMAC-SHA256 signature.

        Args:
            payload:   Raw HTTP request body bytes (before any parsing).
            signature: The platform's signature header value
                       (e.g. X-Hub-Signature-256: sha256=<hex>).

        Returns:
            ConnectorResult[WebhookValidationResult]:
              success=True, data.valid=True  — signature matches
              success=True, data.valid=False — signature does not match
              success=False                  — internal error only (never on bad sig)
        """
        ...
