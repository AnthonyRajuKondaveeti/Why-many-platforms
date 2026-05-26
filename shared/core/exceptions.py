"""Typed exception hierarchy for PyCore Social Hub. Phase 0."""


class PycoreBaseError(Exception):
    """Root exception for all PyCore errors."""


class TenantNotFoundError(PycoreBaseError):
    """Raised when org_id does not match any tenant."""


class ConnectorError(PycoreBaseError):
    """Raised by platform connectors on API failures."""

    def __init__(self, platform: str, message: str, status_code: int | None = None):
        self.platform = platform
        self.status_code = status_code
        super().__init__(f"[{platform}] {message}")


class TokenExpiredError(ConnectorError):
    """Raised when OAuth token cannot be refreshed."""


class RateLimitError(ConnectorError):
    """Raised when a platform rate limit is hit."""

    def __init__(self, platform: str, retry_after: int):
        self.retry_after = retry_after
        super().__init__(platform, f"Rate limited. Retry after {retry_after}s.", status_code=429)


class EventBusError(PycoreBaseError):
    """Raised on event bus publish/consume failures."""


class WebhookValidationError(PycoreBaseError):
    """Raised when HMAC signature verification fails."""


class TokenBudgetExceededError(PycoreBaseError):
    """Raised when a tenant's monthly LLM token budget is exhausted."""
