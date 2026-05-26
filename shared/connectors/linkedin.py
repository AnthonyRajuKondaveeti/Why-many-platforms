"""Linkedin platform connector. Phase TODO."""

from shared.connectors.base import BaseSocialConnector, PublishResult, InboxMessage, AnalyticsData
from shared.core.logging import get_logger

logger = get_logger(__name__)


class LinkedinConnector:
    platform = "linkedin"

    async def exchange_code(self, code: str, redirect_uri: str) -> dict:
        raise NotImplementedError

    async def refresh_token(self, refresh_token: str) -> dict:
        raise NotImplementedError

    async def publish_post(self, account_id: str, content: str, media_urls: list[str]) -> PublishResult:
        raise NotImplementedError

    async def fetch_messages(self, account_id: str, since: str | None = None) -> list[InboxMessage]:
        raise NotImplementedError

    async def reply(self, account_id: str, thread_id: str, content: str) -> str:
        raise NotImplementedError

    async def fetch_analytics(self, account_id: str, post_id: str) -> AnalyticsData:
        raise NotImplementedError

    async def handle_rate_limit(self, retry_after: int) -> None:
        raise NotImplementedError

    async def validate_webhook(self, payload: bytes, signature: str) -> bool:
        raise NotImplementedError
