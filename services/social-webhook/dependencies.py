"""FastAPI dependency providers for social-webhook. Phase 2."""

from fastapi import Request
from services.social_webhook.config import Settings

settings = Settings()


async def get_raw_body(request: Request) -> bytes:
    """Return raw request body for HMAC validation."""
    return await request.body()
