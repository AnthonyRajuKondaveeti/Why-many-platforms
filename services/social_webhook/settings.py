"""Settings for the social-webhook service.

All values can be overridden via environment variables or a .env file.
Secrets (app secrets, tokens) are loaded from SecretProvider at startup —
never stored in plain settings.
"""

from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    redis_url: str = "redis://localhost:6379/0"
    database_url: str = "postgresql+asyncpg://pycore:pycore@localhost:5432/pycore"
    event_bus_url: str = "redis://localhost:6379/1"
    instagram_app_secret: str  # required — no default; service refuses to start when unset, preventing fail-open HMAC validation
    facebook_app_secret: str = ""  # Facebook App secret for HMAC validation; falls back to instagram_app_secret if unset
    meta_webhook_verify_token: str  # required — no default prevents deploying with a known public value
    # Telegram: shared secret set on all bots via setWebhook's secret_token param.
    # Must match TELEGRAM_WEBHOOK_SECRET in the social-api service.
    telegram_webhook_secret: str = ""
    # LinkedIn event subscription HMAC secret (Marketing API partners only).
    linkedin_webhook_secret: str = ""
    # Base URL of this webhook service — used by social-api when registering
    # Telegram webhooks. E.g. https://abc.ngrok.io for local dev.
    webhook_base_url: str = "http://localhost:8001"
    log_level: str = "INFO"
    environment: str = "development"

    model_config = {"env_file": ".env", "extra": "ignore"}
