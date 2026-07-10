"""social-api configuration — all settings via Pydantic BaseSettings."""

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # Database
    database_url: str
    database_pool_size: int = 5   # keep small — PgBouncer multiplexes onto 20 real connections

    # Redis
    redis_url: str

    # JWT
    jwt_algorithm: str = "RS256"
    jwt_access_token_expire_hours: int = 8
    jwt_refresh_token_expire_days: int = 30

    # Encryption (OAuth tokens at rest)
    token_encryption_key_id: str  # AWS KMS key ID — never the key itself

    # Event bus
    event_bus_url: str

    # Instagram OAuth (Phase 1)
    instagram_client_id: str = ""
    instagram_client_secret: str = ""
    instagram_webhook_verify_token: str = ""

    # Facebook OAuth (Graph API v20.0)
    facebook_client_id: str = ""
    facebook_client_secret: str = ""
    facebook_webhook_verify_token: str = ""
    # Business Login Configuration ID — from Meta portal → Facebook Login for Business
    # → Configuration → create/select a config → copy the ID.
    # When set, the OAuth dialog uses the Business Login flow (config_id replaces scope).
    facebook_login_config_id: str = ""

    # LinkedIn OAuth (personal — Sign In + Share on LinkedIn products)
    linkedin_client_id: str = ""
    linkedin_webhook_verify_token: str = ""

    # LinkedIn Org Page OAuth (Community Management API — must be a separate LinkedIn app
    # because LinkedIn requires this product to be the only one on the application)
    # Create a second app at linkedin.com/developers with ONLY Community Management API.
    linkedin_org_client_id: str = ""
    # Fallback org URN if auto-discovery fails (e.g. "urn:li:organization:12345678").
    # Find your org ID at linkedin.com/company/<name>/admin → URL contains the numeric ID.
    linkedin_org_urn: str = ""

    # X (Twitter) OAuth 2.0 PKCE
    x_client_id: str = ""

    # YouTube / Google OAuth 2.0 PKCE
    youtube_client_id: str = ""

    # Telegram Bot API
    # Shared secret passed as secret_token when registering webhooks.
    # Must match TELEGRAM_WEBHOOK_SECRET in the social-webhook service.
    telegram_webhook_secret: str = ""
    # Base URL of the social-webhook service — used to build the webhook
    # registration URL: {webhook_base_url}/webhooks/telegram/{org_id}.
    # For local dev with ngrok: https://abc.ngrok.io
    webhook_base_url: str = "http://localhost:8001"

    # Service URLs (Phase 1 — OAuth callback construction and frontend redirect)
    base_url: str = "http://localhost:8000"
    frontend_url: str = "http://localhost:3000"

    # CORS — always include the local frontend so dev works without a .env override
    cors_origins: list[str] = ["http://localhost:3000", "http://localhost:5173"]

    # Observability
    otel_endpoint: str = ""
    log_level: str = "INFO"
