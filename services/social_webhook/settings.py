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
    instagram_app_secret: str = ""  # loaded from SecretProvider at startup
    log_level: str = "INFO"
    environment: str = "development"

    model_config = {"env_file": ".env", "extra": "ignore"}
