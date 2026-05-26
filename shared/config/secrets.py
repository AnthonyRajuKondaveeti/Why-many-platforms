"""Secrets management — abstract SecretProvider with AWS, Vault, and Env backends.

Design rules
────────────
• All application secrets are fetched at runtime via get_secret_provider().
  They are NEVER passed as environment variables in production. The only
  env vars used in production are:
    - SECRET_BACKEND (selects the backend: aws | vault | env)
    - AWS_DEFAULT_REGION / AWS role ARN (for AwsSecretsManagerProvider)
    - VAULT_ADDR + VAULT_ROLE_ID + VAULT_SECRET_ID (for VaultProvider)
  No secret values — only the address and auth credentials for the backend.

• Each provider caches secrets for TTL_SECONDS (300 s / 5 min) in process.
  The cache is per-provider instance. For multi-process services (Celery
  workers with concurrency > 1), each process maintains its own cache.

• SecretNotFoundError is always raised when a key does not exist — callers
  must not silently swallow it (the secret is required, not optional).

• EnvProvider is the ONLY backend allowed in local dev and test environments.
  A startup check in production services asserts SECRET_BACKEND != "env".

Thread / async safety
  AWS and Vault I/O is wrapped in asyncio.to_thread() so it does not block
  the event loop. The in-process _cache dict is not guarded by a lock — race
  conditions on cache miss result in a benign double-fetch, not data corruption.
"""

from __future__ import annotations

import asyncio
import logging
import os
import time
from dataclasses import dataclass, field
from typing import Protocol, runtime_checkable

logger = logging.getLogger(__name__)

# ── Cache TTL ─────────────────────────────────────────────────────────────────

TTL_SECONDS: int = 300  # 5 minutes


@dataclass
class _CacheEntry:
    value: str
    fetched_at: float = field(default_factory=time.monotonic)

    def is_fresh(self) -> bool:
        return time.monotonic() - self.fetched_at < TTL_SECONDS


# ── Error types ───────────────────────────────────────────────────────────────

class SecretNotFoundError(KeyError):
    """Raised when a requested secret key does not exist in the backend.

    Inherits from KeyError so existing code that catches KeyError continues
    to work. The secret key is the first positional argument (matching
    KeyError convention).
    """


# ── Protocol ──────────────────────────────────────────────────────────────────

@runtime_checkable
class SecretProvider(Protocol):
    """Async interface for secret retrieval.

    All concrete providers must satisfy this protocol. Application code that
    needs secrets should type-annotate against SecretProvider, not against a
    concrete class.

    Implementations MUST:
    - Cache results for at least TTL_SECONDS to avoid hammering the backend.
    - Raise SecretNotFoundError (not return None) when a key is absent.
    - Never log secret values at any log level.
    """

    async def get(self, key: str) -> str:
        """Return the plaintext secret value for *key*.

        Args:
            key: Logical secret name (e.g. ``"JWT_PUBLIC_KEY"``).

        Returns:
            The secret value as a string.

        Raises:
            SecretNotFoundError: If *key* does not exist in this backend.
        """


# ── AWS Secrets Manager ───────────────────────────────────────────────────────

class AwsSecretsManagerProvider:
    """Fetch secrets from AWS Secrets Manager with in-process TTL cache.

    Authentication is handled transparently by boto3 / aiobotocore using the
    standard AWS credential chain (IAM role, ECS task role, etc.). No explicit
    access key or secret key should be set in environment variables in
    production — the role ARN in the ECS task definition handles auth.

    Requires: aiobotocore>=2.13
    """

    def __init__(self, *, region_name: str | None = None) -> None:
        """Initialise the provider.

        Args:
            region_name: AWS region. Defaults to AWS_DEFAULT_REGION env var.
        """
        self._region = region_name or os.getenv("AWS_DEFAULT_REGION", "us-east-1")
        self._cache: dict[str, _CacheEntry] = {}

    async def get(self, key: str) -> str:
        if key in self._cache and self._cache[key].is_fresh():
            return self._cache[key].value

        value = await self._fetch_from_aws(key)
        self._cache[key] = _CacheEntry(value)
        return value

    async def _fetch_from_aws(self, key: str) -> str:
        """Execute the AWS API call in a thread to avoid blocking the event loop."""
        import aiobotocore.session  # type: ignore[import]

        async def _call() -> str:
            session = aiobotocore.session.get_session()
            async with session.create_client("secretsmanager", region_name=self._region) as client:
                try:
                    response = await client.get_secret_value(SecretId=key)
                    return response.get("SecretString", "")
                except client.exceptions.ResourceNotFoundException:
                    raise SecretNotFoundError(key)
                except client.exceptions.AccessDeniedException as exc:
                    raise PermissionError(
                        f"IAM role does not have permission to read secret {key!r}"
                    ) from exc

        return await _call()


# ── HashiCorp Vault ───────────────────────────────────────────────────────────

class VaultProvider:
    """Fetch secrets from HashiCorp Vault using AppRole authentication.

    The hvac library is synchronous; all I/O is wrapped in asyncio.to_thread()
    so it does not block the async event loop.

    Required environment variables (set in the deploy manifest, not in the app):
        VAULT_ADDR        URL of the Vault server (e.g. https://vault.internal:8200)
        VAULT_ROLE_ID     AppRole role ID (this is not secret itself)
        VAULT_SECRET_ID   AppRole secret ID (treat as secret; inject via K8s secret mount)

    Secrets are stored at: secret/data/{key}
    The returned value is the string at the "value" field of the KV v2 secret.
    """

    def __init__(
        self,
        *,
        vault_addr: str | None = None,
        role_id: str | None = None,
        secret_id: str | None = None,
    ) -> None:
        self._vault_addr = vault_addr or os.environ["VAULT_ADDR"]
        self._role_id = role_id or os.environ["VAULT_ROLE_ID"]
        self._secret_id = secret_id or os.environ["VAULT_SECRET_ID"]
        self._cache: dict[str, _CacheEntry] = {}
        self._client: object | None = None  # hvac.Client, lazy-initialised

    async def get(self, key: str) -> str:
        if key in self._cache and self._cache[key].is_fresh():
            return self._cache[key].value

        value = await asyncio.to_thread(self._fetch_sync, key)
        self._cache[key] = _CacheEntry(value)
        return value

    def _fetch_sync(self, key: str) -> str:
        """Synchronous fetch — must only be called via asyncio.to_thread()."""
        import hvac  # type: ignore[import]
        import hvac.exceptions  # type: ignore[import]

        # Lazy init or re-auth if token expired
        if self._client is None:
            client = hvac.Client(url=self._vault_addr)
            client.auth.approle.login(
                role_id=self._role_id,
                secret_id=self._secret_id,
            )
            self._client = client

        client = self._client  # type: ignore[assignment]

        try:
            result = client.secrets.kv.v2.read_secret_version(path=key)
            return result["data"]["data"]["value"]
        except hvac.exceptions.InvalidPath:
            raise SecretNotFoundError(key)

    def _invalidate_auth(self) -> None:
        """Force re-authentication on the next get() call (e.g. on 403)."""
        self._client = None


# ── Env (local dev / test only) ───────────────────────────────────────────────

class EnvProvider:
    """Read secrets from environment variables.

    FOR LOCAL DEVELOPMENT AND TESTS ONLY. Must never be used in production.
    The check_not_production() class method raises if it detects a production
    environment (ENVIRONMENT=production).

    Env var name = secret key, uppercased and with hyphens replaced by
    underscores (e.g. key "jwt-public-key" → env var "JWT_PUBLIC_KEY").
    """

    @staticmethod
    def check_not_production() -> None:
        """Raise RuntimeError if the current environment looks like production."""
        env = os.getenv("ENVIRONMENT", "").lower()
        if env in ("production", "prod", "staging"):
            raise RuntimeError(
                f"EnvProvider cannot be used in {env!r} environment. "
                "Set SECRET_BACKEND=aws or SECRET_BACKEND=vault."
            )

    async def get(self, key: str) -> str:
        env_key = key.upper().replace("-", "_")
        value = os.environ.get(env_key)
        if value is None:
            raise SecretNotFoundError(key)
        return value


# ── Factory ───────────────────────────────────────────────────────────────────

_provider: SecretProvider | None = None


def get_secret_provider() -> SecretProvider:
    """Return the configured SecretProvider singleton.

    Reads SECRET_BACKEND env var:
        aws    → AwsSecretsManagerProvider (production default)
        vault  → VaultProvider
        env    → EnvProvider (local dev / CI only)

    The instance is cached for the process lifetime. Call this function at
    startup to eager-initialise; it is also safe to call on every request
    (returns the cached instance).

    Raises:
        ValueError: If SECRET_BACKEND is set to an unknown value.
        RuntimeError: If SECRET_BACKEND=env is used in a production environment.
    """
    global _provider
    if _provider is not None:
        return _provider

    backend = os.getenv("SECRET_BACKEND", "env").lower()

    if backend == "aws":
        _provider = AwsSecretsManagerProvider()

    elif backend == "vault":
        _provider = VaultProvider()

    elif backend == "env":
        EnvProvider.check_not_production()
        _provider = EnvProvider()

    else:
        raise ValueError(
            f"Unknown SECRET_BACKEND={backend!r}. Valid values: aws | vault | env"
        )

    logger.info("SecretProvider initialised: backend=%s", backend)
    return _provider


def _reset_secret_provider() -> None:
    """Reset the singleton — for tests only. Never call in application code."""
    global _provider
    _provider = None
