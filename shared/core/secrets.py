"""AWS Secrets Manager / Vault client with LRU cache and TTL rotation. Phase 0."""

import json
import time
from typing import Any, cast

import boto3
from botocore.exceptions import ClientError

from shared.core.logging import get_logger

logger = get_logger(__name__)

_cache: dict[str, tuple[str, float]] = {}
_CACHE_TTL_SECONDS = 300  # 5 minutes


def get_secret(secret_name: str) -> str:
    """Retrieve a secret value, using in-process cache with TTL."""
    now = time.monotonic()
    if secret_name in _cache:
        value, expires_at = _cache[secret_name]
        if now < expires_at:
            return value

    client = boto3.client("secretsmanager")
    try:
        response = client.get_secret_value(SecretId=secret_name)
        value = cast(str, response.get("SecretString", ""))
        _cache[secret_name] = (value, now + _CACHE_TTL_SECONDS)
        return value
    except ClientError as e:
        logger.error(f"Failed to retrieve secret {secret_name}: {e}")
        raise


def get_secret_json(secret_name: str) -> dict[str, Any]:
    return cast(dict[str, Any], json.loads(get_secret(secret_name)))
