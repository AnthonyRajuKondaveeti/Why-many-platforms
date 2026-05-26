"""AWS Secrets Manager / Vault client with LRU cache and TTL rotation. Phase 0."""

import json
import time
from functools import lru_cache
from typing import Any

import boto3
from botocore.exceptions import ClientError

from shared.core.logging import get_logger

logger = get_logger(__name__)

_cache: dict[str, tuple[Any, float]] = {}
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
        value = response.get("SecretString", "")
        _cache[secret_name] = (value, now + _CACHE_TTL_SECONDS)
        return value
    except ClientError as e:
        logger.error(f"Failed to retrieve secret {secret_name}: {e}")
        raise


def get_secret_json(secret_name: str) -> dict:
    return json.loads(get_secret(secret_name))
