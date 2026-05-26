"""AES-256-GCM token encryption for OAuth token storage at rest.

Format on disk (BYTEA):
    nonce (12 bytes) || ciphertext (variable) || GCM tag (16 bytes)

The encryption key is fetched from the SecretProvider under ``TOKEN_ENCRYPTION_KEY``.
It must be a base64-encoded 32-byte (256-bit) value. Key rotation requires
re-encrypting all stored tokens — provide a migration script when rotating.

Security rules
──────────────
• The key is NEVER logged or printed at any level.
• The plaintext token is NEVER logged by this module.
• A fresh random nonce (os.urandom) is generated on every encrypt_token() call.
  Two encryptions of the same plaintext produce different ciphertext blobs.
• TokenDecryptionError is always raised on decryption failure — tamper, wrong
  key, or truncated bytes — with an intentionally generic message to prevent
  distinguishing between failure modes (no oracle).
• The error detail in TokenDecryptionError must NEVER include key material,
  the ciphertext, or the plaintext (even partial).
"""

from __future__ import annotations

import base64
import logging
import os

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from shared.config.secrets import SecretProvider

logger = logging.getLogger(__name__)

# ── AES-GCM constants ─────────────────────────────────────────────────────────

_NONCE_BYTES: int = 12    # 96-bit nonce — NIST recommended for GCM
_TAG_BYTES: int = 16      # 128-bit GCM authentication tag (AESGCM default)
_KEY_BYTES: int = 32      # 256-bit key (AES-256)

# Minimum valid blob = nonce + empty ciphertext + tag
_MIN_BLOB_LEN: int = _NONCE_BYTES + _TAG_BYTES  # 28 bytes

# Secret key name as registered in the secret backend
_KEY_NAME: str = "TOKEN_ENCRYPTION_KEY"


# ── Error type ─────────────────────────────────────────────────────────────────

class TokenDecryptionError(Exception):
    """Raised when decryption fails for any reason.

    The message is intentionally generic — callers MUST NOT inspect the message
    to distinguish between a wrong key and tampered ciphertext, as that would
    constitute an oracle attack surface.

    Catching this error means the stored token is unrecoverable with the
    current key. The account should be flagged for re-authentication.
    """


# ── Internal key loader ────────────────────────────────────────────────────────

async def _load_key(secret_provider: SecretProvider) -> bytes:
    """Fetch and validate the AES-256 key from the secret provider.

    Raises:
        ValueError: If the decoded key is not exactly 32 bytes. This is a
            configuration error that should abort startup, not be caught silently.
        SecretNotFoundError: If TOKEN_ENCRYPTION_KEY is absent from the backend.
    """
    raw_b64 = await secret_provider.get(_KEY_NAME)
    key_bytes = base64.b64decode(raw_b64)
    if len(key_bytes) != _KEY_BYTES:
        raise ValueError(
            f"TOKEN_ENCRYPTION_KEY must be exactly {_KEY_BYTES} bytes after base64 "
            f"decoding; got {len(key_bytes)} bytes. "
            "Generate a valid key with: "
            "python -c \"import os, base64; print(base64.b64encode(os.urandom(32)).decode())\""
        )
    return key_bytes


# ── Public API ─────────────────────────────────────────────────────────────────

async def encrypt_token(plaintext: str, secret_provider: SecretProvider) -> bytes:
    """Encrypt an OAuth token string with AES-256-GCM.

    Generates a fresh random nonce on every call so that identical plaintexts
    produce different ciphertexts (nonce uniqueness guarantee).

    Args:
        plaintext:       The OAuth token string to encrypt (access or refresh).
                         Must be non-empty. NEVER logged by this function.
        secret_provider: Configured SecretProvider to fetch the encryption key.

    Returns:
        Binary blob for BYTEA storage:
            nonce (12 bytes) || ciphertext (len(plaintext) bytes) || tag (16 bytes)

    Raises:
        ValueError:          If plaintext is empty or the stored key is invalid.
        SecretNotFoundError: If TOKEN_ENCRYPTION_KEY is absent from the backend.
    """
    if not plaintext:
        raise ValueError("plaintext token must not be empty")

    key = await _load_key(secret_provider)
    aesgcm = AESGCM(key)
    nonce = os.urandom(_NONCE_BYTES)

    # AESGCM.encrypt() appends the 16-byte GCM tag to the ciphertext automatically.
    ciphertext_and_tag = aesgcm.encrypt(nonce, plaintext.encode("utf-8"), None)
    return bytes(nonce + ciphertext_and_tag)


async def decrypt_token(ciphertext_bytes: bytes, secret_provider: SecretProvider) -> str:
    """Decrypt a BYTEA blob produced by encrypt_token().

    Args:
        ciphertext_bytes: Raw bytes from the database (nonce || ciphertext || tag).
        secret_provider:  Configured SecretProvider to fetch the decryption key.

    Returns:
        The original plaintext token string.

    Raises:
        TokenDecryptionError: On ANY decryption failure — tampered bytes, wrong
            key, truncated blob, or invalid UTF-8 output. The error message is
            always the same generic string to prevent oracle attacks.
    """
    if len(ciphertext_bytes) < _MIN_BLOB_LEN:
        # Too short to be a valid blob — don't attempt crypto.
        raise TokenDecryptionError("token blob is corrupted or truncated")

    nonce = ciphertext_bytes[:_NONCE_BYTES]
    ciphertext_and_tag = ciphertext_bytes[_NONCE_BYTES:]

    try:
        key = await _load_key(secret_provider)
    except Exception:
        # Key load failure (missing secret, config error) → same generic error.
        # Do NOT re-raise the underlying exception — it may contain config details.
        raise TokenDecryptionError("token decryption failed")

    try:
        aesgcm = AESGCM(key)
        # decrypt() raises cryptography.exceptions.InvalidTag on tamper or wrong key.
        plaintext_bytes = aesgcm.decrypt(nonce, ciphertext_and_tag, None)
        return str(plaintext_bytes.decode("utf-8"))
    except Exception:
        # Deliberate broad catch: InvalidTag, UnicodeDecodeError, ValueError, etc.
        # All are mapped to the same generic TokenDecryptionError — no oracle.
        raise TokenDecryptionError("token decryption failed")
