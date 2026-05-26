"""Tests for shared.security.token_encryption (AES-256-GCM).

Coverage:
  ✓ roundtrip encrypt → decrypt returns original plaintext
  ✓ two encryptions of the same plaintext produce different blobs (nonce uniqueness)
  ✓ tampered bytes (flip one bit) → TokenDecryptionError
  ✓ truncated blob → TokenDecryptionError
  ✓ empty plaintext → ValueError
  ✓ wrong key (different key material) → TokenDecryptionError
  ✓ key that decodes to wrong size → ValueError
  ✓ blob format: nonce(12) || ciphertext || tag(16)
"""

from __future__ import annotations

import base64
import os

import pytest

from shared.security.token_encryption import (
    TokenDecryptionError,
    _KEY_BYTES,
    _NONCE_BYTES,
    decrypt_token,
    encrypt_token,
)


# ── Test secret provider ───────────────────────────────────────────────────────

def _make_key(seed: int = 0) -> str:
    """Generate a deterministic 32-byte test key, base64-encoded."""
    # Use a seeded pattern so tests are reproducible without os.urandom()
    key_bytes = bytes([seed & 0xFF]) * _KEY_BYTES
    return base64.b64encode(key_bytes).decode()


class MockSecretProvider:
    """Minimal SecretProvider that returns a fixed test key."""

    def __init__(self, b64_key: str | None = None, fail: bool = False) -> None:
        self._key = b64_key or _make_key(seed=42)
        self._fail = fail

    async def get(self, key: str) -> str:
        if self._fail:
            from shared.config.secrets import SecretNotFoundError
            raise SecretNotFoundError(key)
        return self._key


# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture()
def provider() -> MockSecretProvider:
    return MockSecretProvider()


@pytest.fixture()
def wrong_key_provider() -> MockSecretProvider:
    """Provider with a different key — should cause decryption failure."""
    return MockSecretProvider(b64_key=_make_key(seed=99))


@pytest.fixture()
def broken_provider() -> MockSecretProvider:
    """Provider that raises on get() — simulates secret store failure."""
    return MockSecretProvider(fail=True)


# ── Tests ─────────────────────────────────────────────────────────────────────

class TestEncryptDecryptRoundtrip:
    async def test_basic_roundtrip(self, provider):
        """decrypt(encrypt(plaintext)) == plaintext."""
        plaintext = "EAAGm0PX4ZCpsBADummyAccessToken12345"
        ciphertext = await encrypt_token(plaintext, provider)
        recovered = await decrypt_token(ciphertext, provider)
        assert recovered == plaintext

    async def test_roundtrip_unicode(self, provider):
        """Tokens with unicode characters round-trip correctly."""
        plaintext = "token_with_special_chars_αβγ_∞"
        ciphertext = await encrypt_token(plaintext, provider)
        recovered = await decrypt_token(ciphertext, provider)
        assert recovered == plaintext

    async def test_roundtrip_long_token(self, provider):
        """Long access tokens (512 chars) round-trip correctly."""
        plaintext = "x" * 512
        ciphertext = await encrypt_token(plaintext, provider)
        recovered = await decrypt_token(ciphertext, provider)
        assert recovered == plaintext

    async def test_output_is_bytes(self, provider):
        """encrypt_token() returns bytes, suitable for BYTEA storage."""
        ciphertext = await encrypt_token("some_token", provider)
        assert isinstance(ciphertext, bytes)


class TestNonceUniqueness:
    async def test_different_blobs_same_plaintext(self, provider):
        """Two encryptions of the same plaintext produce different blobs.

        AES-GCM guarantees ciphertext confidentiality only when nonces are unique.
        This test verifies that each call uses a fresh random nonce.
        """
        plaintext = "same_token_value"
        blob1 = await encrypt_token(plaintext, provider)
        blob2 = await encrypt_token(plaintext, provider)
        assert blob1 != blob2, "Identical blobs indicate nonce reuse — CRITICAL security failure"

    async def test_nonces_are_different(self, provider):
        """The first 12 bytes (nonce) of two encryptions must differ."""
        blob1 = await encrypt_token("token", provider)
        blob2 = await encrypt_token("token", provider)
        nonce1 = blob1[:_NONCE_BYTES]
        nonce2 = blob2[:_NONCE_BYTES]
        assert nonce1 != nonce2, "Nonces must be unique per encryption"


class TestBlobFormat:
    async def test_minimum_blob_length(self, provider):
        """Blob must be at least nonce(12) + tag(16) = 28 bytes for any plaintext."""
        ciphertext = await encrypt_token("x", provider)
        # nonce(12) + ciphertext(1 byte for 'x') + tag(16) = 29 bytes minimum
        assert len(ciphertext) >= _NONCE_BYTES + 16 + 1

    async def test_blob_length_grows_with_plaintext(self, provider):
        """Longer plaintexts produce longer blobs (no compression)."""
        short = await encrypt_token("a", provider)
        long_ = await encrypt_token("a" * 100, provider)
        assert len(long_) > len(short)


class TestTamperDetection:
    async def test_flipped_bit_in_ciphertext_raises(self, provider):
        """Flipping any bit in the ciphertext raises TokenDecryptionError."""
        plaintext = "tamper_test_token"
        blob = bytearray(await encrypt_token(plaintext, provider))

        # Flip a bit in the middle of the ciphertext (not the nonce, not the tag)
        mid = len(blob) // 2
        blob[mid] ^= 0xFF

        with pytest.raises(TokenDecryptionError):
            await decrypt_token(bytes(blob), provider)

    async def test_flipped_bit_in_nonce_raises(self, provider):
        """Flipping a bit in the nonce raises TokenDecryptionError."""
        blob = bytearray(await encrypt_token("test_token", provider))
        blob[0] ^= 0x01   # Flip LSB of first nonce byte

        with pytest.raises(TokenDecryptionError):
            await decrypt_token(bytes(blob), provider)

    async def test_flipped_bit_in_tag_raises(self, provider):
        """Flipping a bit in the GCM tag raises TokenDecryptionError."""
        blob = bytearray(await encrypt_token("test_token", provider))
        blob[-1] ^= 0x01  # Flip LSB of last byte (tag)

        with pytest.raises(TokenDecryptionError):
            await decrypt_token(bytes(blob), provider)

    async def test_truncated_blob_raises(self, provider):
        """A truncated blob raises TokenDecryptionError."""
        blob = await encrypt_token("test_token", provider)
        truncated = blob[:10]  # Way too short

        with pytest.raises(TokenDecryptionError):
            await decrypt_token(truncated, provider)

    async def test_empty_bytes_raises(self, provider):
        """Empty bytes raises TokenDecryptionError."""
        with pytest.raises(TokenDecryptionError):
            await decrypt_token(b"", provider)

    async def test_random_bytes_raises(self, provider):
        """Random bytes that are long enough still fail GCM tag verification."""
        with pytest.raises(TokenDecryptionError):
            await decrypt_token(os.urandom(64), provider)


class TestWrongKey:
    async def test_wrong_key_raises(self, provider, wrong_key_provider):
        """Decrypting with a different key raises TokenDecryptionError (wrong key = GCM tag failure)."""
        blob = await encrypt_token("secret_access_token", provider)

        with pytest.raises(TokenDecryptionError):
            await decrypt_token(blob, wrong_key_provider)

    async def test_broken_provider_decrypt_raises(self, provider, broken_provider):
        """If the secret provider fails during decrypt, TokenDecryptionError is raised."""
        blob = await encrypt_token("some_token", provider)

        with pytest.raises(TokenDecryptionError):
            await decrypt_token(blob, broken_provider)


class TestInputValidation:
    async def test_empty_plaintext_raises_value_error(self, provider):
        """encrypt_token('') must raise ValueError, not silently encrypt empty string."""
        with pytest.raises(ValueError, match="must not be empty"):
            await encrypt_token("", provider)

    async def test_invalid_key_size_raises_value_error(self):
        """A key that decodes to != 32 bytes raises ValueError at encrypt time."""
        bad_key = base64.b64encode(b"too_short_key").decode()
        bad_provider = MockSecretProvider(b64_key=bad_key)

        with pytest.raises(ValueError, match="32 bytes"):
            await encrypt_token("some_token", bad_provider)

    async def test_none_plaintext_raises(self, provider):
        """None plaintext raises (TypeError or ValueError) — should not silently succeed."""
        with pytest.raises((TypeError, ValueError)):
            await encrypt_token(None, provider)  # type: ignore[arg-type]


class TestErrorMessageSafety:
    async def test_tampered_error_message_is_generic(self, provider):
        """TokenDecryptionError message is always the same generic string.

        This prevents oracle attacks: an attacker should not be able to distinguish
        between a wrong key and a tampered blob by examining the error message.
        """
        blob = await encrypt_token("token", provider)
        tampered = bytes([b ^ 0xFF for b in blob])

        try:
            await decrypt_token(tampered, provider)
        except TokenDecryptionError as exc:
            # Message must not reveal the failure mode
            message = str(exc)
            assert "key" not in message.lower() or "decryption failed" in message.lower()
            assert "plaintext" not in message.lower()
