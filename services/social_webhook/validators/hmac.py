"""HMAC-SHA256 webhook signature validator.

The secret is injected at construction time (fetched once at startup, cached).
Never fetch secrets per-request — adds 10-50ms latency.
"""

import hashlib
import hmac as _hmac


def validate_signature(
    payload: bytes,         # raw request body
    signature_header: str,  # X-Hub-Signature-256 header value
    secret: str,            # app secret (pre-loaded, cached)
) -> bool:
    """Return True if the HMAC-SHA256 signature is valid.

    Uses hmac.compare_digest for constant-time comparison — no timing oracle.
    Returns False immediately when secret is empty so a misconfigured deployment
    fails closed rather than accepting any request whose HMAC was computed with
    an empty key.
    """
    if not secret:
        return False
    if not signature_header.startswith("sha256="):
        return False

    expected_hex = _hmac.new(
        secret.encode("utf-8"),
        payload,
        hashlib.sha256,
    ).hexdigest()

    received_hex = signature_header.removeprefix("sha256=")
    return _hmac.compare_digest(expected_hex, received_hex)
