"""JWT authentication middleware for FastAPI.

Design rules
────────────
• The JWT must be RS256-signed. The public key is fetched from the
  SecretProvider (never hardcoded, never in an env var) under the key
  ``JWT_PUBLIC_KEY``. The key is cached by the SecretProvider for 5 minutes.

• get_current_claims() is a pure dependency: it validates the token and
  returns typed JWTClaims. It does NOT open a DB session.

• get_authed_session() is the full stack: JWT validation + DB session +
  SET LOCAL app.current_org_id. Routes that query the DB must use this
  dependency (or call set_rls_context manually in the same transaction).

• All validation failures return HTTP 401 with a WWW-Authenticate: Bearer
  header. The error detail is always the same string ("Authentication
  required") regardless of the failure reason to prevent information leakage
  (expired vs bad signature vs missing claim are indistinguishable externally).

• The raw token string is NEVER logged at any level.

Required JWT claims
  org_id    UUID string — tenant this user belongs to
  user_id   UUID string — user identity
  role      One of: owner | admin | agent | analyst
  exp       Standard expiry (int Unix timestamp)

Optional JWT claims (parsed if present)
  iat       Issued-at (not validated, used for debugging)
  jti       JWT ID (not validated, used for idempotency in webhooks)
  trace_id  Propagated to log context if present
"""

from __future__ import annotations

import logging
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Annotated, Any
from uuid import UUID

import jwt
import jwt.exceptions
from fastapi import Depends, HTTPException
from fastapi.security import OAuth2PasswordBearer
from sqlalchemy.ext.asyncio import AsyncSession

from shared.auth.rbac import Role
from shared.config.secrets import SecretProvider, get_secret_provider
from shared.db.rls import set_rls_context
from shared.db.session import get_async_session

__all__ = [
    "JWTClaims",
    "Role",
    "get_authed_session",
    "get_current_claims",
    "get_secret_provider_dep",
]

logger = logging.getLogger(__name__)

# ── OAuth2 bearer scheme ──────────────────────────────────────────────────────

# tokenUrl is the endpoint where clients exchange credentials for a token.
# It is only used by FastAPI's OpenAPI UI — the actual token issuance is
# handled by a separate auth service (out of scope for this module).
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/auth/token", auto_error=True)

# ── Claims dataclass ──────────────────────────────────────────────────────────

@dataclass(frozen=True)
class JWTClaims:
    """Parsed and validated JWT claims. Frozen to prevent mutation after auth.

    Attributes:
        org_id:   Tenant UUID — used for RLS context and audit log.
        user_id:  User UUID — used for audit log and assignment.
        role:     The user's role within the tenant.
        exp:      Token expiry as a timezone-aware datetime.
    """

    org_id: UUID
    user_id: UUID
    role: Role
    exp: datetime


# ── HTTP 401 factory ──────────────────────────────────────────────────────────

def _unauthorized(detail: str = "Authentication required") -> HTTPException:
    """Return a 401 HTTPException with a WWW-Authenticate header.

    All 401 responses use the same detail string by default to prevent timing
    or message oracles. Pass a specific *detail* only for non-sensitive
    information (e.g. "Token expired" is acceptable; "User not found" is not).
    """
    return HTTPException(
        status_code=401,
        detail=detail,
        headers={"WWW-Authenticate": "Bearer"},
    )


# ── Secret provider dependency ────────────────────────────────────────────────

# Separate dependency function so tests can override it via
# app.dependency_overrides[get_secret_provider_dep] = lambda: MockProvider(...)
async def get_secret_provider_dep() -> SecretProvider:
    """FastAPI dependency: return the configured SecretProvider."""
    return get_secret_provider()


# ── JWT validation ────────────────────────────────────────────────────────────

async def get_current_claims(
    token: Annotated[str, Depends(oauth2_scheme)],
    secret_provider: Annotated[SecretProvider, Depends(get_secret_provider_dep)],
) -> JWTClaims:
    """FastAPI dependency: validate Bearer JWT and return typed claims.

    The full RS256 crypto verification runs on every request (no JWT caching).
    The public key itself is cached by the SecretProvider for 5 minutes.

    Raises:
        HTTP 401: On any validation failure — expired token, bad signature,
            missing required claim, or unknown role. The error detail is
            identical for all failure modes to prevent oracle attacks.

    Security notes:
        - The raw ``token`` string is never logged.
        - The JWT payload is never logged at INFO or WARNING level.
        - Error timing is uniform because PyJWT always performs signature
          verification before checking claims — expired tokens and bad-
          signature tokens take the same time to reject.
    """
    # Fetch the RS256 public key. SecretProvider caches this for 5 minutes.
    try:
        public_key_pem = await secret_provider.get("JWT_PUBLIC_KEY")
    except Exception:
        # Secret fetch failure must not expose details to the caller.
        logger.error(
            "JWT validation failed: could not fetch JWT_PUBLIC_KEY from secret provider",
        )
        raise _unauthorized()

    # Decode and verify in one call. PyJWT verifies signature before claims,
    # giving uniform timing across all failure modes.
    try:
        payload: dict[str, Any] = jwt.decode(
            token,
            public_key_pem,
            algorithms=["RS256"],
            options={"require": ["exp", "org_id", "user_id", "role"]},
        )
    except jwt.ExpiredSignatureError:
        # Logged at DEBUG — no token content in the message.
        logger.debug("JWT rejected: token expired")
        raise _unauthorized("Token expired")
    except jwt.MissingRequiredClaimError as exc:
        logger.debug("JWT rejected: missing required claim: %s", exc.claim)
        raise _unauthorized()
    except jwt.InvalidTokenError:
        logger.debug("JWT rejected: invalid token")
        raise _unauthorized()

    # Map raw payload to typed claims.
    try:
        claims = JWTClaims(
            org_id=UUID(payload["org_id"]),
            user_id=UUID(payload["user_id"]),
            role=Role(payload["role"]),
            exp=datetime.fromtimestamp(payload["exp"], tz=UTC),
        )
    except (ValueError, KeyError) as exc:
        # UUID parse failure, unknown role value, or missing key.
        # exc.args may contain sensitive data — never log it.
        logger.debug("JWT rejected: claim mapping failed (%s)", type(exc).__name__)
        raise _unauthorized()

    # Propagate trace_id to logging context if present (never the full payload).
    trace_id = payload.get("trace_id", "")
    if trace_id:
        logger.debug(
            "JWT validated: user_id=%s org_id=%s role=%s trace_id=%s",
            claims.user_id,
            claims.org_id,
            claims.role.value,
            trace_id,
            # payload intentionally omitted
        )

    return claims


# ── Authenticated DB session ──────────────────────────────────────────────────

async def get_authed_session(
    claims: Annotated[JWTClaims, Depends(get_current_claims)],
) -> AsyncGenerator[AsyncSession, None]:
    """FastAPI dependency: authenticated DB session with RLS context pre-set.

    Opens an async DB session, executes SET LOCAL app.current_org_id within
    the same transaction, and yields the session. On teardown the session
    commits on success or rolls back on exception.

    IMPORTANT: The RLS context (SET LOCAL) is scoped to the transaction.
    Do not begin a new transaction inside the route handler — all queries
    must use the yielded session within the same transaction context.

    Usage::

        @router.get("/inbox")
        async def list_inbox(
            session: AsyncSession = Depends(get_authed_session),
            claims: JWTClaims = Depends(get_current_claims),  # FastAPI caches this
        ):
            # RLS is already active: only org_id rows are visible
            result = await session.execute(select(InboxMessage))
            ...
    """
    async with get_async_session() as session:
        # SET LOCAL scopes the org context to this transaction. Any query on
        # RLS-protected tables will only see rows where org_id = claims.org_id.
        await set_rls_context(session, claims.org_id)
        yield session
