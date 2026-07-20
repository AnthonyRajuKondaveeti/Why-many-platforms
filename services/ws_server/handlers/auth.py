"""Socket.IO connect/disconnect auth handler."""
from __future__ import annotations

import socketio

from shared.auth.middleware import JWTClaims
from shared.config.secrets import get_secret_provider
from shared.observability.logging import get_logger
from shared.observability.metrics import WS_CONNECTED_SESSIONS

logger = get_logger(__name__)

NAMESPACE = "/inbox"


async def _validate_token(token: str) -> JWTClaims:
    """Validate a raw JWT string and return JWTClaims.

    Delegates to the same pycore_commons SDK decode used by the FastAPI
    get_current_claims dependency (shared/auth/middleware.py) — this was
    previously an independent, hand-rolled copy of that logic (see that
    module's docstring for why: Socket.IO's connect handler runs outside
    FastAPI's Depends() machinery). Same RS256 key bridge, same
    raw-`role`-claim handling (not the SDK's canonicalized org_role) —
    see shared/auth/middleware.py's docstring for the full rationale.

    Raises:
        Exception: On any validation failure (expired, bad signature, etc.).
    """
    import os
    from datetime import UTC, datetime
    from uuid import UUID

    from pycore_commons.auth.jwt import decode_token as _sdk_decode_token

    from shared.auth.rbac import Role

    secret_provider = get_secret_provider()
    public_key_pem = await secret_provider.get("JWT_PUBLIC_KEY")

    os.environ["ALGORITHM"] = "RS256"
    os.environ["SECRET_KEY"] = public_key_pem

    payload = _sdk_decode_token(token)  # raises AuthError subclasses on failure

    claims = JWTClaims(
        org_id=UUID(str(payload.org_id)),
        user_id=UUID(str(payload.user_id)),
        role=Role(payload.role),
        exp=datetime.fromtimestamp(payload.exp, tz=UTC),
    )
    return claims


def register_auth_handlers(sio: socketio.AsyncServer) -> None:
    @sio.event(namespace=NAMESPACE)
    async def connect(sid: str, environ: dict, auth: dict | None = None) -> None:
        """Validate JWT and join org room on connect."""
        token: str | None = None

        # auth={token: "..."} sent by Socket.IO client
        if auth and isinstance(auth, dict):
            token = auth.get("token")

        # Fallback: HTTP_AUTHORIZATION header
        if not token:
            raw = environ.get("HTTP_AUTHORIZATION", "")
            if raw.startswith("Bearer "):
                token = raw[7:]

        if not token:
            raise ConnectionRefusedError("Unauthorized")

        try:
            claims = await _validate_token(token)
        except Exception:
            # Never log the token string
            logger.warning("ws.auth_failed", extra={"sid": sid})
            raise ConnectionRefusedError("Unauthorized")

        org_id = str(claims.org_id)
        room = f"org:{org_id}"

        await sio.enter_room(sid, room, namespace=NAMESPACE)
        await sio.save_session(sid, {"org_id": org_id}, namespace=NAMESPACE)

        WS_CONNECTED_SESSIONS.inc()
        logger.info("ws.connect sid=%s org_id=%s room=%s", sid, org_id, room)

    @sio.event(namespace=NAMESPACE)
    async def disconnect(sid: str) -> None:
        """Decrement metric on disconnect."""
        session = await sio.get_session(sid, namespace=NAMESPACE)
        org_id = session.get("org_id", "unknown") if session else "unknown"

        WS_CONNECTED_SESSIONS.dec()
        logger.info(
            "ws.disconnect action=ws.disconnect sid=%s org_id=%s",
            sid,
            org_id,
        )
