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

    Replicates the logic of the FastAPI get_current_claims dependency but
    works outside FastAPI's Depends() machinery so it can be called from
    Socket.IO event handlers.

    Raises:
        Exception: On any validation failure (expired, bad signature, etc.).
    """
    from datetime import UTC, datetime
    from uuid import UUID

    import jwt as pyjwt
    import jwt.exceptions

    from shared.auth.rbac import Role

    secret_provider = get_secret_provider()
    public_key_pem = await secret_provider.get("JWT_PUBLIC_KEY")

    payload: dict = pyjwt.decode(
        token,
        public_key_pem,
        algorithms=["RS256"],
        options={"require": ["exp", "org_id", "user_id", "role"]},
    )

    claims = JWTClaims(
        org_id=UUID(payload["org_id"]),
        user_id=UUID(payload["user_id"]),
        role=Role(payload["role"]),
        exp=datetime.fromtimestamp(payload["exp"], tz=UTC),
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

        WS_CONNECTED_SESSIONS.labels(org_id=org_id).inc()
        logger.info("ws.connect sid=%s org_id=%s room=%s", sid, org_id, room)

    @sio.event(namespace=NAMESPACE)
    async def disconnect(sid: str) -> None:
        """Decrement metric on disconnect."""
        session = await sio.get_session(sid, namespace=NAMESPACE)
        org_id = session.get("org_id", "unknown") if session else "unknown"

        WS_CONNECTED_SESSIONS.labels(org_id=org_id).dec()
        logger.info(
            "ws.disconnect action=ws.disconnect sid=%s org_id=%s",
            sid,
            org_id,
        )
