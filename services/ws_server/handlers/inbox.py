"""Socket.IO inbox event handlers."""
from __future__ import annotations

import socketio
from sqlalchemy import text

from shared.db.rls import set_rls_context
from shared.db.session import get_async_session
from shared.observability.logging import get_logger
from shared.observability.metrics import WS_MESSAGES_PUSHED_TOTAL

logger = get_logger(__name__)
NAMESPACE = "/inbox"
REPLAY_LIMIT = 50


def register_inbox_handlers(sio: socketio.AsyncServer) -> None:
    @sio.on("reconnect_replay", namespace=NAMESPACE)
    async def reconnect_replay(sid: str, data: dict) -> None:
        """Emit missed messages since last_seen_at to the requesting sid only."""
        session_data = await sio.get_session(sid, namespace=NAMESPACE)
        if not session_data:
            return
        org_id = session_data.get("org_id")
        if not org_id:
            return

        last_seen_at = data.get("last_seen_at")
        if not last_seen_at:
            return

        try:
            async with get_async_session() as db:
                await set_rls_context(db, org_id)
                result = await db.execute(
                    text("""
                        SELECT platform_message_id, platform, sender_name, body, metadata
                        FROM inbox_messages
                        WHERE org_id = :org_id::uuid
                          AND created_at > :last_seen_at::timestamptz
                        ORDER BY created_at ASC
                        LIMIT :limit
                    """),
                    {
                        "org_id": org_id,
                        "last_seen_at": last_seen_at,
                        "limit": REPLAY_LIMIT,
                    },
                )
                rows = result.fetchall()
        except Exception as exc:
            logger.warning(
                "ws.replay_failed sid=%s org_id=%s error=%s",
                sid,
                org_id,
                str(exc),
            )
            return

        for row in rows:
            await sio.emit(
                "new_message",
                {
                    "message_id": row.platform_message_id,
                    "platform": row.platform,
                    "sender_name": row.sender_name,
                    "content": row.body,
                },
                to=sid,
                namespace=NAMESPACE,
            )
            WS_MESSAGES_PUSHED_TOTAL.labels(
                org_id=org_id, event_type="replay"
            ).inc()

        logger.info(
            "ws.replay action=ws.replay sid=%s org_id=%s count=%d",
            sid,
            org_id,
            len(rows),
        )
