"""Socket.IO inbox event handlers."""
from __future__ import annotations

from datetime import datetime, timezone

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

        last_seen_at_str = data.get("last_seen_at")
        if not last_seen_at_str:
            return

        try:
            last_seen_at: datetime = datetime.fromisoformat(
                last_seen_at_str.replace("Z", "+00:00")
            ).astimezone(timezone.utc)
        except (ValueError, AttributeError):
            return

        try:
            async with get_async_session() as db:
                await set_rls_context(db, org_id)
                result = await db.execute(
                    text("""
                        SELECT id, platform_message_id, platform, sender_name, body,
                               status, created_at, metadata
                        FROM inbox_messages
                        WHERE org_id = CAST(:org_id AS UUID)
                          AND created_at > CAST(:last_seen_at AS timestamptz)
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

        messages = [
            {
                "id": str(row.id),
                "platform": row.platform.value if hasattr(row.platform, "value") else row.platform,
                "platform_message_id": row.platform_message_id,
                "sender_name": row.sender_name,
                "body": row.body,
                "status": row.status.value if hasattr(row.status, "value") else row.status,
                "created_at": row.created_at.isoformat(),
                "metadata": row.metadata,
            }
            for row in rows
        ]
        if messages:
            await sio.emit(
                "replay_batch",
                {"messages": messages},
                to=sid,
                namespace=NAMESPACE,
            )
            WS_MESSAGES_PUSHED_TOTAL.labels(event_type="replay").inc(len(messages))

        logger.info(
            "ws.replay action=ws.replay sid=%s org_id=%s count=%d",
            sid,
            org_id,
            len(rows),
        )
