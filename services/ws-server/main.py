"""ws-server — Socket.IO real-time push server. Phase 2."""

import socketio
from services.ws_server.config import Settings
from services.ws_server.services.event_fan_out import EventFanOut

settings = Settings()

sio = socketio.AsyncServer(
    async_mode="asgi",
    cors_allowed_origins=settings.cors_origins,
    client_manager=socketio.AsyncRedisManager(settings.redis_url),
)

app = socketio.ASGIApp(sio)
