"""ws-server — Socket.IO ASGI application factory."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

import redis.asyncio as aioredis
import socketio
from fastapi import FastAPI

from services.ws_server.consumers.inbox_consumer import run_inbox_consumer
from services.ws_server.handlers.auth import register_auth_handlers
from services.ws_server.handlers.inbox import register_inbox_handlers
from services.ws_server.settings import Settings
from shared.core.eventbus.factory import close_event_bus, get_event_bus
from shared.observability.logging import configure_logging, get_logger
from shared.observability.tracing import configure_tracing

settings = Settings()
logger = get_logger(__name__)


def create_app() -> tuple[socketio.AsyncServer, socketio.ASGIApp]:
    # Redis adapter for horizontal scaling — all nodes share the same pub/sub channel.
    # socketio.AsyncRedisManager publishes emits to Redis; every node's adapter
    # delivers to whichever node holds the connection.
    mgr = socketio.AsyncRedisManager(settings.redis_url)
    sio = socketio.AsyncServer(
        async_mode="asgi",
        client_manager=mgr,
        cors_allowed_origins="*",
    )

    register_auth_handlers(sio)
    register_inbox_handlers(sio)

    @asynccontextmanager
    async def lifespan(app: FastAPI):  # type: ignore[type-arg]
        configure_logging(service_name="ws-server", level=settings.log_level)
        configure_tracing(service_name="ws-server")

        # Create a dedicated Redis pool for the EventBus (separate from the
        # Socket.IO pub/sub adapter pool so they don't compete for connections).
        event_bus_redis: aioredis.Redis = aioredis.from_url(  # type: ignore[no-untyped-call]
            settings.event_bus_url,
            encoding="utf-8",
            decode_responses=False,
            max_connections=10,
        )
        event_bus = get_event_bus(
            redis_client=event_bus_redis,
            group="ws-server",
            consumer=f"ws-{settings.node_id}",
        )
        app.state.event_bus = event_bus
        app.state.sio = sio

        # Consumer loop runs as a background asyncio.Task — not a thread.
        consumer_task = asyncio.create_task(
            run_inbox_consumer(
                sio=sio,
                event_bus=event_bus,
                node_id=settings.node_id,
            )
        )

        yield

        # Clean shutdown — cancel consumer, wait for it to exit.
        consumer_task.cancel()
        try:
            await consumer_task
        except asyncio.CancelledError:
            pass  # expected — suppress, don't leak

        await close_event_bus(event_bus)

    http_app = FastAPI(title="PyCore WS Server", lifespan=lifespan)
    asgi_app = socketio.ASGIApp(sio, other_asgi_app=http_app)
    return sio, asgi_app


sio, app = create_app()
