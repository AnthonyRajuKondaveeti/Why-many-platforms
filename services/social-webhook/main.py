"""social-webhook — FastAPI application factory. Phase 2."""

from contextlib import asynccontextmanager

from fastapi import FastAPI
from services.social_webhook.config import Settings
from services.social_webhook.routers import (
    facebook_webhook_router,
    instagram_webhook_router,
    linkedin_webhook_router,
    x_webhook_router,
    youtube_webhook_router,
)

settings = Settings()


@asynccontextmanager
async def lifespan(app: FastAPI):
    yield


def create_app() -> FastAPI:
    app = FastAPI(title="PyCore Social Webhook", version="1.0.0", lifespan=lifespan)
    app.include_router(instagram_webhook_router.router, prefix="/webhooks")
    app.include_router(facebook_webhook_router.router, prefix="/webhooks")
    app.include_router(linkedin_webhook_router.router, prefix="/webhooks")
    app.include_router(x_webhook_router.router, prefix="/webhooks")
    app.include_router(youtube_webhook_router.router, prefix="/webhooks")
    return app


app = create_app()
