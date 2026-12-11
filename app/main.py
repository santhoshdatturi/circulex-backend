from contextlib import asynccontextmanager
from typing import Any, AsyncGenerator, cast

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.api.error_handlers import register_error_handlers
from app.api.router import api_router
from app.core.config import settings
from app.infrastructure.providers.s3 import close_s3_client, init_s3_client
from app.infrastructure.providers.temporal import (
    close_temporal_client,
    init_temporal_client,
)


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncGenerator[None, None]:
    settings.validate_production()
    await init_s3_client()
    await init_temporal_client()
    try:
        yield
    finally:
        await close_temporal_client()
        await close_s3_client()


def create_app() -> FastAPI:
    application = FastAPI(
        title="Circulex API",
        description="AI-powered regulatory compliance platform API",
        version="0.1.0",
        docs_url="/docs",
        redoc_url="/redoc",
        lifespan=lifespan,
    )

    register_error_handlers(application)

    application.add_middleware(
        cast(Any, CORSMiddleware),
        allow_origins=settings.CORS_ORIGINS,
        allow_origin_regex=r"^https?://(localhost|127\.0\.0\.1)(:\d+)?$",
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @application.get("/health", tags=["Health"])
    async def health_check() -> dict[str, str]:
        return {"status": "ok", "env": settings.ENV}

    @application.get("/", tags=["Health"])
    async def root() -> dict[str, str]:
        return {"status": "ok", "service": "Circulex API"}

    application.include_router(api_router)
    return application


app = create_app()
