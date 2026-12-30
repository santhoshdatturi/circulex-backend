from contextlib import asynccontextmanager
from typing import Any, AsyncGenerator, cast

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.a2a.server import mount_a2a_routes
from app.api.error_handlers import register_error_handlers
from app.api.router import api_router
from app.core.config import settings
from app.core.pricing import load_pricing_catalog
from app.core.telemetry import (
    instrument_fastapi_app,
    setup_telemetry,
    shutdown_telemetry,
)
from app.infrastructure.database import async_session_factory, engine
from app.infrastructure.providers.s3 import close_s3_client, init_s3_client
from app.infrastructure.providers.temporal import (
    close_temporal_client,
    init_temporal_client,
)


@asynccontextmanager
async def lifespan(application: FastAPI) -> AsyncGenerator[None, None]:
    settings.validate_production()
    async with async_session_factory() as session:
        await load_pricing_catalog(session)
    await init_s3_client()
    await init_temporal_client()
    try:
        yield
    finally:
        a2a_handler = getattr(application.state, "a2a_request_handler", None)
        if a2a_handler is not None:
            await a2a_handler.aclose()
        await close_temporal_client()
        await close_s3_client()
        shutdown_telemetry()


def create_app() -> FastAPI:
    setup_telemetry(service_name="circulex-api", db_engine=engine)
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
    mount_a2a_routes(application)
    instrument_fastapi_app(application)
    return application


app = create_app()
