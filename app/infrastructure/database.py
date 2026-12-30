from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncConnection,
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlmodel import SQLModel

from app.core.config import settings

engine_kwargs: dict[str, Any] = {
    "echo": settings.DEBUG and settings.ENV == "development",
    "future": True,
}

# If connecting to PostgreSQL (e.g. Neon), configure connection pool
if settings.DATABASE_URL.startswith("postgresql+asyncpg"):
    engine_kwargs.update(
        {
            "pool_pre_ping": True,
            "pool_size": 10,
            "max_overflow": 20,
        }
    )
elif settings.DATABASE_URL.startswith("sqlite"):
    engine_kwargs["execution_options"] = {"schema_translate_map": {"pricing": None}}

engine: AsyncEngine = create_async_engine(settings.DATABASE_URL, **engine_kwargs)

async_session_factory = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
    autocommit=False,
    autoflush=False,
)


async def get_db_session() -> AsyncGenerator[AsyncSession, None]:
    """Dependency that provides an asynchronous database session."""
    async with async_session_factory() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()


@asynccontextmanager
async def open_app_db_session(app: Any | None = None) -> AsyncGenerator[AsyncSession, None]:
    """Opens a DB session honoring FastAPI `dependency_overrides[get_db_session]`."""
    overrides = getattr(app, "dependency_overrides", None)
    provider = (
        overrides.get(get_db_session, get_db_session)
        if isinstance(overrides, dict)
        else get_db_session
    )
    async with asynccontextmanager(provider)() as session:
        yield session


async def ensure_pricing_schema(conn: AsyncConnection) -> None:
    """Creates the dedicated `pricing` PostgreSQL schema when using PostgreSQL."""
    if conn.dialect.name == "postgresql":
        await conn.execute(text("CREATE SCHEMA IF NOT EXISTS pricing"))


async def init_db_schema() -> None:
    """Creates database tables directly (used primarily for test suites & seed CLI)."""
    async with engine.begin() as conn:
        await ensure_pricing_schema(conn)
        await conn.run_sync(SQLModel.metadata.create_all)
