from types import TracebackType
from typing import Any, cast

from a2a.server.cluster.database_event_stream import DatabaseTaskEventStream
from a2a.server.cluster.database_task_store import VersionedDatabaseTaskStore
from a2a.server.context import ServerCallContext
from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncSession

from app.infrastructure.database import engine, open_app_db_session
from app.models.a2a import (
    A2ATaskEventRecord,
    A2ATaskRecord,
    A2ATaskVersionRecord,
)


def resolve_team_owner(context: ServerCallContext) -> str:
    """Resolves the tenant-scoped owner string for A2A TaskStore isolation."""
    if context.user.is_authenticated and context.user.user_name:
        return context.user.user_name
    return "anonymous"


class _AppAwareSessionContext:
    """Async context manager delegating to Circulex's app-aware DB session helper."""

    def __init__(self, app: FastAPI | None) -> None:
        self._app = app
        self._cm: Any = None

    async def __aenter__(self) -> AsyncSession:
        self._cm = open_app_db_session(self._app)
        return await self._cm.__aenter__()

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> bool | None:
        if self._cm is None:
            return None
        return await self._cm.__aexit__(exc_type, exc, tb)


class _AppAwareSessionMaker:
    """Duck-typed `async_sessionmaker` delegating to `open_app_db_session`."""

    def __init__(self, app: FastAPI | None) -> None:
        self._app = app

    def __call__(self) -> _AppAwareSessionContext:
        return _AppAwareSessionContext(self._app)

    def begin(self) -> _AppAwareSessionContext:
        return _AppAwareSessionContext(self._app)


def create_a2a_task_store_and_stream(
    app: FastAPI | None,
) -> tuple[VersionedDatabaseTaskStore, DatabaseTaskEventStream]:
    """
    Creates a Postgres-backed `VersionedDatabaseTaskStore` and `DatabaseTaskEventStream`
    bound to Circulex's canonical SQLModel task/version/event tables and session provider.
    """
    session_maker = cast(Any, _AppAwareSessionMaker(app))
    task_store = VersionedDatabaseTaskStore(
        engine=engine,
        create_table=False,
        owner_resolver=resolve_team_owner,
    )
    task_store._db.task_model = cast(Any, A2ATaskRecord)
    task_store._version_model = cast(Any, A2ATaskVersionRecord)
    task_store._event_model = cast(Any, A2ATaskEventRecord)
    task_store._db.async_session_maker = session_maker

    event_stream = DatabaseTaskEventStream(
        engine=engine,
        create_table=False,
        owner_resolver=resolve_team_owner,
    )
    event_stream._event_model = cast(Any, A2ATaskEventRecord)
    event_stream._session_maker = session_maker
    return task_store, event_stream
