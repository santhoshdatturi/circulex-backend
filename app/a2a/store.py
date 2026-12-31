from types import TracebackType
from typing import Any, TypeVar, cast, override

from a2a.server.cluster.database_event_stream import DatabaseTaskEventStream
from a2a.server.cluster.database_task_store import VersionedDatabaseTaskStore
from a2a.server.cluster.version import TaskVersion
from a2a.server.context import ServerCallContext
from a2a.server.events import Event
from a2a.types import Task, TaskStatusUpdateEvent
from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncSession

from app.infrastructure.database import engine, open_app_db_session
from app.models.a2a import (
    A2ATaskEventRecord,
    A2ATaskRecord,
    A2ATaskVersionRecord,
)

_MsgT = TypeVar("_MsgT", bound=Task | TaskStatusUpdateEvent)


def _strip_telemetry_from_message(msg: _MsgT) -> _MsgT:
    if not msg.HasField("metadata") or "telemetry" not in msg.metadata.fields:
        return msg
    cloned = type(msg)()
    cloned.CopyFrom(msg)
    del cloned.metadata.fields["telemetry"]
    if not cloned.metadata.fields:
        cloned.ClearField("metadata")
    return cloned


class CirculexDatabaseTaskStore(VersionedDatabaseTaskStore):
    """Persists A2A tasks/events without storing ephemeral per-request `telemetry`."""

    @override
    async def save(
        self,
        task: Task,
        *,
        event: Event | None = None,
        prev: Task | None = None,
        prev_version: TaskVersion,
        context: ServerCallContext,
    ) -> TaskVersion:
        sanitized_task = _strip_telemetry_from_message(task)
        sanitized_event = (
            _strip_telemetry_from_message(event)
            if isinstance(event, (Task, TaskStatusUpdateEvent))
            else event
        )
        return await super().save(
            sanitized_task,
            event=sanitized_event,
            prev=prev,
            prev_version=prev_version,
            context=context,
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
) -> tuple[CirculexDatabaseTaskStore, DatabaseTaskEventStream]:
    """
    Creates a Postgres-backed `CirculexDatabaseTaskStore` and `DatabaseTaskEventStream`
    bound to Circulex's canonical SQLModel task/version/event tables and session provider.
    """
    session_maker = cast(Any, _AppAwareSessionMaker(app))
    task_store = CirculexDatabaseTaskStore(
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
