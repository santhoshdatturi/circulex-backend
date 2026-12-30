import asyncio
import os
from collections.abc import AsyncGenerator
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlmodel import SQLModel
from sqlmodel.pool import StaticPool

os.environ.setdefault("OTEL_ENABLED", "false")

import app.models  # noqa: F401
from app.core.pricing import clear_pricing_catalog, load_pricing_catalog
from app.infrastructure.database import get_db_session
from app.infrastructure.providers import github as github_provider
from app.infrastructure.providers import temporal as temporal_provider
from app.infrastructure.storage import operations as storage_ops
from app.main import app as fastapi_app
from app.scripts.seed_pricing import seed_pricing_tables

TEST_DATABASE_URL = "sqlite+aiosqlite:///:memory:"

test_engine = create_async_engine(
    TEST_DATABASE_URL,
    connect_args={"check_same_thread": False},
    poolclass=StaticPool,
    execution_options={"schema_translate_map": {"pricing": None}},
)


@event.listens_for(test_engine.sync_engine, "connect")
def _enable_sqlite_fk(dbapi_connection, _connection_record) -> None:
    cursor = dbapi_connection.cursor()
    cursor.execute("PRAGMA foreign_keys=ON")
    cursor.close()


test_async_session_factory = async_sessionmaker(
    bind=test_engine,
    class_=AsyncSession,
    expire_on_commit=False,
    autocommit=False,
    autoflush=False,
)


@pytest.fixture(autouse=True)
async def setup_test_db() -> AsyncGenerator[None, None]:
    clear_pricing_catalog()
    async with test_engine.begin() as conn:
        await conn.run_sync(SQLModel.metadata.create_all)
    async with test_async_session_factory() as session:
        await seed_pricing_tables(session)
        await session.commit()
        await load_pricing_catalog(session)
    yield
    clear_pricing_catalog()
    async with test_engine.begin() as conn:
        await conn.run_sync(SQLModel.metadata.drop_all)
    await test_engine.dispose()


@pytest.fixture
async def db_session() -> AsyncGenerator[AsyncSession, None]:
    async with test_async_session_factory() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise


@pytest.fixture
async def client() -> AsyncGenerator[AsyncClient, None]:
    # StaticPool shares one SQLite connection; serialize concurrent sessions
    # (e.g. A2A EventConsumer + AgentExecutor) so transactions don't interleave.
    sqlite_session_lock = asyncio.Lock()

    async def override_get_db() -> AsyncGenerator[AsyncSession, None]:
        async with sqlite_session_lock, test_async_session_factory() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise
            finally:
                await session.close()

    fastapi_app.dependency_overrides[get_db_session] = override_get_db

    transport = ASGITransport(app=fastapi_app)
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        yield c

    a2a_handler = getattr(fastapi_app.state, "a2a_request_handler", None)
    if a2a_handler is not None:
        registry = a2a_handler._active_task_registry
        with registry._lock:
            tasks = list(registry._active_tasks.values())
        for task in tasks:
            try:
                await asyncio.wait_for(task._request_lock.acquire(), timeout=2.0)
                task._request_lock.release()
            except TimeoutError:
                pass
        await a2a_handler.aclose()
        registry._closed = False
    fastapi_app.dependency_overrides.clear()


@pytest.fixture
def mock_s3(monkeypatch: pytest.MonkeyPatch) -> dict[str, AsyncMock]:
    upload_mock = AsyncMock(return_value="https://s3.example.com/circulars/uploaded")
    upload_url_mock = AsyncMock(return_value="https://s3.example.com/presigned-put")
    download_url_mock = AsyncMock(return_value="https://s3.example.com/presigned-get")
    exists_mock = AsyncMock(return_value=False)
    delete_mock = AsyncMock(return_value=None)

    monkeypatch.setattr(storage_ops, "upload", upload_mock)
    monkeypatch.setattr(storage_ops, "generate_upload_url", upload_url_mock)
    monkeypatch.setattr(storage_ops, "generate_download_url", download_url_mock)
    monkeypatch.setattr(storage_ops, "exists", exists_mock)
    monkeypatch.setattr(storage_ops, "delete", delete_mock)

    return {
        "upload": upload_mock,
        "generate_upload_url": upload_url_mock,
        "generate_download_url": download_url_mock,
        "exists": exists_mock,
        "delete": delete_mock,
    }


@pytest.fixture
def mock_github(monkeypatch: pytest.MonkeyPatch) -> dict[str, AsyncMock]:
    get_inst = AsyncMock(
        return_value={
            "github_installation_id": 987654,
            "account_login": "global-finbank",
            "account_type": "Organization",
            "avatar_url": "https://avatars.githubusercontent.com/u/987654",
            "repository_selection": "selected",
            "is_active": True,
        }
    )
    list_repos = AsyncMock(
        return_value=[
            {
                "github_repo_id": 112233,
                "full_name": "global-finbank/transaction-rules",
                "default_branch": "main",
                "private": True,
                "html_url": "https://github.com/global-finbank/transaction-rules",
            },
            {
                "github_repo_id": 445566,
                "full_name": "global-finbank/kyc-policies",
                "default_branch": "main",
                "private": True,
                "html_url": "https://github.com/global-finbank/kyc-policies",
            },
        ]
    )
    delete_inst = AsyncMock(return_value=None)
    exchange_oauth_inst = AsyncMock(return_value={987654})

    monkeypatch.setattr(github_provider, "get_installation", get_inst)
    monkeypatch.setattr(github_provider, "list_installation_repositories", list_repos)
    monkeypatch.setattr(github_provider, "delete_installation", delete_inst)
    monkeypatch.setattr(
        github_provider,
        "exchange_oauth_code_and_list_installation_ids",
        exchange_oauth_inst,
    )

    return {
        "get_installation": get_inst,
        "list_installation_repositories": list_repos,
        "delete_installation": delete_inst,
        "exchange_oauth_code_and_list_installation_ids": exchange_oauth_inst,
    }


@pytest.fixture(autouse=True)
def mock_temporal(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    fake_handle = MagicMock()
    fake_handle.signal = AsyncMock(return_value=None)
    fake_handle.cancel = AsyncMock(return_value=None)
    fake_handle.describe = AsyncMock(
        return_value=SimpleNamespace(
            raw_description=SimpleNamespace(pending_activities=[])
        )
    )

    fake_client = MagicMock()
    fake_client.start_workflow = AsyncMock(return_value=None)
    fake_client.get_workflow_handle = MagicMock(return_value=fake_handle)

    get_client_mock = AsyncMock(return_value=fake_client)
    monkeypatch.setattr(temporal_provider, "get_temporal_client", get_client_mock)
    return get_client_mock


@pytest.fixture
def auth_headers() -> dict[str, str]:
    return {"Authorization": "Bearer mock-token-clerk_user_1"}


@pytest.fixture
def other_auth_headers() -> dict[str, str]:
    return {"Authorization": "Bearer mock-token-clerk_user_2"}
