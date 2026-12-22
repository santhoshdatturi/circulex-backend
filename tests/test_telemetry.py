import logging
from collections.abc import AsyncGenerator
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import APIRouter
from httpx import ASGITransport, AsyncClient
from opentelemetry import trace
from opentelemetry.instrumentation.botocore import BotocoreInstrumentor
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.instrumentation.logging import LoggingInstrumentor
from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind, StatusCode
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool
from sqlmodel import SQLModel
from temporalio.contrib.opentelemetry import TracingInterceptor

from app.core.config import Settings, settings
from app.core.errors import ErrorCode, InternalOperationFailed
from app.core.telemetry import (
    _parse_otlp_headers,
    _resolve_traces_endpoint,
    setup_telemetry,
    shutdown_telemetry,
)
from app.infrastructure.database import get_db_session
from app.infrastructure.providers import temporal as temporal_provider
from app.main import create_app


def uninstrument_telemetry_for_tests() -> None:
    shutdown_telemetry()
    for instrumentor in (
        SQLAlchemyInstrumentor(),
        BotocoreInstrumentor(),
        HTTPXClientInstrumentor(),
        LoggingInstrumentor(),
    ):
        if instrumentor.is_instrumented_by_opentelemetry:
            instrumentor.uninstrument()


@pytest.fixture(autouse=True)
def mock_temporal() -> None:
    """Disables conftest's autouse Temporal mock so this module tests real client wiring."""
    return


def test_setup_telemetry_noop_when_disabled(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "OTEL_ENABLED", False)
    assert setup_telemetry(service_name="circulex-test") is False


def test_otel_sample_rate_validation() -> None:
    with pytest.raises(ValueError, match="OTEL_TRACES_SAMPLE_RATE"):
        Settings(OTEL_TRACES_SAMPLE_RATE=1.5)
    with pytest.raises(ValueError, match="OTEL_TRACES_SAMPLE_RATE"):
        Settings(OTEL_TRACES_SAMPLE_RATE=-0.1)


async def test_fastapi_sql_dependencies_and_error_tracing(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    exporter = InMemorySpanExporter()
    local_engine = create_async_engine(
        "sqlite+aiosqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
        execution_options={"schema_translate_map": {"pricing": None}},
    )
    async with local_engine.begin() as conn:
        await conn.run_sync(SQLModel.metadata.create_all)

    local_session_factory = async_sessionmaker(
        bind=local_engine,
        class_=AsyncSession,
        expire_on_commit=False,
        autocommit=False,
        autoflush=False,
    )

    monkeypatch.setattr(settings, "OTEL_ENABLED", True)
    monkeypatch.setattr(settings, "OTEL_TRACES_SAMPLE_RATE", 1.0)

    test_app = None
    try:
        assert (
            setup_telemetry(
                service_name="circulex-api-test",
                db_engine=local_engine,
                span_exporter=exporter,
            )
            is True
        )

        test_app = create_app()

        async def override_get_db() -> AsyncGenerator[AsyncSession, None]:
            async with local_session_factory() as session:
                yield session

        test_app.dependency_overrides[get_db_session] = override_get_db

        debug_router = APIRouter()

        @debug_router.get("/_test/boom")
        async def trigger_boom() -> dict[str, str]:
            raise InternalOperationFailed(
                "Operation failed.",
                context={"secret_detail": "must_not_leak"},
            )

        test_app.include_router(debug_router)

        headers = {"Authorization": "Bearer mock-token-user_otel|org_otel|org:admin"}
        async with AsyncClient(
            transport=ASGITransport(app=test_app, raise_app_exceptions=False),
            base_url="http://test",
        ) as ac:
            health_resp = await ac.get("/health")
            assert health_resp.status_code == 200
            assert exporter.get_finished_spans() == ()

            with caplog.at_level(logging.INFO):
                list_resp = await ac.get("/v1/circulars", headers=headers)
            assert list_resp.status_code == 200

            boom_resp = await ac.get("/_test/boom")
            assert boom_resp.status_code == 500
            assert "must_not_leak" not in boom_resp.text

        finished = exporter.get_finished_spans()
        server_spans = [s for s in finished if s.kind == SpanKind.SERVER]
        sql_spans = [
            s
            for s in finished
            if s.kind == SpanKind.CLIENT
            and (s.attributes or {}).get("db.system") == "sqlite"
        ]

        circulars_span = next(
            s
            for s in server_spans
            if (s.attributes or {}).get("http.route") == "/v1/circulars"
        )
        assert circulars_span.attributes is not None
        assert circulars_span.attributes.get("circulex.team_id") == "org_otel"
        assert circulars_span.attributes.get("circulex.user_id") == "user_otel"
        assert (
            circulars_span.resource.attributes.get("service.name")
            == "circulex-api-test"
        )

        circulars_sql = [
            s
            for s in sql_spans
            if s.parent is not None
            and s.parent.span_id == circulars_span.context.span_id
            and "SELECT" in str((s.attributes or {}).get("db.statement", ""))
        ]
        assert len(circulars_sql) >= 1
        assert all(
            s.end_time is not None
            and s.start_time is not None
            and s.end_time > s.start_time
            for s in circulars_sql
        )

        boom_span = next(
            s
            for s in server_spans
            if (s.attributes or {}).get("http.route") == "/_test/boom"
        )
        assert boom_span.attributes is not None
        assert boom_span.attributes.get("error.code") == str(
            ErrorCode.INTERNAL_OPERATION_FAILED
        )
        assert boom_span.attributes.get("http.response.status_code") == 500
        assert boom_span.status.status_code == StatusCode.ERROR

        caplog.clear()
        with (
            trace.get_tracer("test.logging").start_as_current_span("log-span"),
            caplog.at_level(logging.INFO, logger="test.logging"),
        ):
            logging.getLogger("test.logging").info("correlated log")
        assert len(caplog.records) == 1
        assert hasattr(caplog.records[0], "otelTraceID")
        assert str(caplog.records[0].otelTraceID) != "0"
    finally:
        if test_app is not None:
            FastAPIInstrumentor.uninstrument_app(test_app)
        uninstrument_telemetry_for_tests()
        await local_engine.dispose()


async def test_temporal_client_uses_tracing_interceptor_when_enabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "OTEL_ENABLED", True)
    monkeypatch.setattr(temporal_provider, "_client", None)

    connect_mock = AsyncMock(return_value=object())
    with patch.object(temporal_provider.Client, "connect", connect_mock):
        await temporal_provider.get_temporal_client()

    connect_mock.assert_awaited_once()
    interceptors = connect_mock.call_args.kwargs["interceptors"]
    assert len(interceptors) == 1
    assert isinstance(interceptors[0], TracingInterceptor)
    monkeypatch.setattr(temporal_provider, "_client", None)


def test_resolve_traces_endpoint_and_headers_for_grafana_cloud() -> None:
    assert _resolve_traces_endpoint("") == "http://localhost:4318/v1/traces"
    assert (
        _resolve_traces_endpoint(
            "https://otlp-gateway-prod-ap-south-1.grafana.net/otlp"
        )
        == "https://otlp-gateway-prod-ap-south-1.grafana.net/otlp/v1/traces"
    )
    assert (
        _resolve_traces_endpoint(
            "https://otlp-gateway-prod-ap-south-1.grafana.net/otlp/v1/traces/"
        )
        == "https://otlp-gateway-prod-ap-south-1.grafana.net/otlp/v1/traces"
    )

    assert _parse_otlp_headers("") is None
    assert _parse_otlp_headers("Authorization=Basic abc123==") == {
        "Authorization": "Basic abc123=="
    }
    assert _parse_otlp_headers("Authorization=Basic%20abc123%3D%3D,x-scope=prod") == {
        "Authorization": "Basic abc123==",
        "x-scope": "prod",
    }
    with pytest.raises(ValueError, match="key=value"):
        _parse_otlp_headers("invalid-header-without-equals")


async def test_setup_telemetry_configures_http_otlp_exporter_for_grafana_cloud(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    local_engine = create_async_engine(
        "sqlite+aiosqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
        execution_options={"schema_translate_map": {"pricing": None}},
    )
    monkeypatch.setattr(settings, "OTEL_ENABLED", True)
    monkeypatch.setattr(
        settings,
        "OTEL_EXPORTER_OTLP_ENDPOINT",
        "https://otlp-gateway-prod-ap-south-1.grafana.net/otlp",
    )
    monkeypatch.setattr(
        settings,
        "OTEL_EXPORTER_OTLP_HEADERS",
        "Authorization=Basic dXNlcjp0b2tlbg==",
    )

    try:
        with patch("app.core.telemetry.OTLPSpanExporter") as exporter_cls:
            exporter_cls.return_value = InMemorySpanExporter()
            assert (
                setup_telemetry(
                    service_name="circulex-api-test",
                    db_engine=local_engine,
                )
                is True
            )

        exporter_cls.assert_called_once_with(
            endpoint="https://otlp-gateway-prod-ap-south-1.grafana.net/otlp/v1/traces",
            headers={"Authorization": "Basic dXNlcjp0b2tlbg=="},
        )
    finally:
        uninstrument_telemetry_for_tests()
        await local_engine.dispose()
