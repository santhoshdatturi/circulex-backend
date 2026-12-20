import logging
import urllib.parse
from collections.abc import Mapping

from fastapi import FastAPI
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.botocore import BotocoreInstrumentor
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.instrumentation.instrumentor import BaseInstrumentor
from opentelemetry.instrumentation.logging import LoggingInstrumentor
from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import (
    BatchSpanProcessor,
    SimpleSpanProcessor,
    SpanExporter,
)
from opentelemetry.sdk.trace.sampling import ParentBased, TraceIdRatioBased
from opentelemetry.trace import Status, StatusCode
from sqlalchemy.ext.asyncio import AsyncEngine

from app.core.config import settings

_initialized = False
_tracer_provider: TracerProvider | None = None


def _resolve_traces_endpoint(raw_endpoint: str) -> str:
    endpoint = raw_endpoint.strip().rstrip("/")
    if not endpoint:
        return "http://localhost:4318/v1/traces"
    if endpoint.endswith("/v1/traces"):
        return endpoint
    return f"{endpoint}/v1/traces"


def _parse_otlp_headers(raw_headers: str) -> dict[str, str] | None:
    cleaned = raw_headers.strip()
    if not cleaned:
        return None
    headers: dict[str, str] = {}
    for pair in cleaned.split(","):
        item = pair.strip()
        if not item:
            continue
        if "=" not in item:
            raise ValueError(
                "OTEL_EXPORTER_OTLP_HEADERS entries must use 'key=value' format."
            )
        key, value = item.split("=", 1)
        key_clean = key.strip()
        if not key_clean:
            raise ValueError("OTEL_EXPORTER_OTLP_HEADERS header name cannot be empty.")
        headers[key_clean] = urllib.parse.unquote(value.strip())
    return headers or None


def _instrument_once(instrumentor: BaseInstrumentor, **kwargs: object) -> None:
    if not instrumentor.is_instrumented_by_opentelemetry:
        instrumentor.instrument(**kwargs)


def setup_telemetry(
    *,
    service_name: str = "circulex-backend",
    db_engine: AsyncEngine | None = None,
    span_exporter: SpanExporter | None = None,
) -> bool:
    """
    Initializes OpenTelemetry tracing, log correlation, and library auto-instrumentation.
    No-ops when OTEL_ENABLED is False. Returns True if initialization ran.
    """
    global _initialized, _tracer_provider
    if _initialized or not settings.OTEL_ENABLED:
        return False

    resource = Resource.create(
        {
            "service.name": service_name,
            "deployment.environment": str(settings.ENV),
        }
    )

    sampler = ParentBased(TraceIdRatioBased(settings.OTEL_TRACES_SAMPLE_RATE))
    provider = TracerProvider(resource=resource, sampler=sampler)
    if span_exporter is not None:
        provider.add_span_processor(SimpleSpanProcessor(span_exporter))
    else:
        provider.add_span_processor(
            BatchSpanProcessor(
                OTLPSpanExporter(
                    endpoint=_resolve_traces_endpoint(
                        settings.OTEL_EXPORTER_OTLP_ENDPOINT
                    ),
                    headers=_parse_otlp_headers(settings.OTEL_EXPORTER_OTLP_HEADERS),
                )
            )
        )

    trace.set_tracer_provider(provider)
    _tracer_provider = provider

    _instrument_once(
        LoggingInstrumentor(),
        set_logging_format=True,
        log_level=logging.INFO,
    )
    _instrument_once(HTTPXClientInstrumentor())
    _instrument_once(BotocoreInstrumentor())
    if db_engine is not None:
        _instrument_once(
            SQLAlchemyInstrumentor(),
            engine=db_engine.sync_engine,
            enable_commenter=settings.OTEL_SQL_COMMENTER_ENABLED,
            skip_dep_check=True,
        )

    _initialized = True
    return True


def instrument_fastapi_app(application: FastAPI) -> None:
    """Attaches OpenTelemetry server request tracing to a FastAPI application."""
    if not settings.OTEL_ENABLED:
        return
    FastAPIInstrumentor.instrument_app(
        application,
        excluded_urls=r"/health$,https?://[^/]+/$",
        exclude_spans=["receive", "send"],
    )


def shutdown_telemetry() -> None:
    """Flushes and shuts down the active OpenTelemetry TracerProvider."""
    global _initialized, _tracer_provider
    if not _initialized:
        return
    if _tracer_provider is not None:
        _tracer_provider.shutdown()
        _tracer_provider = None
    _initialized = False


def set_span_attributes(attributes: Mapping[str, str | int | float | bool]) -> None:
    """Sets non-sensitive attributes on the current active span, if recording."""
    span = trace.get_current_span()
    if not span.is_recording():
        return
    for key, value in attributes.items():
        span.set_attribute(key, value)


def record_span_error(
    exc: BaseException,
    *,
    code: str,
    status_code: int,
) -> None:
    """Records error metadata on the current active span without leaking internals."""
    span = trace.get_current_span()
    if not span.is_recording():
        return
    span.set_attribute("error.code", code)
    span.set_attribute("http.response.status_code", status_code)
    if status_code >= 500:
        span.record_exception(exc)
        span.set_status(Status(StatusCode.ERROR, code))
