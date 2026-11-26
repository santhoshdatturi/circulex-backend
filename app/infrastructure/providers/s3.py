from contextlib import asynccontextmanager
from typing import Any, AsyncGenerator

import aioboto3
from botocore.config import Config

from app.core.config import settings

_session: aioboto3.Session | None = None
_client: Any | None = None
_client_context: Any | None = None


def _get_client_kwargs() -> dict[str, Any]:
    endpoint_url = settings.AWS_S3_ENDPOINT_URL
    addressing_style = "auto" if endpoint_url else "virtual"
    if not endpoint_url and settings.AWS_REGION:
        endpoint_url = f"https://s3.{settings.AWS_REGION}.amazonaws.com"

    kwargs: dict[str, Any] = {
        "config": Config(
            s3={"addressing_style": addressing_style},
            signature_version="s3v4",
        ),
    }
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
    if settings.AWS_REGION:
        kwargs["region_name"] = settings.AWS_REGION
    return kwargs


def get_s3_session() -> aioboto3.Session:
    """Returns a cached aioboto3 Session configured with AWS credentials."""
    global _session
    if _session is None:
        session_kwargs: dict[str, Any] = {}
        if settings.AWS_ACCESS_KEY_ID:
            session_kwargs["aws_access_key_id"] = settings.AWS_ACCESS_KEY_ID
        if settings.AWS_SECRET_ACCESS_KEY:
            session_kwargs["aws_secret_access_key"] = settings.AWS_SECRET_ACCESS_KEY
        if settings.AWS_REGION:
            session_kwargs["region_name"] = settings.AWS_REGION
        _session = aioboto3.Session(**session_kwargs)
    return _session


async def init_s3_client() -> None:
    """Initializes a shared persistent S3 client for connection pooling."""
    global _client, _client_context
    if _client is None:
        session = get_s3_session()
        _client_context = session.client("s3", **_get_client_kwargs())
        _client = await _client_context.__aenter__()


async def close_s3_client() -> None:
    """Closes the shared persistent S3 client."""
    global _client, _client_context
    if _client_context is not None:
        await _client_context.__aexit__(None, None, None)
        _client_context = None
        _client = None


@asynccontextmanager
async def get_s3_client() -> AsyncGenerator[Any, None]:
    """
    Asynchronous context manager providing an active S3 client.
    Uses the pooled persistent client if initialized; otherwise creates a transient client.
    """
    if _client is not None:
        yield _client
    else:
        session = get_s3_session()
        async with session.client("s3", **_get_client_kwargs()) as client:
            yield client


def get_s3_base_url() -> str:
    """Returns the public base URL for objects stored in S3."""
    if settings.AWS_S3_ENDPOINT_URL:
        return (
            f"{settings.AWS_S3_ENDPOINT_URL.rstrip('/')}/{settings.AWS_S3_BUCKET_NAME}"
        )
    return (
        f"https://{settings.AWS_S3_BUCKET_NAME}.s3.{settings.AWS_REGION}.amazonaws.com"
    )
