import re
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlsplit
from uuid import UUID

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from app.core.errors import (
    ConflictError,
    DependencyUnavailable,
    ErrorCode,
    McpServerNotFound,
    ValidationFailed,
)
from app.core.security import (
    decrypt_mcp_secret_payload,
    encrypt_mcp_secret_payload,
    validate_external_http_url,
)
from app.infrastructure.providers import mcp as mcp_provider
from app.infrastructure.providers.mcp import McpAuthError, McpConnectionError
from app.models.mcp import (
    McpAuthConfigInput,
    McpAuthType,
    McpServer,
    McpServerCreate,
    McpServerRead,
    McpServerStatus,
    McpServerTestResponse,
    McpServerUpdate,
)
from app.services import auth_service

_HEADER_NAME_RE = re.compile(r"^[A-Za-z0-9-]+$")
_DISALLOWED_HEADER_NAMES = frozenset(
    {
        "host",
        "content-length",
        "transfer-encoding",
        "connection",
        "upgrade",
    }
)


def _secret_hint(secret: str) -> str:
    if len(secret) >= 4:
        return f"••••{secret[-4:]}"
    return "••••"


def _validate_url_or_raise(url: str, *, field_name: str) -> str:
    try:
        return validate_external_http_url(url)
    except ValueError as exc:
        raise ValidationFailed(
            "Please enter a valid external HTTPS endpoint URL.",
            code=ErrorCode.MCP_UNSAFE_URL,
            context={"field": field_name, "reason": str(exc)},
        ) from exc


def _resolve_server_name(raw_name: str | None, validated_url: str) -> str:
    cleaned = (raw_name or "").strip()
    if cleaned:
        return cleaned[:120]
    hostname = urlsplit(validated_url).hostname or "MCP Server"
    return hostname[:120]


def _encrypt_or_raise(secret_payload: dict[str, Any]) -> str:
    try:
        return encrypt_mcp_secret_payload(secret_payload)
    except RuntimeError as exc:
        raise DependencyUnavailable(
            "Credential storage is temporarily unavailable.",
            code=ErrorCode.MCP_ENCRYPTION_UNAVAILABLE,
            context={"reason": str(exc)},
        ) from exc


def _decrypt_or_raise(ciphertext: str | None) -> dict[str, Any]:
    if not ciphertext:
        return {}
    try:
        return decrypt_mcp_secret_payload(ciphertext)
    except RuntimeError as exc:
        raise DependencyUnavailable(
            "Credential storage is temporarily unavailable.",
            code=ErrorCode.MCP_ENCRYPTION_UNAVAILABLE,
            context={"reason": str(exc)},
        ) from exc
    except ValueError as exc:
        raise DependencyUnavailable(
            "Stored MCP credentials could not be read.",
            code=ErrorCode.MCP_ENCRYPTION_UNAVAILABLE,
            context={"reason": str(exc)},
        ) from exc


async def resolve_server_auth_headers(server: McpServer) -> dict[str, str]:
    """Decrypts stored credentials and resolves outbound HTTP auth headers for an MCP server."""
    secrets = _decrypt_or_raise(server.encrypted_auth_config)
    return await mcp_provider.build_mcp_auth_headers(
        server.auth_type,
        server.auth_metadata,
        secrets,
    )


def _build_auth_storage(
    auth_type: McpAuthType,
    auth_config: McpAuthConfigInput | None,
    *,
    existing_auth_type: McpAuthType | None = None,
    existing_metadata: dict[str, Any] | None = None,
    existing_encrypted: str | None = None,
) -> tuple[dict[str, Any], str | None]:
    same_auth_type = existing_auth_type == auth_type and existing_encrypted is not None
    prev_meta = existing_metadata if same_auth_type and existing_metadata else {}
    cfg = auth_config or McpAuthConfigInput()

    if auth_type == McpAuthType.NONE:
        return {}, None

    if auth_type == McpAuthType.BEARER:
        token = (cfg.token or "").strip()
        if token:
            return {"token_hint": _secret_hint(token)}, _encrypt_or_raise(
                {"token": token}
            )
        if same_auth_type:
            return dict(prev_meta), existing_encrypted
        raise ValidationFailed("Bearer token is required.")

    if auth_type == McpAuthType.API_KEY:
        header_name = (cfg.header_name or prev_meta.get("header_name") or "").strip()
        if (
            not header_name
            or not _HEADER_NAME_RE.match(header_name)
            or header_name.lower() in _DISALLOWED_HEADER_NAMES
        ):
            raise ValidationFailed("Enter a valid custom HTTP header name.")

        api_key = (cfg.api_key or "").strip()
        if api_key:
            return (
                {"header_name": header_name, "key_hint": _secret_hint(api_key)},
                _encrypt_or_raise({"api_key": api_key}),
            )
        if same_auth_type:
            updated_meta = dict(prev_meta)
            updated_meta["header_name"] = header_name
            return updated_meta, existing_encrypted
        raise ValidationFailed("API key value is required.")

    if auth_type == McpAuthType.OAUTH_CLIENT_CREDENTIALS:
        token_url_raw = (cfg.token_url or prev_meta.get("token_url") or "").strip()
        if not token_url_raw:
            raise ValidationFailed("OAuth token URL is required.")
        token_url = _validate_url_or_raise(token_url_raw, field_name="token_url")

        client_id = (cfg.client_id or prev_meta.get("client_id") or "").strip()
        if not client_id:
            raise ValidationFailed("OAuth client ID is required.")

        scope = (
            cfg.scope.strip()
            if cfg.scope is not None
            else str(prev_meta.get("scope") or "").strip()
        ) or None
        audience = (
            cfg.audience.strip()
            if cfg.audience is not None
            else str(prev_meta.get("audience") or "").strip()
        ) or None

        client_secret = (cfg.client_secret or "").strip()
        metadata: dict[str, Any] = {
            "token_url": token_url,
            "client_id": client_id,
        }
        if scope:
            metadata["scope"] = scope
        if audience:
            metadata["audience"] = audience

        if client_secret:
            metadata["secret_hint"] = _secret_hint(client_secret)
            return metadata, _encrypt_or_raise({"client_secret": client_secret})
        if same_auth_type:
            if "secret_hint" in prev_meta:
                metadata["secret_hint"] = prev_meta["secret_hint"]
            return metadata, existing_encrypted
        raise ValidationFailed("OAuth client secret is required.")

    raise ValidationFailed("Unsupported MCP authentication type.")


async def get_team_mcp_server(
    db: AsyncSession,
    *,
    server_id: UUID,
    team_id: str,
) -> McpServer:
    stmt = select(McpServer).where(
        col(McpServer.id) == server_id,
        col(McpServer.team_id) == team_id,
    )
    server = (await db.execute(stmt)).scalar_one_or_none()
    if server is None:
        raise McpServerNotFound(str(server_id))
    return server


async def create_mcp_server(
    db: AsyncSession,
    *,
    team_id: str,
    user_id: str,
    payload: McpServerCreate,
) -> McpServer:
    """Validates endpoint URL, encrypts MCP credentials, and stores the team connection."""
    validated_url = _validate_url_or_raise(payload.url, field_name="url")
    resolved_name = _resolve_server_name(payload.name, validated_url)
    auth_metadata, encrypted_auth_config = _build_auth_storage(
        payload.auth_type,
        payload.auth_config,
    )

    def _build_server() -> McpServer:
        return McpServer(
            team_id=team_id,
            created_by_id=user_id,
            name=resolved_name,
            url=validated_url,
            transport=payload.transport,
            auth_type=payload.auth_type,
            encrypted_auth_config=encrypted_auth_config,
            auth_metadata=auth_metadata,
            is_active=payload.is_active,
            status=McpServerStatus.UNTESTED,
        )

    def _conflict_error() -> ConflictError:
        return ConflictError(
            "An MCP server with this name already exists in your team.",
            code=ErrorCode.MCP_SERVER_CONFLICT,
            context={"team_id": team_id, "name": resolved_name},
        )

    server = _build_server()
    try:
        async with db.begin_nested():
            db.add(server)
            await db.flush()
    except IntegrityError as exc:
        existing_id = (
            await db.execute(
                select(col(McpServer.id)).where(
                    col(McpServer.team_id) == team_id,
                    col(McpServer.name) == resolved_name,
                )
            )
        ).scalar_one_or_none()
        if existing_id is not None:
            raise _conflict_error() from exc

        await auth_service.ensure_user_and_team_exist(
            db, user_id=user_id, team_id=team_id
        )
        server = _build_server()
        try:
            async with db.begin_nested():
                db.add(server)
                await db.flush()
        except IntegrityError as retry_exc:
            raise _conflict_error() from retry_exc

    await db.refresh(server)
    return server


async def update_mcp_server(
    db: AsyncSession,
    *,
    team_id: str,
    server_id: UUID,
    payload: McpServerUpdate,
) -> McpServer:
    """Updates MCP endpoint, metadata, or rotated credentials for a team connection."""
    server = await get_team_mcp_server(db, server_id=server_id, team_id=team_id)

    fields_set = payload.model_fields_set
    connection_changed = False

    if "name" in fields_set and payload.name is not None:
        server.name = payload.name.strip()[:120]

    if "url" in fields_set and payload.url is not None:
        server.url = _validate_url_or_raise(payload.url, field_name="url")
        connection_changed = True

    if "transport" in fields_set and payload.transport is not None:
        server.transport = payload.transport
        connection_changed = True

    if "is_active" in fields_set and payload.is_active is not None:
        server.is_active = payload.is_active

    if "auth_type" in fields_set or "auth_config" in fields_set:
        next_auth_type = payload.auth_type or server.auth_type
        metadata, encrypted = _build_auth_storage(
            next_auth_type,
            payload.auth_config,
            existing_auth_type=server.auth_type,
            existing_metadata=server.auth_metadata,
            existing_encrypted=server.encrypted_auth_config,
        )
        server.auth_type = next_auth_type
        server.auth_metadata = metadata
        server.encrypted_auth_config = encrypted
        connection_changed = True

    if connection_changed:
        server.status = McpServerStatus.UNTESTED
        server.last_error_code = None

    server.updated_at = datetime.now(UTC)

    try:
        await db.flush()
    except IntegrityError as exc:
        raise ConflictError(
            "An MCP server with this name already exists in your team.",
            code=ErrorCode.MCP_SERVER_CONFLICT,
            context={"team_id": team_id, "server_id": str(server_id)},
        ) from exc

    await db.refresh(server)
    return server


async def test_mcp_server(
    db: AsyncSession,
    *,
    team_id: str,
    server_id: UUID,
) -> McpServerTestResponse:
    """Tests live MCP handshake and dynamic tool discovery, persisting server health."""
    server = await get_team_mcp_server(db, server_id=server_id, team_id=team_id)
    now = datetime.now(UTC)
    server.last_tested_at = now
    server.updated_at = now

    try:
        headers = await resolve_server_auth_headers(server)
        inspection = await mcp_provider.inspect_mcp_server(
            url=server.url,
            transport=server.transport,
            headers=headers,
        )
    except McpAuthError:
        server.status = McpServerStatus.FAILED
        server.last_error_code = str(ErrorCode.MCP_AUTH_FAILED)
        await db.flush()
        await db.refresh(server)
        return McpServerTestResponse(server=McpServerRead.model_validate(server))
    except (McpConnectionError, ValueError):
        server.status = McpServerStatus.FAILED
        server.last_error_code = str(ErrorCode.MCP_CONNECTION_FAILED)
        await db.flush()
        await db.refresh(server)
        return McpServerTestResponse(server=McpServerRead.model_validate(server))

    server.status = McpServerStatus.CONNECTED
    server.last_error_code = None
    await db.flush()
    await db.refresh(server)

    return McpServerTestResponse(
        server=McpServerRead.model_validate(server),
        server_name=inspection.server_name,
        server_version=inspection.server_version,
        tools=inspection.tools,
    )
