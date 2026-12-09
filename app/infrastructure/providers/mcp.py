from dataclasses import dataclass
from typing import Any

import httpx
from mcp import ClientSession
from mcp.client.streamable_http import create_mcp_http_client, streamable_http_client

from app.core.security import validate_external_http_url
from app.models.mcp import McpAuthType, McpToolInfo, McpTransport


class McpAuthError(Exception):
    """Raised when OAuth token exchange or MCP server auth fails."""


class McpConnectionError(Exception):
    """Raised when connecting to or inspecting a remote MCP server fails."""


@dataclass
class McpInspectionResult:
    server_name: str | None
    server_version: str | None
    tools: list[McpToolInfo]


async def _fetch_oauth_client_credentials_token(
    metadata: dict[str, Any],
    secrets: dict[str, Any],
) -> str:
    token_url_raw = str(metadata.get("token_url") or "")
    client_id = str(metadata.get("client_id") or "")
    client_secret = str(secrets.get("client_secret") or "")
    if not token_url_raw or not client_id or not client_secret:
        raise McpAuthError("Incomplete OAuth client credentials.")

    token_url = validate_external_http_url(token_url_raw)
    form_data: dict[str, str] = {
        "grant_type": "client_credentials",
        "client_id": client_id,
        "client_secret": client_secret,
    }
    if metadata.get("scope"):
        form_data["scope"] = str(metadata["scope"])
    if metadata.get("audience"):
        form_data["audience"] = str(metadata["audience"])

    try:
        async with httpx.AsyncClient(timeout=15.0, follow_redirects=False) as client:
            resp = await client.post(
                token_url,
                data=form_data,
                headers={"Accept": "application/json"},
            )
    except httpx.HTTPError as exc:
        raise McpConnectionError("Failed to contact OAuth token endpoint.") from exc

    if resp.status_code in (400, 401, 403):
        raise McpAuthError(
            f"OAuth token endpoint rejected credentials with status {resp.status_code}."
        )
    if resp.status_code >= 400:
        raise McpConnectionError(
            f"OAuth token endpoint returned status {resp.status_code}."
        )

    try:
        payload = resp.json()
    except ValueError as exc:
        raise McpConnectionError(
            "OAuth token endpoint returned non-JSON body."
        ) from exc

    access_token = payload.get("access_token") if isinstance(payload, dict) else None
    if not isinstance(access_token, str) or not access_token:
        raise McpAuthError("OAuth token response missing access_token.")
    return access_token


async def build_mcp_auth_headers(
    auth_type: McpAuthType,
    metadata: dict[str, Any],
    secrets: dict[str, Any],
) -> dict[str, str]:
    """Resolves HTTP headers needed to authenticate to a remote MCP endpoint."""
    if auth_type == McpAuthType.NONE:
        return {}
    if auth_type == McpAuthType.BEARER:
        token = str(secrets.get("token") or "")
        if not token:
            raise McpAuthError("Missing bearer token.")
        return {"Authorization": f"Bearer {token}"}
    if auth_type == McpAuthType.API_KEY:
        header_name = str(metadata.get("header_name") or "")
        api_key = str(secrets.get("api_key") or "")
        if not header_name or not api_key:
            raise McpAuthError("Missing API key header configuration.")
        return {header_name: api_key}
    if auth_type == McpAuthType.OAUTH_CLIENT_CREDENTIALS:
        access_token = await _fetch_oauth_client_credentials_token(metadata, secrets)
        return {"Authorization": f"Bearer {access_token}"}
    raise McpAuthError(f"Unsupported auth type: {auth_type}")


def _iter_exceptions(exc: BaseException) -> list[BaseException]:
    if isinstance(exc, BaseExceptionGroup):
        items: list[BaseException] = []
        for sub in exc.exceptions:
            items.extend(_iter_exceptions(sub))
        return items
    return [exc]


async def inspect_mcp_server(
    *,
    url: str,
    transport: McpTransport,
    headers: dict[str, str],
) -> McpInspectionResult:
    """Connects to a remote MCP server, runs initialize + tools/list, and returns metadata."""
    if transport != McpTransport.STREAMABLE_HTTP:
        raise McpConnectionError(f"Unsupported MCP transport: {transport}")

    validated_url = validate_external_http_url(url)
    auth_error_status: list[int] = []

    async def _capture_auth_status(response: Any) -> None:
        if response.status_code in (401, 403):
            auth_error_status.append(int(response.status_code))

    try:
        async with create_mcp_http_client(headers=headers) as http_client:
            http_client.event_hooks["response"].append(_capture_auth_status)
            async with (
                streamable_http_client(
                    validated_url,
                    http_client=http_client,
                ) as (read_stream, write_stream),
                ClientSession(read_stream, write_stream) as session,
            ):
                init_result = await session.initialize()
                tools_result = await session.list_tools()
    except Exception as exc:
        if auth_error_status:
            raise McpAuthError(
                f"MCP endpoint rejected auth ({auth_error_status[-1]})."
            ) from exc
        for sub in _iter_exceptions(exc):
            status_code = getattr(getattr(sub, "response", None), "status_code", None)
            if status_code in (401, 403):
                raise McpAuthError(
                    f"MCP endpoint rejected auth ({status_code})."
                ) from exc
            if isinstance(status_code, int) and status_code >= 400:
                raise McpConnectionError(
                    f"MCP endpoint returned HTTP {status_code}."
                ) from exc
            msg = str(sub).lower()
            if "401" in msg or "403" in msg or "unauthorized" in msg:
                raise McpAuthError("MCP server rejected authentication.") from exc
        raise McpConnectionError("Failed to connect to MCP server.") from exc

    server_info = getattr(init_result, "server_info", None) or getattr(
        init_result, "serverInfo", None
    )
    server_name = getattr(server_info, "name", None) if server_info else None
    server_version = getattr(server_info, "version", None) if server_info else None
    raw_tools = getattr(tools_result, "tools", []) or []
    tools = [
        McpToolInfo(
            name=str(getattr(tool, "name", "")),
            description=getattr(tool, "description", None),
        )
        for tool in raw_tools
        if getattr(tool, "name", None)
    ]

    return McpInspectionResult(
        server_name=server_name,
        server_version=server_version,
        tools=tools,
    )
