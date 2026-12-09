from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from cryptography.fernet import Fernet
from httpx import AsyncClient
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.errors import ErrorCode
from app.core.security import decrypt_mcp_secret_payload
from app.infrastructure.providers import mcp as mcp_provider
from app.infrastructure.providers.mcp import (
    McpAuthError,
    McpInspectionResult,
)
from app.models.mcp import McpServer, McpToolInfo

API = settings.API_V1_STR


async def test_mcp_servers_rbac_ssrf_encryption_and_live_inspection(
    client: AsyncClient,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    test_key = Fernet.generate_key().decode("ascii")
    monkeypatch.setattr(settings, "MCP_ENCRYPTION_KEYS", test_key)
    monkeypatch.setattr(settings, "ENV", "production")
    monkeypatch.setattr(
        "app.core.security._resolve_host_ips",
        lambda host, _port: (
            ["169.254.169.254"]
            if host == "rebind.bank.example.com"
            else ["93.184.216.34"]
        ),
    )

    admin_headers = {
        "Authorization": "Bearer mock-token-mcp_admin|org_bank_mcp|org:admin"
    }
    analyst_headers = {
        "Authorization": "Bearer mock-token-mcp_analyst|org_bank_mcp|org:analyst"
    }
    other_team_headers = {
        "Authorization": "Bearer mock-token-other_admin|org_other_bank|org:admin"
    }

    # 1. Non-admin cannot create MCP server
    forbidden = await client.post(
        f"{API}/mcp-servers",
        headers=analyst_headers,
        json={
            "name": "Core Banking",
            "url": "https://mcp.bank.example.com/mcp",
            "auth_type": "bearer",
            "auth_config": {"token": "secret-token-9999"},
        },
    )
    assert forbidden.status_code == 403

    # 2. SSRF & non-HTTPS endpoints rejected cleanly
    for bad_url in (
        "http://mcp.bank.example.com/mcp",
        "https://169.254.169.254/latest/meta-data",
        "https://10.0.0.12/mcp",
        "https://localhost:8443/mcp",
        "https://rebind.bank.example.com/mcp",
    ):
        ssrf_resp = await client.post(
            f"{API}/mcp-servers",
            headers=admin_headers,
            json={
                "name": "Blocked Server",
                "url": bad_url,
                "auth_type": "none",
            },
        )
        assert ssrf_resp.status_code == 400
        assert ssrf_resp.json()["error"]["code"] == str(ErrorCode.MCP_UNSAFE_URL)

    # 3. Create OAuth client_credentials server -> stored encrypted, response masked
    create_resp = await client.post(
        f"{API}/mcp-servers",
        headers=admin_headers,
        json={
            "name": "Core Banking MCP",
            "url": "https://mcp.bank.example.com/mcp",
            "auth_type": "oauth_client_credentials",
            "auth_config": {
                "token_url": "https://auth.bank.example.com/oauth/token",
                "client_id": "circulex-ec2",
                "client_secret": "super-secret-value-7890",
                "scope": "mcp:read",
            },
        },
    )
    assert create_resp.status_code == 201
    created = create_resp.json()
    server_id = created["id"]
    assert created["name"] == "Core Banking MCP"
    assert created["status"] == "untested"
    assert "encrypted_auth_config" not in created
    assert "super-secret-value-7890" not in create_resp.text
    assert created["auth_metadata"]["secret_hint"] == "••••7890"
    assert created["auth_metadata"]["client_id"] == "circulex-ec2"

    # Verify DB row stores ciphertext and NOT plaintext secret
    db_row = await db_session.get(McpServer, UUID(created["id"]))
    assert db_row is not None
    assert db_row.encrypted_auth_config is not None
    assert "super-secret-value-7890" not in db_row.encrypted_auth_config
    decrypted = decrypt_mcp_secret_payload(db_row.encrypted_auth_config)
    assert decrypted == {"client_secret": "super-secret-value-7890"}

    # Duplicate server name in same team returns 409
    dup_resp = await client.post(
        f"{API}/mcp-servers",
        headers=admin_headers,
        json={
            "name": "Core Banking MCP",
            "url": "https://mcp2.bank.example.com/mcp",
            "auth_type": "none",
        },
    )
    assert dup_resp.status_code == 409
    assert dup_resp.json()["error"]["code"] == str(ErrorCode.MCP_SERVER_CONFLICT)

    # Analyst in same team can list; other team cannot see or delete
    list_resp = await client.get(f"{API}/mcp-servers", headers=analyst_headers)
    assert list_resp.status_code == 200
    assert [s["id"] for s in list_resp.json()] == [server_id]

    other_del = await client.delete(
        f"{API}/mcp-servers/{server_id}", headers=other_team_headers
    )
    assert other_del.status_code == 404

    # 4. PATCH scope without re-sending secret keeps existing encrypted secret intact
    patch_resp = await client.patch(
        f"{API}/mcp-servers/{server_id}",
        headers=admin_headers,
        json={
            "auth_config": {
                "token_url": "https://auth.bank.example.com/oauth/token",
                "client_id": "circulex-ec2",
                "scope": "mcp:read mcp:tools",
            }
        },
    )
    assert patch_resp.status_code == 200
    assert patch_resp.json()["auth_metadata"]["secret_hint"] == "••••7890"
    assert patch_resp.json()["auth_metadata"]["scope"] == "mcp:read mcp:tools"

    # 5. Live /test success & failure updates status cleanly
    monkeypatch.setattr(
        mcp_provider,
        "build_mcp_auth_headers",
        AsyncMock(return_value={"Authorization": "Bearer minted-jwt"}),
    )
    monkeypatch.setattr(
        mcp_provider,
        "inspect_mcp_server",
        AsyncMock(
            return_value=McpInspectionResult(
                server_name="bank-core-mcp",
                server_version="1.4.0",
                tools=[
                    McpToolInfo(
                        name="get_kyc_rules",
                        description="Reads KYC policy configuration",
                    )
                ],
            )
        ),
    )

    test_ok = await client.post(
        f"{API}/mcp-servers/{server_id}/test", headers=admin_headers
    )
    assert test_ok.status_code == 200
    body_ok = test_ok.json()
    assert body_ok["server"]["status"] == "connected"
    assert body_ok["server"]["last_error_code"] is None
    assert body_ok["server_name"] == "bank-core-mcp"
    assert [t["name"] for t in body_ok["tools"]] == ["get_kyc_rules"]

    # Auth failure persists status=failed without leaking secrets
    monkeypatch.setattr(
        mcp_provider,
        "build_mcp_auth_headers",
        AsyncMock(side_effect=McpAuthError("bad secret")),
    )
    test_fail = await client.post(
        f"{API}/mcp-servers/{server_id}/test", headers=admin_headers
    )
    assert test_fail.status_code == 200
    body_fail = test_fail.json()
    assert body_fail["server"]["status"] == "failed"
    assert body_fail["server"]["last_error_code"] == str(ErrorCode.MCP_AUTH_FAILED)
    assert body_fail["tools"] == []

    # 6. Check DB enforces CHECK constraints on non-native enum columns
    with pytest.raises(IntegrityError):
        await db_session.execute(
            text(
                "INSERT INTO mcp_servers "
                "(id, team_id, created_by_id, name, url, transport, auth_type, auth_metadata, is_active, status, created_at, updated_at) "
                "VALUES ('11111111111111111111111111111111', 'org_bank_mcp', 'mcp_admin', 'bad', 'https://x.com', 'bad_transport', 'none', '{}', 1, 'untested', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)"
            )
        )
    await db_session.rollback()

    # 7. Delete cleanly
    del_resp = await client.delete(
        f"{API}/mcp-servers/{server_id}", headers=admin_headers
    )
    assert del_resp.status_code == 204
