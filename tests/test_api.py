import hashlib
import hmac
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock
from urllib.parse import parse_qs, urlparse
from uuid import UUID

import jwt
import pytest
from botocore.exceptions import ClientError
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from httpx import AsyncClient
from sqlalchemy import update as sa_update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col
from svix.webhooks import Webhook

from app.core import config as config_module
from app.core.config import settings
from app.core.errors import DependencyUnavailable
from app.infrastructure.providers import github as github_provider
from app.infrastructure.storage import operations as storage_ops
from app.models.circular import CircularStatus, RegulatoryCircular
from app.models.file import StoredFile
from app.models.mcp import McpServer
from app.services import auth_service

API = settings.API_V1_STR


async def test_health_check(client: AsyncClient) -> None:
    response = await client.get("/health")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"


async def test_auth_session_requires_token(client: AsyncClient) -> None:
    response = await client.post(f"{API}/auth/session")
    assert response.status_code == 401
    assert response.json()["error"]["code"] == "authentication_required"


async def test_auth_session_syncs_clerk_user(
    client: AsyncClient, auth_headers: dict[str, str]
) -> None:
    first = await client.post(f"{API}/auth/session", headers=auth_headers)
    assert first.status_code == 200
    body = first.json()
    assert body["is_new_user"] is True
    assert body["user"]["id"] == "clerk_user_1"
    assert body["user"]["email"] == "clerk_user_1@example.com"

    second = await client.post(f"{API}/auth/session", headers=auth_headers)
    assert second.status_code == 200
    assert second.json()["is_new_user"] is False


async def test_team_isolation_and_role_enforcement(
    client: AsyncClient,
    mock_s3: dict[str, AsyncMock],
) -> None:
    # Token without active team is forbidden
    no_team = await client.get(
        f"{API}/circulars",
        headers={"Authorization": "Bearer mock-token-user_no_team||"},
    )
    assert no_team.status_code == 403

    # Non-admin member cannot connect GitHub App
    member_resp = await client.get(
        f"{API}/github/install-url",
        headers={"Authorization": "Bearer mock-token-analyst_1|org_team_a|org:analyst"},
    )
    assert member_resp.status_code == 403

    # Reviewer is read-only (cannot request upload URL or delete)
    reviewer_headers = {
        "Authorization": "Bearer mock-token-reviewer_1|org_team_a|reviewer"
    }
    reviewer_upload = await client.post(
        f"{API}/files/upload-url",
        headers=reviewer_headers,
        json={"filename": "blocked.pdf", "mime_type": "application/pdf"},
    )
    assert reviewer_upload.status_code == 403

    # Analyst (even with Clerk v2 unprefixed role 'analyst') can upload files
    analyst_headers = {
        "Authorization": "Bearer mock-token-analyst_a|org_team_a|analyst"
    }
    team_b_headers = {"Authorization": "Bearer mock-token-admin_b|org_team_b|org:admin"}

    upload_resp = await client.post(
        f"{API}/files/upload-url",
        headers=analyst_headers,
        json={"filename": "circular-a.pdf", "mime_type": "application/pdf"},
    )
    assert upload_resp.status_code == 201
    file_id = upload_resp.json()["file_id"]

    # Reviewer in Team A can list inactive files when requested
    inactive_list = await client.get(
        f"{API}/files",
        headers=reviewer_headers,
        params={"is_active": "false"},
    )
    assert inactive_list.status_code == 200
    assert [f["filename"] for f in inactive_list.json()] == ["circular-a.pdf"]

    # Team B cannot download or delete Team A's file
    dl_forbidden = await client.get(
        f"{API}/files/{file_id}/download-url",
        headers=team_b_headers,
    )
    assert dl_forbidden.status_code == 404


async def test_github_multi_repo_and_circular_workflow(
    client: AsyncClient,
    mock_s3: dict[str, AsyncMock],
    mock_github: dict[str, AsyncMock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "app.services.auth_service.fetch_clerk_user_profile",
        AsyncMock(
            return_value={
                "email": "admin@finbank.com",
                "display_name": "FinBank Admin",
                "avatar_url": None,
            }
        ),
    )
    monkeypatch.setattr(
        "app.services.auth_service.fetch_clerk_team_profile",
        AsyncMock(return_value={"name": "Global FinBank", "slug": "global-finbank"}),
    )

    team_headers = {
        "Authorization": "Bearer mock-token-fin_admin|org_finbank|org:admin"
    }

    # 1. Get GitHub App install URL with signed state
    install_url_resp = await client.get(
        f"{API}/github/install-url",
        headers=team_headers,
    )
    assert install_url_resp.status_code == 200
    install_url = install_url_resp.json()["install_url"]
    state = parse_qs(urlparse(install_url).query)["state"][0]

    # Tampered state is rejected
    bad_state_resp = await client.post(
        f"{API}/github/installations/callback",
        headers=team_headers,
        json={"github_installation_id": 987654, "state": "tampered.state"},
    )
    assert bad_state_resp.status_code == 400

    # Unlinked installation without state or OAuth code is forbidden
    unverified_resp = await client.post(
        f"{API}/github/installations/callback",
        headers=team_headers,
        json={"github_installation_id": 987654},
    )
    assert unverified_resp.status_code == 403

    # 2. Complete GitHub App installation callback (lazy-syncs User & Team on first write)
    inst_resp = await client.post(
        f"{API}/github/installations/callback",
        headers=team_headers,
        json={"github_installation_id": 987654, "state": state},
    )
    assert inst_resp.status_code == 200
    inst_body = inst_resp.json()
    installation_id = inst_body["id"]
    assert inst_body["team_id"] == "org_finbank"
    assert inst_body["account_login"] == "global-finbank"
    assert inst_body["repository_selection"] == "selected"

    # Idempotent update redirect callback (no state/code) succeeds for owning team admin
    inst_repeat = await client.post(
        f"{API}/github/installations/callback",
        headers=team_headers,
        json={"github_installation_id": 987654},
    )
    assert inst_repeat.status_code == 200
    assert inst_repeat.json()["id"] == installation_id

    # OAuth code callback (Marketplace or OAuth install without state)
    inst_code = await client.post(
        f"{API}/github/installations/callback",
        headers=team_headers,
        json={"github_installation_id": 987654, "code": "gh_oauth_code_123"},
    )
    assert inst_code.status_code == 200
    assert inst_code.json()["id"] == installation_id

    # 3. Installed repositories are automatically synchronized from GitHub
    repos_resp = await client.get(f"{API}/github/repositories", headers=team_headers)
    assert repos_resp.status_code == 200
    repos_by_gh_id = {r["github_repo_id"]: r for r in repos_resp.json()}
    assert set(repos_by_gh_id.keys()) == {112233, 445566}
    repo1 = repos_by_gh_id[112233]
    repo2 = repos_by_gh_id[445566]

    # Admin can update custom default branch and re-sync preserves it
    patch_branch_resp = await client.patch(
        f"{API}/github/repositories/{repo1['id']}",
        headers=team_headers,
        json={"default_branch": "develop"},
    )
    assert patch_branch_resp.status_code == 200
    assert patch_branch_resp.json()["default_branch"] == "develop"

    # Manual re-sync refreshes installation metadata & preserves customized default_branch
    sync_resp = await client.post(
        f"{API}/github/installations/{installation_id}/sync",
        headers=team_headers,
    )
    assert sync_resp.status_code == 200
    assert {r["github_repo_id"] for r in sync_resp.json()} == {112233, 445566}
    synced_repo1 = next(r for r in sync_resp.json() if r["github_repo_id"] == 112233)
    assert synced_repo1["default_branch"] == "develop"

    # 4. Upload circular PDF to S3 & register circular targeting BOTH repositories
    upload_resp = await client.post(
        f"{API}/files/upload-url",
        headers=team_headers,
        json={
            "filename": "RBI-KYC-Master-Direction-2026.pdf",
            "mime_type": "application/pdf",
            "scope": "circulars",
        },
    )
    assert upload_resp.status_code == 201
    file_id = upload_resp.json()["file_id"]

    # Omitting repository_ids without an active MCP server fails cleanly without activating the file
    no_targets_resp = await client.post(
        f"{API}/circulars",
        headers=team_headers,
        json={
            "title": "Missing Targets",
            "regulator": "RBI",
            "file_id": file_id,
        },
    )
    assert no_targets_resp.status_code == 400
    assert no_targets_resp.json()["error"]["code"] == "circular_targets_required"

    circular_resp = await client.post(
        f"{API}/circulars",
        headers=team_headers,
        json={
            "title": "RBI Master Direction on KYC Updates",
            "regulator": "RBI",
            "reference_number": "RBI/2026/DOR-104",
            "file_id": file_id,
            "repository_ids": [repo1["id"], repo2["id"]],
        },
    )
    assert circular_resp.status_code == 201
    circular_data = circular_resp.json()
    circular_id = circular_data["id"]
    assert circular_data["status"] == "queued"
    assert circular_data["file"]["filename"] == "RBI-KYC-Master-Direction-2026.pdf"
    assert len(circular_data["repositories"]) == 2
    assert {r["repository_id"] for r in circular_data["repositories"]} == {
        repo1["id"],
        repo2["id"],
    }

    # Update target repositories to only repo2
    patch_resp = await client.patch(
        f"{API}/circulars/{circular_id}",
        headers=team_headers,
        json={"repository_ids": [repo2["id"]]},
    )
    assert patch_resp.status_code == 200
    assert [r["repository_id"] for r in patch_resp.json()["repositories"]] == [
        repo2["id"]
    ]

    # Reusing the same file_id fails cleanly
    reuse_resp = await client.post(
        f"{API}/circulars",
        headers=team_headers,
        json={
            "title": "Duplicate",
            "file_id": file_id,
            "repository_ids": [repo1["id"]],
        },
    )
    assert reuse_resp.status_code == 400
    assert reuse_resp.json()["error"]["code"] == "invalid_file_state"

    # 5. Get download URL (preserves filename) & list active files and circulars
    dl_resp = await client.get(
        f"{API}/files/{file_id}/download-url",
        headers=team_headers,
    )
    assert dl_resp.status_code == 200
    assert dl_resp.json()["download_url"] == "https://s3.example.com/presigned-get"
    await_args = mock_s3["generate_download_url"].await_args
    assert await_args is not None
    assert await_args.kwargs["filename"] == "RBI-KYC-Master-Direction-2026.pdf"

    files_list = await client.get(f"{API}/files", headers=team_headers)
    assert files_list.status_code == 200
    assert [f["filename"] for f in files_list.json()] == [
        "RBI-KYC-Master-Direction-2026.pdf"
    ]

    list_resp = await client.get(f"{API}/circulars", headers=team_headers)
    assert list_resp.status_code == 200
    assert len(list_resp.json()) == 1
    assert (
        list_resp.json()[0]["file"]["filename"] == "RBI-KYC-Master-Direction-2026.pdf"
    )

    del_resp = await client.delete(
        f"{API}/circulars/{circular_id}",
        headers=team_headers,
    )
    assert del_resp.status_code == 204
    mock_s3["delete"].assert_awaited_once()


async def test_clerk_webhooks_user_and_team_lifecycle(
    client: AsyncClient,
    mock_s3: dict[str, AsyncMock],
    mock_github: dict[str, AsyncMock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "CLERK_WEBHOOK_SIGNING_SECRET", "")
    assert (
        await client.post(f"{API}/webhooks/clerk", json={"type": "user.created"})
    ).status_code == 503

    test_secret = "whsec_dGVzdC1zZWNyZXQta2V5LWZvci1jaXJjdWxleC10ZXN0cw=="
    monkeypatch.setattr(settings, "CLERK_WEBHOOK_SIGNING_SECRET", test_secret)

    invalid = await client.post(
        f"{API}/webhooks/clerk",
        content=b"{}",
        headers={"svix-id": "msg_1", "svix-timestamp": "1", "svix-signature": "v1,bad"},
    )
    assert invalid.status_code == 400

    wh = Webhook(test_secret)
    delete_many_mock = AsyncMock(return_value=[])
    monkeypatch.setattr(storage_ops, "delete_many", delete_many_mock)

    def _signed_post(payload: dict[str, Any]) -> tuple[bytes, dict[str, str]]:
        raw = json.dumps(payload).encode("utf-8")
        ts = datetime.now(UTC)
        msg_id = "msg_test_123"
        sig = wh.sign(msg_id, ts, raw.decode("utf-8"))
        return raw, {
            "svix-id": msg_id,
            "svix-timestamp": str(int(ts.timestamp())),
            "svix-signature": sig,
            "content-type": "application/json",
        }

    # 1. user.created & organization.created
    raw_u, hdr_u = _signed_post(
        {
            "type": "user.created",
            "data": {
                "id": "clerk_wh_user",
                "primary_email_address_id": "email_1",
                "email_addresses": [
                    {"id": "email_1", "email_address": "alice@bank.com"}
                ],
                "first_name": "Alice",
                "last_name": "Analyst",
            },
        }
    )
    assert (
        await client.post(f"{API}/webhooks/clerk", content=raw_u, headers=hdr_u)
    ).status_code == 200

    raw_o, hdr_o = _signed_post(
        {
            "type": "organization.created",
            "data": {"id": "org_wh_team", "name": "Webhook Bank", "slug": "wh-bank"},
        }
    )
    assert (
        await client.post(f"{API}/webhooks/clerk", content=raw_o, headers=hdr_o)
    ).status_code == 200

    # Create a file + GitHub installation under that team
    team_headers = {
        "Authorization": "Bearer mock-token-clerk_wh_user|org_wh_team|org:admin"
    }
    assert (
        await client.post(
            f"{API}/files/upload-url",
            headers=team_headers,
            json={"filename": "temp.pdf", "mime_type": "application/pdf"},
        )
    ).status_code == 201
    assert (
        await client.post(
            f"{API}/github/installations/callback",
            headers=team_headers,
            json={"github_installation_id": 987654, "code": "gh_oauth_code_123"},
        )
    ).status_code == 200

    # 2. organization.deleted cleans up GitHub App, S3 files, and DB records
    raw_del, hdr_del = _signed_post(
        {"type": "organization.deleted", "data": {"id": "org_wh_team", "deleted": True}}
    )
    assert (
        await client.post(f"{API}/webhooks/clerk", content=raw_del, headers=hdr_del)
    ).status_code == 200
    mock_github["delete_installation"].assert_awaited_once_with(987654)
    delete_many_mock.assert_awaited_once()

    assert (
        await client.get(f"{API}/github/installations", headers=team_headers)
    ).json() == []


async def test_github_marketplace_install_and_webhooks(
    client: AsyncClient,
    mock_github: dict[str, AsyncMock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    team_headers = {
        "Authorization": "Bearer mock-token-mkt_admin|org_mkt_bank|org:admin"
    }

    # 1. Marketplace install (no state) rejects unowned installation_id
    mock_github["exchange_oauth_code_and_list_installation_ids"].return_value = {111111}
    denied = await client.post(
        f"{API}/github/installations/callback",
        headers=team_headers,
        json={"github_installation_id": 987654, "code": "gh_oauth_code_mkt"},
    )
    assert denied.status_code == 403

    # Succeeds when GitHub confirms user owns the installation via OAuth code
    mock_github["exchange_oauth_code_and_list_installation_ids"].return_value = {987654}
    allowed = await client.post(
        f"{API}/github/installations/callback",
        headers=team_headers,
        json={"github_installation_id": 987654, "code": "gh_oauth_code_mkt"},
    )
    assert allowed.status_code == 200

    initial_repos = (
        await client.get(f"{API}/github/repositories", headers=team_headers)
    ).json()
    assert {r["github_repo_id"] for r in initial_repos} == {112233, 445566}

    # 2. GitHub webhook signature checks & event sync
    monkeypatch.setattr(settings, "GITHUB_WEBHOOK_SECRET", "")
    assert (await client.post(f"{API}/webhooks/github", json={})).status_code == 503

    gh_secret = "test-github-webhook-secret"
    monkeypatch.setattr(settings, "GITHUB_WEBHOOK_SECRET", gh_secret)

    assert (
        await client.post(
            f"{API}/webhooks/github",
            content=b"{}",
            headers={
                "X-GitHub-Event": "installation",
                "X-Hub-Signature-256": "sha256=bad",
            },
        )
    ).status_code == 400

    def _gh_headers(event_name: str, body: bytes) -> dict[str, str]:
        sig = (
            "sha256="
            + hmac.new(gh_secret.encode("utf-8"), body, hashlib.sha256).hexdigest()
        )
        return {
            "X-GitHub-Event": event_name,
            "X-Hub-Signature-256": sig,
            "content-type": "application/json",
        }

    # installation_repositories.removed deletes revoked repo
    remove_body = json.dumps(
        {
            "action": "removed",
            "installation": {"id": 987654},
            "repository_selection": "selected",
            "repositories_removed": [{"id": 112233}],
        }
    ).encode("utf-8")
    assert (
        await client.post(
            f"{API}/webhooks/github",
            content=remove_body,
            headers=_gh_headers("installation_repositories", remove_body),
        )
    ).status_code == 200

    repos_after_rm = (
        await client.get(f"{API}/github/repositories", headers=team_headers)
    ).json()
    assert [r["github_repo_id"] for r in repos_after_rm] == [445566]

    # installation.suspend marks installation inactive
    suspend_body = json.dumps(
        {"action": "suspend", "installation": {"id": 987654}}
    ).encode("utf-8")
    assert (
        await client.post(
            f"{API}/webhooks/github",
            content=suspend_body,
            headers=_gh_headers("installation", suspend_body),
        )
    ).status_code == 200
    insts = (
        await client.get(f"{API}/github/installations", headers=team_headers)
    ).json()
    assert insts[0]["is_active"] is False

    # installation.deleted removes installation and cascaded repos
    del_body = json.dumps({"action": "deleted", "installation": {"id": 987654}}).encode(
        "utf-8"
    )
    assert (
        await client.post(
            f"{API}/webhooks/github",
            content=del_body,
            headers=_gh_headers("installation", del_body),
        )
    ).status_code == 200
    assert (
        await client.get(f"{API}/github/installations", headers=team_headers)
    ).json() == []
    assert (
        await client.get(f"{API}/github/repositories", headers=team_headers)
    ).json() == []


async def test_stale_inactive_files_cleanup_webhook(
    client: AsyncClient,
    db_session: AsyncSession,
    mock_s3: dict[str, AsyncMock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "CLEANUP_WEBHOOK_SECRET", "")
    assert (await client.post(f"{API}/webhooks/files/cleanup")).status_code == 503

    monkeypatch.setattr(settings, "CLEANUP_WEBHOOK_SECRET", "cleanup-secret-123")
    assert (
        await client.post(
            f"{API}/webhooks/files/cleanup",
            headers={"Authorization": "Bearer wrong-secret"},
        )
    ).status_code == 400

    team_headers = {
        "Authorization": "Bearer mock-token-cleanup_user|org_cleanup_team|org:admin"
    }
    await auth_service.ensure_user_and_team_exist(
        db_session, user_id="cleanup_user", team_id="org_cleanup_team"
    )

    now = datetime.now(UTC)
    stale_inactive = StoredFile(
        team_id="org_cleanup_team",
        uploaded_by_id="cleanup_user",
        filename="stale-draft.pdf",
        content_type="application/pdf",
        object_key="org_cleanup_team/stale-draft.pdf",
        is_active=False,
        created_at=now - timedelta(minutes=65),
    )
    fresh_inactive = StoredFile(
        team_id="org_cleanup_team",
        uploaded_by_id="cleanup_user",
        filename="fresh-draft.pdf",
        content_type="application/pdf",
        object_key="org_cleanup_team/fresh-draft.pdf",
        is_active=False,
        created_at=now - timedelta(minutes=15),
    )
    stale_active = StoredFile(
        team_id="org_cleanup_team",
        uploaded_by_id="cleanup_user",
        filename="active-circular.pdf",
        content_type="application/pdf",
        object_key="org_cleanup_team/active-circular.pdf",
        is_active=True,
        created_at=now - timedelta(hours=3),
    )
    db_session.add_all([stale_inactive, fresh_inactive, stale_active])
    await db_session.commit()

    delete_many_mock = AsyncMock(return_value=["org_cleanup_team/stale-draft.pdf"])
    monkeypatch.setattr(storage_ops, "delete_many", delete_many_mock)

    resp = await client.post(
        f"{API}/webhooks/files/cleanup",
        headers={"Authorization": "Bearer cleanup-secret-123"},
    )
    assert resp.status_code == 200
    assert resp.json() == {
        "status": "ok",
        "deleted_files": 1,
        "deleted_storage_objects": 1,
    }
    delete_many_mock.assert_awaited_once()

    remaining_inactive = (
        await client.get(
            f"{API}/files",
            headers=team_headers,
            params={"is_active": "false"},
        )
    ).json()
    assert [f["filename"] for f in remaining_inactive] == ["fresh-draft.pdf"]

    remaining_active = (
        await client.get(
            f"{API}/files",
            headers=team_headers,
            params={"is_active": "true"},
        )
    ).json()
    assert [f["filename"] for f in remaining_active] == ["active-circular.pdf"]


def test_github_app_jwt_uses_client_id_and_relative_key_path(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem_bytes = private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    secrets_dir = tmp_path / ".secrets"
    secrets_dir.mkdir(parents=True, exist_ok=True)
    key_file = secrets_dir / "github_app.private-key.pem"
    key_file.write_bytes(pem_bytes)

    monkeypatch.setattr(config_module, "BACKEND_ROOT", tmp_path)
    monkeypatch.setattr(settings, "GITHUB_APP_CLIENT_ID", "Iv23liTestClientId")
    monkeypatch.setattr(
        settings,
        "GITHUB_APP_PRIVATE_KEY_PATH",
        ".secrets/github_app.private-key.pem",
    )

    token = github_provider.create_app_jwt()
    decoded = jwt.decode(
        token,
        private_key.public_key(),
        algorithms=["RS256"],
    )
    assert decoded["iss"] == "Iv23liTestClientId"

    monkeypatch.setattr(
        settings,
        "GITHUB_APP_PRIVATE_KEY_PATH",
        ".secrets/missing.pem",
    )
    with pytest.raises(DependencyUnavailable) as exc_info:
        github_provider.create_app_jwt()
    assert (
        exc_info.value.safe_message == "GitHub integration is temporarily unavailable."
    )
    assert "pem" not in exc_info.value.safe_message.lower()
    assert exc_info.value.context == {"reason": "github_app_private_key_missing"}


def test_github_app_inline_private_key_and_aws_config_loader(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem_text = private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode("utf-8")

    monkeypatch.setattr(settings, "GITHUB_APP_CLIENT_ID", "Iv23liInlineClientId")
    monkeypatch.setattr(settings, "GITHUB_APP_PRIVATE_KEY", pem_text)
    monkeypatch.setattr(settings, "GITHUB_APP_PRIVATE_KEY_PATH", ".secrets/missing.pem")

    token = github_provider.create_app_jwt()
    decoded = jwt.decode(
        token,
        private_key.public_key(),
        algorithms=["RS256"],
    )
    assert decoded["iss"] == "Iv23liInlineClientId"

    class _FakeSsm:
        def get_parameter(self, Name: str, WithDecryption: bool) -> dict[str, object]:
            assert Name == "/circulex/prod/backend"
            assert WithDecryption is True
            return {
                "Parameter": {
                    "Value": '{"ENV": "production", "SANDBOX_JWT_SECRET": "ssm-fallback"}'
                }
            }

    class _FakeSecrets:
        def get_secret_value(self, SecretId: str) -> dict[str, object]:
            assert SecretId == "circulex/prod/backend"
            return {
                "SecretString": '{"SANDBOX_JWT_SECRET": "sm-secret", "AI_GATEWAY_API_KEY": "ai-key"}'
            }

    loaded = config_module.load_aws_config(
        secret_id="circulex/prod/backend",
        ssm_param="/circulex/prod/backend",
        region_name="ap-south-2",
        secrets_client=_FakeSecrets(),
        ssm_client=_FakeSsm(),
    )
    assert loaded == {
        "ENV": "production",
        "SANDBOX_JWT_SECRET": "sm-secret",
        "AI_GATEWAY_API_KEY": "ai-key",
    }


def test_validate_production_rejects_dev_defaults_and_missing_ssm() -> None:
    dev_cfg = config_module.Settings(ENV=config_module.Environment.DEVELOPMENT)
    dev_cfg.validate_production()

    bad_prod_cfg = config_module.Settings(ENV=config_module.Environment.PRODUCTION)
    with pytest.raises(RuntimeError, match="Invalid production configuration"):
        bad_prod_cfg.validate_production()

    valid_prod_cfg = config_module.Settings(
        ENV=config_module.Environment.PRODUCTION,
        DATABASE_URL="postgresql+asyncpg://user:pass@db.example.com:5432/circulex",
        BACKEND_API_URL="https://api.circulex.example.com",
        CLERK_SECRET_KEY="sk_live_test",
        SANDBOX_JWT_SECRET="prod-jwt-secret",
        MCP_ENCRYPTION_KEYS="fernet-key",
    )
    valid_prod_cfg.validate_production()

    class _MissingSsm:
        def get_parameter(self, Name: str, WithDecryption: bool) -> dict[str, object]:
            del Name, WithDecryption
            raise ClientError(
                {"Error": {"Code": "ParameterNotFound", "Message": "Not found"}},
                "GetParameter",
            )

    with pytest.raises(RuntimeError, match="was not found"):
        config_module.load_aws_config(
            secret_id="",
            ssm_param="/circulex/prod/missing",
            region_name="ap-south-2",
            ssm_client=_MissingSsm(),
        )


async def test_circular_compliance_report_and_maker_checker_workflow(
    client: AsyncClient,
    db_session: AsyncSession,
    mock_s3: dict[str, AsyncMock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    del mock_s3
    team_id = "org_mc_bank"
    analyst_headers = {
        "Authorization": f"Bearer mock-token-maker_1|{team_id}|org:analyst"
    }
    reviewer_headers = {
        "Authorization": f"Bearer mock-token-checker_1|{team_id}|org:reviewer"
    }
    same_user_reviewer_headers = {
        "Authorization": f"Bearer mock-token-maker_1|{team_id}|org:reviewer"
    }

    await auth_service.ensure_user_and_team_exist(
        db_session, user_id="maker_1", team_id=team_id
    )
    db_session.add(
        McpServer(
            team_id=team_id,
            created_by_id="maker_1",
            name="Core Banking MCP",
            url="https://mcp.bank.example.com/mcp",
            is_active=True,
        )
    )
    await db_session.commit()

    upload_resp = await client.post(
        f"{API}/files/upload-url",
        headers=analyst_headers,
        json={"filename": "rbi-upi.pdf", "mime_type": "application/pdf"},
    )
    assert upload_resp.status_code == 201
    file_id = upload_resp.json()["file_id"]

    circular_resp = await client.post(
        f"{API}/circulars",
        headers=analyst_headers,
        json={
            "title": "UPI New Payee Cap",
            "regulator": "RBI",
            "file_id": file_id,
            "repository_ids": [],
        },
    )
    assert circular_resp.status_code == 201
    circular_id = circular_resp.json()["id"]

    report_key = f"{team_id}/{circular_id}/compliance_report.json"
    s3_store: dict[str, bytes] = {}

    async def _fake_download(object_key: str, _scope: object) -> bytes | None:
        return s3_store.get(object_key)

    async def _fake_upload(
        file_stream: bytes,
        object_key: str,
        _scope: object,
        mime_type: str | None = None,
    ) -> str:
        del mime_type
        s3_store[object_key] = file_stream
        return f"https://s3.example.com/reports/{object_key}"

    async def _fake_exists(object_key: str, _scope: object) -> bool:
        return object_key in s3_store

    monkeypatch.setattr(storage_ops, "download", _fake_download)
    monkeypatch.setattr(storage_ops, "upload", _fake_upload)
    monkeypatch.setattr(storage_ops, "exists", _fake_exists)

    empty_report = await client.get(
        f"{API}/circulars/{circular_id}/report",
        headers=analyst_headers,
    )
    assert empty_report.status_code == 200
    assert empty_report.json()["report_available"] is False

    empty_spec = await client.get(
        f"{API}/circulars/{circular_id}/implementation-spec",
        headers=analyst_headers,
    )
    assert empty_spec.status_code == 200
    assert empty_spec.text == ""
    assert empty_spec.headers["content-type"].startswith("text/markdown")

    s3_store[report_key] = json.dumps(
        {
            "circular_id": circular_id,
            "team_id": team_id,
            "change_scope": "db_only",
            "summary": "Reduce UPI cool-off cap to 25,000 INR.",
            "impact_analysis": "Affects payments-gateway limits table.",
            "clause_references": ["4.1"],
            "obligation_mappings": [
                {
                    "clause_id": "4.1",
                    "bank_policy_ref": "UPI-301",
                    "mcp_source": "payments__get_policy_detail",
                    "current_rule_summary": "50,000 INR",
                    "required_change": "25,000 INR",
                }
            ],
            "parameter_proposals": [
                {
                    "proposal_id": "prop-1-UPI-301-UPI_NEW_PAYEE_CAP_INR",
                    "clause_id": "4.1",
                    "bank_policy_ref": "UPI-301",
                    "mcp_source": "payments__get_policy_detail",
                    "policy_id": "UPI-301",
                    "service_or_table": "beneficiary_transfer_limits.max_amount_inr",
                    "parameter_key": "UPI_NEW_PAYEE_CAP_INR",
                    "current_value": "50000",
                    "proposed_value": "25000",
                    "unit": "INR",
                    "rationale": "Matches RBI Clause 4.1 cap.",
                }
            ],
        }
    ).encode("utf-8")

    # Simulate workflow moving circular into awaiting_review status (0 PRs)
    await db_session.execute(
        sa_update(RegulatoryCircular)
        .where(col(RegulatoryCircular.id) == UUID(circular_id))
        .values(status=CircularStatus.AWAITING_REVIEW)
    )
    await db_session.commit()

    circular_obj = (
        await client.get(f"{API}/circulars/{circular_id}", headers=analyst_headers)
    ).json()
    assert circular_obj["id"] == circular_id
    assert circular_obj["status"] == "awaiting_review"
    assert circular_obj["report_available"] is True
    assert circular_obj["implementation_spec_available"] is False

    fetched = await client.get(
        f"{API}/circulars/{circular_id}/report",
        headers=analyst_headers,
    )
    assert fetched.status_code == 200

    spec_key = f"{team_id}/{circular_id}/implementation_spec.md"
    s3_store[spec_key] = b"# Regulatory Compliance Implementation Task\n\n- **4.1**: Reduce cap"
    fetched_spec = await client.get(
        f"{API}/circulars/{circular_id}/implementation-spec",
        headers=analyst_headers,
    )
    assert fetched_spec.status_code == 200
    assert fetched_spec.headers["content-type"].startswith("text/markdown")
    assert "Reduce cap" in fetched_spec.text
    body = fetched.json()
    assert body["report_available"] is True
    assert body["change_scope"] == "db_only"
    assert body["clause_references"] == ["4.1"]
    assert body["obligation_mappings"][0]["mcp_source"] == "payments__get_policy_detail"
    assert body["pull_requests"] == []
    assert "change_overview" not in body
    assert "parameter_changes" not in body
    assert "verification_results" not in body
    assert len(body["parameter_proposals"]) == 1
    prop = body["parameter_proposals"][0]
    prop_id = prop["proposal_id"]
    assert prop["mcp_source"] == "payments__get_policy_detail"
    assert prop["status"] == "pending_submission"

    # Submitter submits with updated proposed value
    submitted = await client.post(
        f"{API}/circulars/{circular_id}/parameter-proposals/{prop_id}/submit",
        headers=analyst_headers,
        json={
            "proposed_value": "25000",
            "note": "Verified against RBI master circular",
        },
    )
    assert submitted.status_code == 200
    assert submitted.json()["status"] == "pending_review"
    assert submitted.json()["submitted_by_user_id"] == "maker_1"

    # Same user as non-admin reviewer cannot approve own submission
    self_approve = await client.post(
        f"{API}/circulars/{circular_id}/parameter-proposals/{prop_id}/decide",
        headers=same_user_reviewer_headers,
        json={"decision": "approve", "note": "Self-check"},
    )
    assert self_approve.status_code == 403

    # Different reviewer approves -> completes awaiting_review circular
    approved = await client.post(
        f"{API}/circulars/{circular_id}/parameter-proposals/{prop_id}/decide",
        headers=reviewer_headers,
        json={"decision": "approve", "note": "Approved for DB update"},
    )
    assert approved.status_code == 200
    assert approved.json()["status"] == "approved"
    assert approved.json()["reviewed_by_user_id"] == "checker_1"

    completed_circular = (
        await client.get(f"{API}/circulars/{circular_id}", headers=analyst_headers)
    ).json()
    assert completed_circular["status"] == "merged"
