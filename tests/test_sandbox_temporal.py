import base64
import json
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from botocore.exceptions import ClientError
from cryptography.fernet import Fernet
from httpx import AsyncClient
from sqlalchemy import update as sa_update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select
from temporalio.service import RPCError, RPCStatusCode

from app.api.rest import webhooks as webhooks_router
from app.core.config import settings
from app.core.security import (
    create_github_install_state,
    create_sandbox_jwt,
    encrypt_mcp_secret_payload,
    verify_sandbox_jwt,
)
from app.infrastructure.providers import ec2 as ec2_provider
from app.infrastructure.providers import github as github_provider
from app.infrastructure.providers import mcp as mcp_provider
from app.infrastructure.providers import temporal as temporal_provider
from app.infrastructure.providers.mcp import McpConnectionError
from app.models.circular import (
    CircularRepository,
    CircularRepositoryStatus,
    CircularStatus,
    RegulatoryCircular,
)
from app.models.file import StoredFile
from app.models.github import ConnectedRepository, GitHubInstallation
from app.models.mcp import McpAuthType, McpServer, McpTransport
from app.models.sandbox import SandboxInstance, SandboxStatus
from app.services import auth_service
from app.workflows import activities as wf_activities
from app.workflows.activities import record_circular_pull_requests
from app.workflows.contracts import (
    CircularWorkflowInput,
    PullRequestResult,
    RecordCircularPullRequestsInput,
)
from tests import conftest as test_conftest


async def _setup_repo_and_create_circular(
    client: AsyncClient,
    *,
    user_id: str,
    team_id: str,
    title: str,
    filename: str = "circular.pdf",
    regulator: str | None = None,
) -> tuple[dict[str, str], str, dict[str, object]]:
    headers = {"Authorization": f"Bearer mock-token-{user_id}|{team_id}|org:admin"}
    session_resp = await client.post("/v1/auth/session", headers=headers)
    assert session_resp.status_code == 200

    state = create_github_install_state(team_id, user_id)
    inst_resp = await client.post(
        "/v1/github/installations/callback",
        headers=headers,
        json={"github_installation_id": 987654, "state": state},
    )
    assert inst_resp.status_code == 200

    repos_resp = await client.get("/v1/github/repositories", headers=headers)
    assert repos_resp.status_code == 200
    repo_id = str(repos_resp.json()[0]["id"])

    upload_resp = await client.post(
        "/v1/files/upload-url",
        headers=headers,
        json={
            "filename": filename,
            "mime_type": "application/pdf",
            "scope": "circulars",
        },
    )
    assert upload_resp.status_code == 201
    file_id = str(upload_resp.json()["file_id"])

    payload: dict[str, object] = {
        "title": title,
        "file_id": file_id,
        "repository_ids": [repo_id],
    }
    if regulator is not None:
        payload["regulator"] = regulator

    circular_resp = await client.post("/v1/circulars", headers=headers, json=payload)
    assert circular_resp.status_code == 201
    return headers, repo_id, circular_resp.json()


async def test_build_sandbox_user_data_contains_runtime_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        ec2_provider.settings, "AI_GATEWAY_API_KEY", "test-ai-gateway-key"
    )
    monkeypatch.setattr(
        ec2_provider.settings,
        "EC2_AGENT_RUNTIME_REPO_URL",
        "git@github.com:org/circulex-agent-runtime.git",
    )
    monkeypatch.setattr(
        ec2_provider.settings,
        "EC2_AGENT_RUNTIME_DEPLOY_KEY",
        "-----BEGIN OPENSSH PRIVATE KEY-----\ntest\n-----END OPENSSH PRIVATE KEY-----",
    )
    encoded = ec2_provider.build_sandbox_user_data(
        circular_id="circ-123",
        s3_object_key="circulars/team-abc/file.pdf",
        temporal_task_queue="sandbox-circ-123",
    )
    decoded = base64.b64decode(encoded).decode("utf-8")
    assert "CIRCULAR_ID=circ-123" in decoded
    assert "CIRCULAR_S3_KEY=circulars/team-abc/file.pdf" in decoded
    assert "BACKEND_API_URL=" in decoded
    assert "SANDBOX_API_JWT=" in decoded
    assert "AI_GATEWAY_API_KEY=test-ai-gateway-key" in decoded
    assert "TEMPORAL_TASK_QUEUE=sandbox-circ-123" in decoded
    assert "TEMPORAL_API_KEY=" in decoded
    assert "TEMPORAL_TLS_ENABLED=" in decoded
    assert "circulex_runtime_deploy_key" in decoded
    assert "aws ssm get-parameter" not in decoded
    assert "sudo -u ubuntu -H env" in decoded
    assert (
        "chown -R ubuntu:ubuntu /opt/circulex/circulex-agent-runtime /opt/circulex/workspace"
        in decoded
    )
    assert "/etc/apparmor.d/strands-box-contain-trampoline" in decoded
    assert "kernel.apparmor_restrict_unprivileged_userns=1" in decoded
    assert "circulex-agent-runtime.service" in decoded
    assert "circulex-agent-runtime" in decoded


async def test_sandbox_jwt_roundtrip_and_mismatch() -> None:
    token = create_sandbox_jwt("circ-abc", "team-xyz", ttl_seconds=300)
    assert verify_sandbox_jwt(token, expected_circular_id="circ-abc") == "team-xyz"

    with pytest.raises(ValueError, match="mismatch"):
        verify_sandbox_jwt(token, expected_circular_id="circ-other")


async def test_internal_sandbox_github_token_endpoint_and_record_prs(
    client: AsyncClient,
    db_session: AsyncSession,
    mock_s3: dict[str, AsyncMock],
    mock_github: dict[str, AsyncMock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scoped_token_mock = AsyncMock(
        return_value={
            "token": "ghs_scoped_test_token",
            "expires_at": "2026-12-09T16:00:00Z",
        }
    )
    monkeypatch.setattr(
        github_provider, "create_scoped_installation_access_token", scoped_token_mock
    )

    captured_inputs: list[CircularWorkflowInput] = []

    async def _capture_start_wf(payload: CircularWorkflowInput) -> str:
        captured_inputs.append(payload)
        return "circular-wf-scoped"

    monkeypatch.setattr(temporal_provider, "start_circular_workflow", _capture_start_wf)

    _admin_headers, repo_id, circular_data = await _setup_repo_and_create_circular(
        client,
        user_id="clerk_user_tok",
        team_id="org_team_tok",
        title="Scoped Token Circular",
        filename="scoped.pdf",
    )
    circular_id = str(circular_data["id"])

    # Workflow input carries TargetRepositorySpec and SANDBOX_API_JWT
    assert len(captured_inputs) == 1
    wf_input = captured_inputs[0]
    upload_kwargs = mock_s3["generate_upload_url"].call_args.kwargs
    expected_s3_key = f"{upload_kwargs['scope'].value}/{upload_kwargs['object_key']}"
    assert wf_input.s3_object_key == expected_s3_key
    assert wf_input.circular_title == "Scoped Token Circular"
    assert len(wf_input.repositories) == 1
    assert wf_input.repositories[0].full_name == "global-finbank/transaction-rules"
    sandbox_jwt = wf_input.sandbox_api_jwt
    assert (
        verify_sandbox_jwt(sandbox_jwt, expected_circular_id=circular_id)
        == "org_team_tok"
    )

    # Active sandbox can mint repo-scoped GitHub token
    tok_resp = await client.post(
        f"/v1/internal/sandboxes/{circular_id}/github-token",
        headers={"Authorization": f"Bearer {sandbox_jwt}"},
    )
    assert tok_resp.status_code == 200
    tok_body = tok_resp.json()
    assert len(tok_body["tokens"]) == 1
    assert tok_body["tokens"][0]["token"] == "ghs_scoped_test_token"
    assert tok_body["tokens"][0]["repositories"] == ["global-finbank/transaction-rules"]
    scoped_token_mock.assert_awaited_once_with(987654, repository_ids=[112233])

    # Wrong circular JWT is rejected
    wrong_jwt = create_sandbox_jwt(
        "00000000-0000-0000-0000-000000000000", "org_team_tok"
    )
    bad_tok = await client.post(
        f"/v1/internal/sandboxes/{circular_id}/github-token",
        headers={"Authorization": f"Bearer {wrong_jwt}"},
    )
    assert bad_tok.status_code == 401

    # Record PR results via activity (mocking async_session_factory to use test db)
    monkeypatch.setattr(
        wf_activities, "async_session_factory", test_conftest.test_async_session_factory
    )
    await record_circular_pull_requests(
        RecordCircularPullRequestsInput(
            circular_id=circular_id,
            pull_requests=[
                PullRequestResult(
                    repository_id=repo_id,
                    branch_name=f"circulex/{circular_id}",
                    pr_number=77,
                    pr_url="https://github.com/global-finbank/transaction-rules/pull/77",
                )
            ],
        )
    )
    link = (
        await db_session.execute(
            select(CircularRepository).where(
                col(CircularRepository.circular_id) == UUID(circular_id),
                col(CircularRepository.repository_id) == UUID(repo_id),
            )
        )
    ).scalar_one()
    assert link.pr_number == 77
    assert link.status == CircularRepositoryStatus.PR_OPEN

    # Terminated sandbox cannot mint tokens
    await db_session.execute(
        sa_update(SandboxInstance)
        .where(col(SandboxInstance.circular_id) == UUID(circular_id))
        .values(status=SandboxStatus.TERMINATED)
    )
    await db_session.commit()
    term_tok = await client.post(
        f"/v1/internal/sandboxes/{circular_id}/github-token",
        headers={"Authorization": f"Bearer {sandbox_jwt}"},
    )
    assert term_tok.status_code == 403


async def test_provision_sandbox_instance_uses_ec2_run_instances(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    run_instances_mock = AsyncMock(
        return_value={
            "Instances": [
                {
                    "InstanceId": "i-0abc123def456",
                    "InstanceType": "t3.medium",
                    "ImageId": "ami-0123456789abcdef0",
                    "State": {"Name": "pending"},
                }
            ]
        }
    )

    class _FakeEC2Client:
        run_instances = run_instances_mock

    @asynccontextmanager
    async def _fake_get_ec2_client():
        yield _FakeEC2Client()

    monkeypatch.setattr(ec2_provider, "get_ec2_client", _fake_get_ec2_client)
    monkeypatch.setattr(settings, "EC2_SANDBOX_AMI_ID", "ami-0123456789abcdef0")
    monkeypatch.setattr(settings, "EC2_SANDBOX_INSTANCE_TYPE", "t3.medium")
    monkeypatch.setattr(settings, "EC2_LAUNCH_TEMPLATE_ID", "")

    result = await ec2_provider.provision_sandbox_instance(
        circular_id="circ-123",
        team_id="team-abc",
        s3_object_key="circulars/team-abc/file.pdf",
        temporal_task_queue="sandbox-circ-123",
    )

    assert result["instance_id"] == "i-0abc123def456"
    assert result["state"] == "pending"
    run_instances_mock.assert_awaited_once()
    kwargs = run_instances_mock.call_args.kwargs
    assert kwargs["ImageId"] == "ami-0123456789abcdef0"
    assert kwargs["InstanceType"] == "t3.medium"
    assert kwargs["MetadataOptions"] == {
        "HttpEndpoint": "enabled",
        "HttpTokens": "required",
        "HttpPutResponseHopLimit": 1,
    }


async def test_provision_sandbox_instance_retries_subnets_and_free_tier_fallbacks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    attempts: list[tuple[str, str | None]] = []

    async def _fake_run_instances(**kwargs):
        attempts.append((kwargs["InstanceType"], kwargs.get("SubnetId")))
        if len(attempts) < 3:
            raise ClientError(
                {
                    "Error": {
                        "Code": "InsufficientInstanceCapacity",
                        "Message": "No capacity",
                    }
                },
                "RunInstances",
            )
        return {
            "Instances": [
                {
                    "InstanceId": "i-0fallback999",
                    "InstanceType": kwargs["InstanceType"],
                    "ImageId": "ami-0123456789abcdef0",
                    "State": {"Name": "pending"},
                }
            ]
        }

    class _FakeEC2Client:
        run_instances = staticmethod(_fake_run_instances)

    @asynccontextmanager
    async def _fake_get_ec2_client():
        yield _FakeEC2Client()

    monkeypatch.setattr(ec2_provider, "get_ec2_client", _fake_get_ec2_client)
    monkeypatch.setattr(settings, "EC2_LAUNCH_TEMPLATE_ID", "lt-08a53b50e3ac7e9eb")
    monkeypatch.setattr(settings, "EC2_SANDBOX_AMI_ID", "ami-0123456789abcdef0")
    monkeypatch.setattr(settings, "EC2_SANDBOX_INSTANCE_TYPE", "c7i-flex.large")
    monkeypatch.setattr(
        settings,
        "EC2_SANDBOX_FALLBACK_INSTANCE_TYPES",
        ["m7i-flex.large", "t8i.small"],
    )
    monkeypatch.setattr(settings, "EC2_SANDBOX_SUBNET_IDS", ["subnet-2b", "subnet-2c"])

    result = await ec2_provider.provision_sandbox_instance(
        circular_id="circ-123",
        team_id="team-abc",
        s3_object_key="circulars/team-abc/file.pdf",
        temporal_task_queue="sandbox-circ-123",
    )

    assert result["instance_id"] == "i-0fallback999"
    assert result["instance_type"] == "m7i-flex.large"
    assert attempts == [
        ("c7i-flex.large", "subnet-2b"),
        ("c7i-flex.large", "subnet-2c"),
        ("m7i-flex.large", "subnet-2b"),
    ]


async def test_provision_sandbox_instance_propagates_non_capacity_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    run_instances_mock = AsyncMock(
        side_effect=ClientError(
            {"Error": {"Code": "UnauthorizedOperation", "Message": "Denied"}},
            "RunInstances",
        )
    )

    class _FakeEC2Client:
        run_instances = run_instances_mock

    @asynccontextmanager
    async def _fake_get_ec2_client():
        yield _FakeEC2Client()

    monkeypatch.setattr(ec2_provider, "get_ec2_client", _fake_get_ec2_client)
    monkeypatch.setattr(settings, "EC2_LAUNCH_TEMPLATE_ID", "lt-08a53b50e3ac7e9eb")
    monkeypatch.setattr(settings, "EC2_SANDBOX_SUBNET_IDS", ["subnet-2b", "subnet-2c"])

    with pytest.raises(ClientError):
        await ec2_provider.provision_sandbox_instance(
            circular_id="circ-123",
            team_id="team-abc",
            s3_object_key="circulars/team-abc/file.pdf",
            temporal_task_queue="sandbox-circ-123",
        )

    run_instances_mock.assert_awaited_once()


async def test_circular_upload_triggers_temporal_sandbox_and_webhooks(
    client: AsyncClient,
    db_session: AsyncSession,
    mock_s3: dict[str, AsyncMock],
    mock_github: dict[str, AsyncMock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    start_wf_mock = AsyncMock(return_value="circular-wf-1")
    signal_feedback_mock = AsyncMock(return_value=None)
    signal_closed_mock = AsyncMock(return_value=None)

    monkeypatch.setattr(temporal_provider, "start_circular_workflow", start_wf_mock)
    monkeypatch.setattr(
        temporal_provider, "signal_pr_review_feedback", signal_feedback_mock
    )
    monkeypatch.setattr(temporal_provider, "signal_pr_closed", signal_closed_mock)

    _admin_headers, repo_id, circular_data = await _setup_repo_and_create_circular(
        client,
        user_id="clerk_user_1",
        team_id="org_team_1",
        title="RBI Digital Lending Update",
        filename="circular-2026.pdf",
        regulator="RBI",
    )
    circular_id = str(circular_data["id"])
    assert circular_data["temporal_workflow_id"] == "circular-wf-1"
    assert circular_data["status"] == "queued"
    start_wf_mock.assert_awaited_once()

    # Verify sandbox record was created in provisioning state
    sandbox_obj = (
        await db_session.execute(
            select(SandboxInstance).where(
                col(SandboxInstance.billing_circular_id) == UUID(circular_id)
            )
        )
    ).scalar_one()
    assert sandbox_obj.status == SandboxStatus.PROVISIONING
    assert sandbox_obj.temporal_task_queue == f"sandbox-{circular_id}"

    # Simulate PR opened by agent in DB so GitHub webhook can match it
    repo_obj = (
        await db_session.execute(
            select(ConnectedRepository).where(
                col(ConnectedRepository.id) == UUID(repo_id)
            )
        )
    ).scalar_one()
    await db_session.execute(
        sa_update(CircularRepository)
        .where(
            col(CircularRepository.circular_id) == UUID(circular_id),
            col(CircularRepository.repository_id) == UUID(repo_id),
        )
        .values(pr_number=42, status=CircularRepositoryStatus.PR_OPEN)
    )
    await db_session.commit()

    # Bypass HMAC verification for webhook unit test
    monkeypatch.setattr(
        webhooks_router,
        "verify_github_webhook",
        lambda body, _sig: json.loads(body),
    )

    # 1. PR review feedback webhook -> signals Temporal
    review_resp = await client.post(
        "/v1/webhooks/github",
        headers={"X-GitHub-Event": "pull_request_review"},
        json={
            "action": "submitted",
            "installation": {"id": 987654},
            "repository": {
                "id": repo_obj.github_repo_id,
                "full_name": repo_obj.full_name,
            },
            "pull_request": {"number": 42},
            "review": {
                "state": "changes_requested",
                "body": "Please add threshold validation for corporate accounts.",
                "user": {"login": "compliance-lead"},
            },
        },
    )
    assert review_resp.status_code == 200
    signal_feedback_mock.assert_awaited_once()

    # 2. PR merged webhook -> signals Temporal
    merge_resp = await client.post(
        "/v1/webhooks/github",
        headers={"X-GitHub-Event": "pull_request"},
        json={
            "action": "closed",
            "installation": {"id": 987654},
            "repository": {
                "id": repo_obj.github_repo_id,
                "full_name": repo_obj.full_name,
            },
            "pull_request": {"number": 42, "merged": True},
        },
    )
    assert merge_resp.status_code == 200
    signal_closed_mock.assert_awaited_once()


async def test_circular_upload_rolls_back_when_temporal_unavailable(
    client: AsyncClient,
    db_session: AsyncSession,
    mock_s3: dict[str, AsyncMock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        temporal_provider,
        "start_circular_workflow",
        AsyncMock(side_effect=RuntimeError("Temporal unreachable")),
    )

    admin_headers = {
        "Authorization": "Bearer mock-token-clerk_user_rollback|org_team_rb|org:admin"
    }
    session_resp = await client.post("/v1/auth/session", headers=admin_headers)
    assert session_resp.status_code == 200
    await auth_service.ensure_user_and_team_exist(
        db_session, user_id="clerk_user_rollback", team_id="org_team_rb"
    )
    db_session.add(
        McpServer(
            team_id="org_team_rb",
            created_by_id="clerk_user_rollback",
            name="Core Banking MCP",
            url="https://mcp.bank.example.com/mcp",
            is_active=True,
        )
    )
    await db_session.commit()

    upload_resp = await client.post(
        "/v1/files/upload-url",
        headers=admin_headers,
        json={"filename": "rb.pdf", "mime_type": "application/pdf"},
    )
    assert upload_resp.status_code == 201
    file_id = upload_resp.json()["file_id"]

    circular_resp = await client.post(
        "/v1/circulars",
        headers=admin_headers,
        json={"title": "Should Rollback", "file_id": file_id},
    )
    assert circular_resp.status_code == 503
    assert circular_resp.json()["error"]["code"] == "workflow_unavailable"

    # File must remain inactive and no circular should be persisted
    stored = (
        await db_session.execute(
            select(StoredFile).where(col(StoredFile.id) == UUID(file_id))
        )
    ).scalar_one()
    assert stored.is_active is False

    circular = (
        await db_session.execute(
            select(RegulatoryCircular).where(
                col(RegulatoryCircular.file_id) == UUID(file_id)
            )
        )
    ).scalar_one_or_none()
    assert circular is None


async def test_retry_failed_circular_restarts_workflow_and_resets_sandbox(
    client: AsyncClient,
    db_session: AsyncSession,
    mock_s3: dict[str, AsyncMock],
    mock_github: dict[str, AsyncMock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    start_wf_mock = AsyncMock(return_value="circular-wf-retry")
    monkeypatch.setattr(temporal_provider, "start_circular_workflow", start_wf_mock)

    reviewer_headers = {
        "Authorization": "Bearer mock-token-clerk_reviewer_retry|org_team_retry|org:reviewer"
    }
    admin_headers, _repo_id, circular_data = await _setup_repo_and_create_circular(
        client,
        user_id="clerk_user_retry",
        team_id="org_team_retry",
        title="Retryable Circular",
        filename="retry.pdf",
    )
    circular_id = str(circular_data["id"])
    start_wf_mock.assert_awaited_once()
    start_wf_mock.reset_mock()

    # Retrying a non-failed circular returns 409 Conflict
    conflict_resp = await client.post(
        f"/v1/circulars/{circular_id}/retry", headers=admin_headers
    )
    assert conflict_resp.status_code == 409

    # Simulate workflow & sandbox failure
    await db_session.execute(
        sa_update(RegulatoryCircular)
        .where(col(RegulatoryCircular.id) == UUID(circular_id))
        .values(status=CircularStatus.FAILED)
    )
    await db_session.execute(
        sa_update(SandboxInstance)
        .where(col(SandboxInstance.circular_id) == UUID(circular_id))
        .values(status=SandboxStatus.FAILED, last_error="InsufficientInstanceCapacity")
    )
    await db_session.execute(
        sa_update(CircularRepository)
        .where(col(CircularRepository.circular_id) == UUID(circular_id))
        .values(status=CircularRepositoryStatus.FAILED)
    )
    await db_session.commit()

    # Reviewer role cannot retry
    forbidden_resp = await client.post(
        f"/v1/circulars/{circular_id}/retry", headers=reviewer_headers
    )
    assert forbidden_resp.status_code == 403

    # Retry as admin restarts workflow and resets statuses
    retry_resp = await client.post(
        f"/v1/circulars/{circular_id}/retry", headers=admin_headers
    )
    assert retry_resp.status_code == 200
    body = retry_resp.json()
    assert body["status"] == "queued"
    assert body["repositories"][0]["status"] == "pending"
    start_wf_mock.assert_awaited_once()

    sandboxes = list(
        (
            await db_session.execute(
                select(SandboxInstance)
                .where(col(SandboxInstance.billing_circular_id) == UUID(circular_id))
                .order_by(col(SandboxInstance.attempt_number).asc())
            )
        )
        .scalars()
        .all()
    )
    assert len(sandboxes) == 2
    assert sandboxes[0].attempt_number == 1
    assert sandboxes[0].status == SandboxStatus.FAILED
    assert sandboxes[1].attempt_number == 2
    assert sandboxes[1].status == SandboxStatus.PROVISIONING
    assert sandboxes[1].last_error is None


async def test_sandbox_mcp_servers_endpoint_returns_active_team_servers(
    client: AsyncClient,
    db_session: AsyncSession,
    mock_s3: dict[str, AsyncMock],
    mock_github: dict[str, AsyncMock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    test_key = Fernet.generate_key().decode("ascii")
    monkeypatch.setattr(settings, "MCP_ENCRYPTION_KEYS", test_key)
    monkeypatch.setattr(
        "app.core.security._resolve_host_ips",
        lambda _host, _port: ["93.184.216.34"],
    )
    _, _, circular_data = await _setup_repo_and_create_circular(
        client,
        user_id="user-admin",
        team_id="team-1",
        title="MCP Sandbox Test",
    )
    circular_id = str(circular_data["id"])

    other_team_resp = await client.post(
        "/v1/mcp-servers",
        headers={"Authorization": "Bearer mock-token-other-admin|team-2|org:admin"},
        json={
            "name": "other-team-server",
            "url": "https://mcp.other.example.com/core",
            "auth_type": "none",
            "is_active": True,
        },
    )
    assert other_team_resp.status_code == 201

    monkeypatch.setattr(
        mcp_provider,
        "_fetch_oauth_client_credentials_token",
        AsyncMock(side_effect=McpConnectionError("oauth down")),
    )

    db_session.add_all(
        [
            McpServer(
                team_id="team-1",
                created_by_id="user-admin",
                name="core-banking",
                url="https://mcp.bank.example.com/core",
                transport=McpTransport.STREAMABLE_HTTP,
                auth_type=McpAuthType.BEARER,
                is_active=True,
                encrypted_auth_config=encrypt_mcp_secret_payload(
                    {"token": "bank-bearer-secret"}
                ),
            ),
            McpServer(
                team_id="team-1",
                created_by_id="user-admin",
                name="failing-oauth",
                url="https://mcp.bank.example.com/oauth",
                transport=McpTransport.STREAMABLE_HTTP,
                auth_type=McpAuthType.OAUTH_CLIENT_CREDENTIALS,
                is_active=True,
                auth_metadata={
                    "token_url": "https://auth.bank.example.com/token",
                    "client_id": "cid",
                },
                encrypted_auth_config=encrypt_mcp_secret_payload(
                    {"client_secret": "oauth-secret"}
                ),
            ),
            McpServer(
                team_id="team-1",
                created_by_id="user-admin",
                name="db-parameters",
                url="https://mcp.bank.example.com/mc",
                transport=McpTransport.STREAMABLE_HTTP,
                auth_type=McpAuthType.API_KEY,
                is_active=True,
                auth_metadata={"header_name": "X-Bank-Key"},
                encrypted_auth_config=encrypt_mcp_secret_payload(
                    {"api_key": "mc-api-key-123"}
                ),
            ),
            McpServer(
                team_id="team-1",
                created_by_id="user-admin",
                name="disabled-server",
                url="https://mcp.bank.example.com/disabled",
                transport=McpTransport.STREAMABLE_HTTP,
                auth_type=McpAuthType.NONE,
                is_active=False,
            ),
        ]
    )
    await db_session.commit()

    sandbox_jwt = create_sandbox_jwt(circular_id, "team-1", ttl_seconds=3600)
    resp = await client.post(
        f"/v1/internal/sandboxes/{circular_id}/mcp-servers",
        headers={"Authorization": f"Bearer {sandbox_jwt}"},
    )
    assert resp.status_code == 200
    payload = resp.json()
    assert payload["circular_id"] == circular_id
    assert [s["name"] for s in payload["servers"]] == [
        "core-banking",
        "db-parameters",
    ]
    assert payload["servers"][0]["headers"] == {
        "Authorization": "Bearer bank-bearer-secret"
    }
    assert payload["servers"][1]["headers"] == {"X-Bank-Key": "mc-api-key-123"}

    # Terminated sandbox is rejected with 403
    await db_session.execute(
        sa_update(SandboxInstance)
        .where(col(SandboxInstance.circular_id) == UUID(circular_id))
        .values(status=SandboxStatus.TERMINATED)
    )
    await db_session.commit()
    term_resp = await client.post(
        f"/v1/internal/sandboxes/{circular_id}/mcp-servers",
        headers={"Authorization": f"Bearer {sandbox_jwt}"},
    )
    assert term_resp.status_code == 403


async def test_github_webhook_unmerged_close_and_completed_workflow_handling(
    client: AsyncClient,
    db_session: AsyncSession,
    mock_s3: dict[str, AsyncMock],
    mock_github: dict[str, AsyncMock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        temporal_provider,
        "start_circular_workflow",
        AsyncMock(return_value="circular-wf-multi-hook"),
    )
    _headers, repo_id_1, circular_data = await _setup_repo_and_create_circular(
        client,
        user_id="clerk_user_multi_hook",
        team_id="org_team_multi_hook",
        title="Multi-repo Webhook Circular",
        filename="multi-hook.pdf",
    )
    circular_id = str(circular_data["id"])

    repo_1 = (
        await db_session.execute(
            select(ConnectedRepository).where(
                col(ConnectedRepository.id) == UUID(repo_id_1)
            )
        )
    ).scalar_one()
    inst = (
        await db_session.execute(
            select(GitHubInstallation).where(
                col(GitHubInstallation.id) == repo_1.installation_id
            )
        )
    ).scalar_one()

    # Add a second repository linked to the same circular
    repo_2 = ConnectedRepository(
        github_repo_id=223344,
        full_name="global-finbank/ledger-service",
        default_branch="main",
        private=True,
        team_id="org_team_multi_hook",
        installation_id=inst.id,
        connected_by_id="clerk_user_multi_hook",
    )
    db_session.add(repo_2)
    await db_session.flush()
    link_2 = CircularRepository(
        team_id="org_team_multi_hook",
        circular_id=UUID(circular_id),
        repository_id=repo_2.id,
        pr_number=102,
        status=CircularRepositoryStatus.PR_OPEN,
    )
    db_session.add(link_2)
    await db_session.execute(
        sa_update(CircularRepository)
        .where(
            col(CircularRepository.circular_id) == UUID(circular_id),
            col(CircularRepository.repository_id) == UUID(repo_id_1),
        )
        .values(pr_number=101, status=CircularRepositoryStatus.PR_OPEN)
    )
    await db_session.execute(
        sa_update(RegulatoryCircular)
        .where(col(RegulatoryCircular.id) == UUID(circular_id))
        .values(status=CircularStatus.PR_OPEN)
    )
    await db_session.commit()

    monkeypatch.setattr(
        webhooks_router,
        "verify_github_webhook",
        lambda body, _sig: json.loads(body),
    )

    # 1. Unmerged PR close while workflow is running -> sets repo status CLOSED (not FAILED)
    signal_closed_mock = AsyncMock()
    monkeypatch.setattr(temporal_provider, "signal_pr_closed", signal_closed_mock)
    resp_1 = await client.post(
        "/v1/webhooks/github",
        headers={"X-GitHub-Event": "pull_request"},
        json={
            "action": "closed",
            "installation": {"id": 987654},
            "repository": {
                "id": repo_1.github_repo_id,
                "full_name": repo_1.full_name,
            },
            "pull_request": {"number": 101, "merged": False},
        },
    )
    assert resp_1.status_code == 200
    signal_closed_mock.assert_awaited_once()
    refreshed_link_1 = (
        await db_session.execute(
            select(CircularRepository).where(
                col(CircularRepository.circular_id) == UUID(circular_id),
                col(CircularRepository.repository_id) == UUID(repo_id_1),
            )
        )
    ).scalar_one()
    assert refreshed_link_1.status == CircularRepositoryStatus.CLOSED

    # 2. Second PR merges AFTER workflow already completed (RPCStatusCode.NOT_FOUND)
    # -> webhook succeeds (200) and syncs circular status to PARTIALLY_MERGED
    monkeypatch.setattr(
        temporal_provider,
        "signal_pr_closed",
        AsyncMock(
            side_effect=RPCError("workflow not found", RPCStatusCode.NOT_FOUND, b"")
        ),
    )
    resp_2 = await client.post(
        "/v1/webhooks/github",
        headers={"X-GitHub-Event": "pull_request"},
        json={
            "action": "closed",
            "installation": {"id": 987654},
            "repository": {
                "id": repo_2.github_repo_id,
                "full_name": repo_2.full_name,
            },
            "pull_request": {"number": 102, "merged": True},
        },
    )
    assert resp_2.status_code == 200
    refreshed_circular = (
        await db_session.execute(
            select(RegulatoryCircular).where(
                col(RegulatoryCircular.id) == UUID(circular_id)
            )
        )
    ).scalar_one()
    assert refreshed_circular.status == CircularStatus.PARTIALLY_MERGED
