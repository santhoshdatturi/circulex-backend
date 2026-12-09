import base64
import json
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from httpx import AsyncClient
from sqlalchemy import update as sa_update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from app.api.rest import webhooks as webhooks_router
from app.core.config import settings
from app.core.security import create_github_install_state
from app.infrastructure.providers import ec2 as ec2_provider
from app.infrastructure.providers import temporal as temporal_provider
from app.models.circular import (
    CircularRepository,
    CircularRepositoryStatus,
    RegulatoryCircular,
)
from app.models.file import StoredFile
from app.models.github import ConnectedRepository


async def test_build_sandbox_user_data_contains_runtime_env() -> None:
    encoded = ec2_provider.build_sandbox_user_data(
        circular_id="circ-123",
        s3_object_key="circulars/team-abc/file.pdf",
        temporal_task_queue="sandbox-circ-123",
    )
    decoded = base64.b64decode(encoded).decode("utf-8")
    assert "CIRCULAR_ID=circ-123" in decoded
    assert "CIRCULAR_S3_KEY=circulars/team-abc/file.pdf" in decoded
    assert "TEMPORAL_TASK_QUEUE=sandbox-circ-123" in decoded
    assert "circulex-agent-runtime.service" in decoded
    assert "circulex-agent-runtime" in decoded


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

    admin_headers = {
        "Authorization": "Bearer mock-token-clerk_user_1|org_team_1|org:admin"
    }
    team_id = "org_team_1"
    user_id = "clerk_user_1"

    # Ensure user & team exist via auth session
    session_resp = await client.post("/v1/auth/session", headers=admin_headers)
    assert session_resp.status_code == 200

    # Connect GitHub App installation & repos
    state = create_github_install_state(team_id, user_id)
    inst_resp = await client.post(
        "/v1/github/installations/callback",
        headers=admin_headers,
        json={"github_installation_id": 987654, "state": state},
    )
    assert inst_resp.status_code == 200

    repos_resp = await client.get("/v1/github/repositories", headers=admin_headers)
    assert repos_resp.status_code == 200
    repo_id = repos_resp.json()[0]["id"]

    # Request presigned upload URL
    upload_resp = await client.post(
        "/v1/files/upload-url",
        headers=admin_headers,
        json={
            "filename": "circular-2026.pdf",
            "mime_type": "application/pdf",
            "scope": "circulars",
        },
    )
    assert upload_resp.status_code == 201
    file_id = upload_resp.json()["file_id"]

    # Create circular -> automatically starts Temporal workflow & creates SandboxInstance
    circular_resp = await client.post(
        "/v1/circulars",
        headers=admin_headers,
        json={
            "title": "RBI Digital Lending Update",
            "regulator": "RBI",
            "file_id": file_id,
            "repository_ids": [repo_id],
        },
    )
    assert circular_resp.status_code == 201
    circular_data = circular_resp.json()
    circular_id = circular_data["id"]
    assert circular_data["temporal_workflow_id"] == "circular-wf-1"
    assert circular_data["status"] == "queued"
    start_wf_mock.assert_awaited_once()

    # Fetch sandbox status
    sandbox_resp = await client.get(
        f"/v1/circulars/{circular_id}/sandbox",
        headers=admin_headers,
    )
    assert sandbox_resp.status_code == 200
    assert sandbox_resp.json()["status"] == "provisioning"
    assert sandbox_resp.json()["temporal_task_queue"] == f"sandbox-{circular_id}"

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
        lambda body, sig: json.loads(body),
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
