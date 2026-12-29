from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select
from temporalio.api.enums.v1 import PendingActivityState
from temporalio.converter import DataConverter
from temporalio.exceptions import (
    ActivityError,
    ApplicationError,
    RetryState,
    TimeoutType,
)
from temporalio.exceptions import (
    TimeoutError as TemporalTimeoutError,
)

from app.infrastructure.providers import temporal as temporal_provider
from app.models.mcp import McpServer
from app.models.sandbox import SandboxInstance, SandboxStatus
from app.services import auth_service
from app.workflows import activities as workflow_activities
from app.workflows.contracts import (
    RepoErrorDetail,
    TargetRepositorySpec,
    UpdateCircularStatusInput,
)
from app.workflows.failure_mapper import map_workflow_failure
from tests import conftest as test_conftest
from tests.test_sandbox_temporal import _setup_repo_and_create_circular


def _make_activity_error(
    *,
    activity_type: str,
    cause: BaseException,
    message: str = "Activity task failed",
) -> ActivityError:
    try:
        raise cause
    except BaseException as exc:
        err = ActivityError(
            message,
            scheduled_event_id=1,
            started_event_id=2,
            identity="worker-1",
            activity_type=activity_type,
            activity_id="act-1",
            retry_state=RetryState.MAXIMUM_ATTEMPTS_REACHED,
        )
        err.__cause__ = exc
        return err


def test_failure_mapper_suppresses_raw_errors_and_maps_timeouts() -> None:
    repos = [
        TargetRepositorySpec(
            repository_id="11111111-1111-1111-1111-111111111111",
            github_repo_id=1,
            full_name="org/core-rules",
            default_branch="main",
            github_installation_id=10,
        )
    ]

    # Raw internal RuntimeError inside EC2 provisioning should not leak internal text
    raw_err = _make_activity_error(
        activity_type="provision_sandbox_ec2",
        cause=ApplicationError("boto3 SecretKey leaked at /opt/aws"),
    )
    mapped = map_workflow_failure(raw_err, repositories=repos)
    assert mapped.error_code == "sandbox_provision_failed"
    assert "SecretKey" not in mapped.safe_message
    assert "boto3" not in mapped.safe_message
    assert "SecretKey" in mapped.raw_detail

    # Schedule-to-start timeout on run_compliance_pipeline maps to sandbox_boot_timeout
    boot_timeout = _make_activity_error(
        activity_type="run_compliance_pipeline",
        cause=TemporalTimeoutError(
            "activity ScheduleToStart timeout",
            type=TimeoutType.SCHEDULE_TO_START,
            last_heartbeat_details=[],
        ),
    )
    mapped_boot = map_workflow_failure(boot_timeout, repositories=repos)
    assert mapped_boot.error_code == "sandbox_boot_timeout"
    assert "timed out while starting up" in mapped_boot.safe_message

    # Feedback failure resolves repository_id from full_name even when omitted
    fb_err = _make_activity_error(
        activity_type="apply_pr_feedback",
        cause=ApplicationError(
            "Internal pytest trace",
            {
                "error_code": "pr_feedback_failed",
                "safe_message": "Could not apply PR review feedback on org/core-rules.",
                "failed_repos": [
                    {
                        "repository_id": "",
                        "full_name": "org/core-rules",
                        "error_code": "pr_feedback_failed",
                        "error_message": "Checks failed for org/core-rules.",
                    }
                ],
            },
            type="pr_feedback_failed",
        ),
    )
    mapped_fb = map_workflow_failure(
        fb_err,
        repositories=repos,
        fallback_code="pr_feedback_failed",
        target_repo="org/core-rules",
    )
    assert mapped_fb.error_code == "pr_feedback_failed"
    assert mapped_fb.safe_message == "Could not apply PR review feedback on org/core-rules."
    assert len(mapped_fb.repo_errors) == 1
    assert mapped_fb.repo_errors[0].repository_id == "11111111-1111-1111-1111-111111111111"
    assert mapped_fb.repo_errors[0].error_message == "Checks failed for org/core-rules."

    blocked_err = _make_activity_error(
        activity_type="ingest_circular_url_and_start_sandbox",
        cause=ApplicationError(
            "The source website blocked automated access to this URL.",
            type="url_access_blocked",
            non_retryable=True,
        ),
    )
    mapped_blocked = map_workflow_failure(
        blocked_err, fallback_code="url_ingestion_failed"
    )
    assert mapped_blocked.error_code == "url_access_blocked"
    assert "blocked automated access" in mapped_blocked.safe_message


async def test_describe_circular_live_stage_decodes_heartbeat(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dc = DataConverter.default
    encoded_payloads = await dc.encode([{"stage": "running_coding_agent", "detail": "attempt=2"}])

    pending = SimpleNamespace(
        activity_type=SimpleNamespace(name="run_compliance_pipeline"),
        state=PendingActivityState.PENDING_ACTIVITY_STATE_STARTED,
        heartbeat_details=SimpleNamespace(payloads=encoded_payloads),
    )
    fake_desc = SimpleNamespace(
        data_converter=dc,
        raw_description=SimpleNamespace(pending_activities=[pending]),
    )
    fake_handle = SimpleNamespace(describe=AsyncMock(return_value=fake_desc))
    fake_client = SimpleNamespace(get_workflow_handle=lambda _wf_id: fake_handle)
    monkeypatch.setattr(
        temporal_provider,
        "get_temporal_client",
        AsyncMock(return_value=fake_client),
    )

    stage, detail = await temporal_provider.describe_circular_live_stage("circular-123")
    assert stage == "running_coding_agent"
    assert detail == "attempt=2"

    # Also test scheduled run_compliance_pipeline before EC2 worker polls
    pending_sched = SimpleNamespace(
        activity_type=SimpleNamespace(name="run_compliance_pipeline"),
        state=PendingActivityState.PENDING_ACTIVITY_STATE_SCHEDULED,
        heartbeat_details=SimpleNamespace(payloads=[]),
    )
    fake_desc.raw_description.pending_activities = [pending_sched]
    stage2, detail2 = await temporal_provider.describe_circular_live_stage("circular-123")
    assert stage2 == "booting_sandbox"
    assert detail2 is None


async def test_circular_api_surfaces_errors_live_stage_and_clears_on_retry(
    client: AsyncClient,
    db_session: AsyncSession,
    mock_s3: dict[str, AsyncMock],
    mock_github: dict[str, AsyncMock],
    mock_temporal: AsyncMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    del mock_s3, mock_github, mock_temporal
    monkeypatch.setattr(
        workflow_activities,
        "async_session_factory",
        test_conftest.test_async_session_factory,
    )
    headers, repo_id, created = await _setup_repo_and_create_circular(
        client,
        user_id="usr_err_1",
        team_id="org_err_1",
        title="RBI Error Surfacing Test",
    )
    circular_id = str(created["id"])

    monkeypatch.setattr(
        temporal_provider,
        "describe_circular_live_stage",
        AsyncMock(return_value=("interpreting_circular", "attempt=1")),
    )
    detail_active = await client.get(f"/v1/circulars/{circular_id}", headers=headers)
    assert detail_active.status_code == 200
    assert detail_active.json()["live_stage"] == "interpreting_circular"
    assert detail_active.json()["live_stage_detail"] == "attempt=1"

    await workflow_activities.update_circular_status(
        UpdateCircularStatusInput(
            circular_id=circular_id,
            status="failed",
            error_code="verification_failed",
            error_message="Automated changes failed verification checks on org/repo.",
            raw_error="AssertionError: detailed internal trace",
            repo_errors=[
                RepoErrorDetail(
                    repository_id=repo_id,
                    error_code="verification_failed",
                    error_message="Automated verification checks failed for org/repo.",
                )
            ],
        )
    )

    detail_failed = await client.get(f"/v1/circulars/{circular_id}", headers=headers)
    assert detail_failed.status_code == 200
    failed_body = detail_failed.json()
    assert failed_body["status"] == "failed"
    assert failed_body["error_code"] == "verification_failed"
    assert (
        failed_body["error_message"]
        == "Automated changes failed verification checks on org/repo."
    )
    assert failed_body["failed_at"] is not None
    assert failed_body["live_stage"] is None
    assert failed_body["repositories"][0]["status"] == "failed"
    assert failed_body["repositories"][0]["error_code"] == "verification_failed"
    assert (
        failed_body["repositories"][0]["error_message"]
        == "Automated verification checks failed for org/repo."
    )

    list_resp = await client.get("/v1/circulars", headers=headers)
    assert list_resp.status_code == 200
    assert list_resp.json()[0]["error_code"] == "verification_failed"
    assert (
        list_resp.json()[0]["error_message"]
        == "Automated changes failed verification checks on org/repo."
    )

    # Retry clears circular and repository errors while preserving prior SandboxInstance.last_error
    retry_resp = await client.post(f"/v1/circulars/{circular_id}/retry", headers=headers)
    assert retry_resp.status_code == 200
    retried = retry_resp.json()
    assert retried["status"] == "queued"
    assert retried["error_code"] is None
    assert retried["error_message"] is None
    assert retried["failed_at"] is None
    assert retried["repositories"][0]["status"] == "pending"
    assert retried["repositories"][0]["error_code"] is None
    assert retried["repositories"][0]["error_message"] is None

    db_session.expire_all()
    sandboxes = list(
        (
            await db_session.execute(
                select(SandboxInstance)
                .where(SandboxInstance.billing_circular_id == UUID(circular_id))
                .order_by(col(SandboxInstance.attempt_number).asc())
            )
        )
        .scalars()
        .all()
    )
    assert len(sandboxes) == 2
    assert sandboxes[0].status == SandboxStatus.FAILED
    assert sandboxes[0].last_error == "AssertionError: detailed internal trace"
    assert sandboxes[1].status == SandboxStatus.PROVISIONING


async def test_url_ingestion_failure_persists_without_sandbox(
    client: AsyncClient,
    db_session: AsyncSession,
    mock_temporal: AsyncMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    del mock_temporal
    monkeypatch.setattr(
        "app.core.security._resolve_host_ips",
        lambda _host, _port: ["93.184.216.34"],
    )
    monkeypatch.setattr(
        workflow_activities,
        "async_session_factory",
        test_conftest.test_async_session_factory,
    )
    headers = {"Authorization": "Bearer mock-token-usr_url_err|org_url_err|org:analyst"}
    await auth_service.ensure_user_and_team_exist(
        db_session, user_id="usr_url_err", team_id="org_url_err"
    )
    db_session.add(
        McpServer(
            team_id="org_url_err",
            created_by_id="usr_url_err",
            name="Core Banking MCP",
            url="https://mcp.bank.example.com/mcp",
            is_active=True,
        )
    )
    await db_session.commit()
    create_resp = await client.post(
        "/v1/circulars",
        headers=headers,
        json={"source_url": "https://rbi.org.in/missing.pdf", "regulator": "RBI"},
    )
    assert create_resp.status_code == 201
    circular_id = str(create_resp.json()["id"])

    await workflow_activities.update_circular_status(
        UpdateCircularStatusInput(
            circular_id=circular_id,
            status="failed",
            error_code="url_unreachable",
            error_message="Could not download the circular from the provided URL.",
            raw_error="HTTP 404",
        )
    )

    detail = await client.get(f"/v1/circulars/{circular_id}", headers=headers)
    assert detail.status_code == 200
    body = detail.json()
    assert body["status"] == "failed"
    assert body["error_code"] == "url_unreachable"
    assert body["error_message"] == "Could not download the circular from the provided URL."
    assert body["failed_at"] is not None

    db_session.expire_all()
    sandboxes = list(
        (
            await db_session.execute(
                select(SandboxInstance).where(
                    SandboxInstance.billing_circular_id == UUID(circular_id)
                )
            )
        )
        .scalars()
        .all()
    )
    assert sandboxes == []
