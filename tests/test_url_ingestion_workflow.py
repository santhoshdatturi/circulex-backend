import asyncio
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID

import httpx
import pytest
from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import select
from temporalio import activity
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from app.core.config import settings
from app.infrastructure.providers import temporal as temporal_provider
from app.models.circular import CircularStatus, RegulatoryCircular
from app.models.file import StoredFile
from app.workflows import activities as workflow_activities
from app.workflows.circular_workflow import CircularImplementationWorkflow
from app.workflows.contracts import (
    ApplyPrFeedbackInput,
    ProvisionSandboxInput,
    ProvisionSandboxResult,
    PullRequestResult,
    RecordCircularPullRequestsInput,
    RunCompliancePipelineInput,
    UpdateCircularStatusInput,
    UrlIngestionWorkflowInput,
)
from app.workflows.url_ingestion_workflow import CircularUrlIngestionWorkflow
from tests import conftest as test_conftest


async def test_url_ingestion_validation_failure() -> None:
    """Marks circular failed without retrying non-retryable validation errors."""
    attempts = 0
    status_updates: list[UpdateCircularStatusInput] = []

    @activity.defn(name="ingest_circular_url_and_start_sandbox")
    async def mock_ingest(payload: UrlIngestionWorkflowInput) -> None:
        nonlocal attempts
        del payload
        attempts += 1
        raise ApplicationError(
            "Invalid or disallowed public URL.",
            type="ValidationFailed",
            non_retryable=True,
        )

    @activity.defn(name="update_circular_status")
    async def mock_status(payload: UpdateCircularStatusInput) -> None:
        status_updates.append(payload)

    async with (
        await WorkflowEnvironment.start_time_skipping() as env,
        Worker(
            env.client,
            task_queue="control-queue",
            workflows=[CircularUrlIngestionWorkflow],
            activities=[mock_ingest, mock_status],
        ),
    ):
        with pytest.raises(WorkflowFailureError):
            await env.client.execute_workflow(
                CircularUrlIngestionWorkflow.run,
                UrlIngestionWorkflowInput(
                    circular_id="circ-url-fail",
                    team_id="team-1",
                    user_id="user-1",
                    source_url="https://rbi.org.in/redirect-to-private",
                ),
                id="wf-url-ingest-fail",
                task_queue="control-queue",
            )

    assert attempts == 1
    assert len(status_updates) == 1
    assert status_updates[0].status == "failed"
    assert status_updates[0].error_message is not None


async def test_url_ingestion_queues_sandbox() -> None:
    """Completes URL ingestion and dispatches sandbox provisioning."""
    ingested: list[UrlIngestionWorkflowInput] = []

    @activity.defn(name="ingest_circular_url_and_start_sandbox")
    async def mock_ingest(payload: UrlIngestionWorkflowInput) -> None:
        ingested.append(payload)

    @activity.defn(name="update_circular_status")
    async def mock_status(payload: UpdateCircularStatusInput) -> None:
        del payload

    async with (
        await WorkflowEnvironment.start_time_skipping() as env,
        Worker(
            env.client,
            task_queue="control-queue",
            workflows=[CircularUrlIngestionWorkflow],
            activities=[mock_ingest, mock_status],
        ),
    ):
        result = await env.client.execute_workflow(
            CircularUrlIngestionWorkflow.run,
            UrlIngestionWorkflowInput(
                circular_id="circ-url-ok",
                team_id="team-1",
                user_id="user-1",
                source_url="https://rbi.org.in/doc.pdf",
            ),
            id="wf-url-ingest-ok",
            task_queue="control-queue",
        )

    assert result == "queued"
    assert len(ingested) == 1
    assert ingested[0].circular_id == "circ-url-ok"


async def test_url_ingestion_to_sandbox_e2e(
    client: AsyncClient,
    db_session: AsyncSession,
    mock_s3: dict[str, AsyncMock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verifies REST URL submission through CircularUrlIngestionWorkflow to CircularImplementationWorkflow."""
    monkeypatch.setattr(settings, "CLERK_SECRET_KEY", "")
    monkeypatch.setattr(settings, "TEMPORAL_SANDBOX_RETENTION_SECONDS", 0)
    monkeypatch.setattr("app.core.security._clerk_client", None)
    monkeypatch.setattr(
        "app.core.security._resolve_host_ips",
        lambda _host, _port: ["93.184.216.34"],
    )
    monkeypatch.setattr(
        workflow_activities,
        "async_session_factory",
        test_conftest.test_async_session_factory,
    )

    sample_html = b"""<!DOCTYPE html>
<html>
  <head><title>RBI Master Direction - Digital Lending</title></head>
  <body>
    <main>
      <h1>Digital Lending Directions</h1>
      <p>Regulated entities shall disclose annual percentage rate upfront.</p>
    </main>
  </body>
</html>"""

    class FakeStreamResponse:
        def __init__(self, body: bytes) -> None:
            self.status_code = 200
            self.headers = httpx.Headers({"content-type": "text/html; charset=utf-8"})
            self._body = body

        async def __aenter__(self) -> "FakeStreamResponse":
            return self

        async def __aexit__(self, *args: Any) -> None:
            del args

        async def aiter_bytes(self):
            yield self._body

    class FakeUrlClient:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            del args, kwargs

        async def __aenter__(self) -> "FakeUrlClient":
            return self

        async def __aexit__(self, *args: Any) -> None:
            del args

        def stream(
            self, method: str, url: str, headers: dict[str, str] | None = None
        ) -> FakeStreamResponse:
            del method, url, headers
            return FakeStreamResponse(sample_html)

    monkeypatch.setattr(
        "app.services.url_ingestion_service.httpx.AsyncClient", FakeUrlClient
    )

    seen_provision_inputs: list[ProvisionSandboxInput] = []
    seen_pipeline_inputs: list[RunCompliancePipelineInput] = []
    terminated_instances: list[str] = []

    @activity.defn(name="provision_sandbox_ec2")
    async def mock_provision_sandbox_ec2(
        payload: ProvisionSandboxInput,
    ) -> ProvisionSandboxResult:
        seen_provision_inputs.append(payload)
        return ProvisionSandboxResult(
            instance_id="i-e2e-url-001",
            instance_type=payload.instance_type,
            ami_id="ami-e2e",
            region="ap-south-1",
        )

    @activity.defn(name="wait_for_ec2_running")
    async def mock_wait_for_ec2_running(instance_id: str, circular_id: str) -> str:
        del instance_id, circular_id
        return "running"

    @activity.defn(name="record_circular_pull_requests")
    async def mock_record_circular_pull_requests(
        payload: RecordCircularPullRequestsInput,
    ) -> None:
        del payload

    @activity.defn(name="stop_sandbox_ec2")
    async def mock_stop_sandbox_ec2(instance_id: str, circular_id: str) -> None:
        del instance_id, circular_id

    @activity.defn(name="start_sandbox_ec2")
    async def mock_start_sandbox_ec2(instance_id: str, circular_id: str) -> None:
        del instance_id, circular_id

    @activity.defn(name="terminate_sandbox_ec2")
    async def mock_terminate_sandbox_ec2(instance_id: str, circular_id: str) -> None:
        del circular_id
        terminated_instances.append(instance_id)

    @activity.defn(name="run_compliance_pipeline")
    async def mock_run_compliance_pipeline(
        payload: RunCompliancePipelineInput,
    ) -> list[PullRequestResult]:
        seen_pipeline_inputs.append(payload)
        return []

    @activity.defn(name="apply_pr_feedback")
    async def mock_apply_pr_feedback(payload: ApplyPrFeedbackInput) -> None:
        del payload

    headers = {
        "Authorization": "Bearer mock-token-e2e_user|org_team_e2e|org:analyst",
    }
    source_url = "https://rbi.org.in/scripts/NotificationUser.aspx?Id=99999&Mode=0"

    async with await WorkflowEnvironment.start_time_skipping() as env:
        monkeypatch.setattr(
            temporal_provider,
            "get_temporal_client",
            AsyncMock(return_value=env.client),
        )

        create_resp = await client.post(
            f"{settings.API_V1_STR}/circulars",
            headers=headers,
            json={"source_url": source_url, "regulator": "RBI"},
        )
        assert create_resp.status_code == 201
        created = create_resp.json()
        circular_id = created["id"]
        assert created["status"] == "ingesting"
        assert created["file_id"] is None
        assert created["source_url"] == source_url
        assert created["temporal_workflow_id"] == f"circular-ingest-{circular_id}"

        async with (
            Worker(
                env.client,
                task_queue=settings.TEMPORAL_CONTROL_PLANE_TASK_QUEUE,
                workflows=[
                    CircularUrlIngestionWorkflow,
                    CircularImplementationWorkflow,
                ],
                activities=[
                    workflow_activities.ingest_circular_url_and_start_sandbox,
                    workflow_activities.update_circular_status,
                    mock_provision_sandbox_ec2,
                    mock_wait_for_ec2_running,
                    mock_record_circular_pull_requests,
                    mock_stop_sandbox_ec2,
                    mock_start_sandbox_ec2,
                    mock_terminate_sandbox_ec2,
                ],
            ),
            Worker(
                env.client,
                task_queue=f"sandbox-{circular_id}",
                activities=[mock_run_compliance_pipeline, mock_apply_pr_feedback],
            ),
        ):
            ingest_handle = env.client.get_workflow_handle(
                f"circular-ingest-{circular_id}"
            )
            ingest_result = await asyncio.wait_for(ingest_handle.result(), timeout=15)
            assert ingest_result == "queued"

            impl_handle = env.client.get_workflow_handle(f"circular-{circular_id}")
            impl_result = await asyncio.wait_for(impl_handle.result(), timeout=15)
            assert impl_result == "awaiting_review"

    db_session.expire_all()
    circular = (
        await db_session.execute(
            select(RegulatoryCircular).where(RegulatoryCircular.id == UUID(circular_id))
        )
    ).scalar_one()
    assert circular.title == "RBI Master Direction - Digital Lending"
    assert circular.status == CircularStatus.AWAITING_REVIEW
    assert circular.temporal_workflow_id == f"circular-{circular_id}"
    assert circular.file_id is not None

    stored_file = (
        await db_session.execute(
            select(StoredFile).where(StoredFile.id == circular.file_id)
        )
    ).scalar_one()
    assert stored_file.is_active is True
    assert stored_file.content_type == "text/markdown"

    expected_s3_key = f"circulars/{stored_file.object_key}"
    assert len(seen_provision_inputs) == 1
    assert seen_provision_inputs[0].s3_object_key == expected_s3_key
    assert len(seen_pipeline_inputs) == 1
    assert seen_pipeline_inputs[0].s3_object_key == expected_s3_key
    assert terminated_instances == ["i-e2e-url-001"]

    assert mock_s3["upload"].await_args is not None
    uploaded_md = mock_s3["upload"].await_args.args[0].decode("utf-8")
    assert "# Digital Lending Directions" in uploaded_md
