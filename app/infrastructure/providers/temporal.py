import logging
from datetime import timedelta
from typing import Any, Optional

from temporalio.api.enums.v1 import PendingActivityState
from temporalio.client import Client
from temporalio.common import WorkflowIDReusePolicy
from temporalio.contrib.opentelemetry import TracingInterceptor

from app.core.config import settings
from app.workflows.circular_workflow import CircularImplementationWorkflow
from app.workflows.contracts import (
    CircularWorkflowInput,
    PrClosedSignal,
    PrReviewFeedbackSignal,
    UrlIngestionWorkflowInput,
)
from app.workflows.url_ingestion_workflow import CircularUrlIngestionWorkflow

logger = logging.getLogger(__name__)

_client: Optional[Client] = None


async def get_temporal_client() -> Client:
    """Returns a cached Temporal client connected to local Temporal or Temporal Cloud."""
    global _client
    if _client is not None:
        return _client

    _client = await Client.connect(
        settings.TEMPORAL_ADDRESS,
        namespace=settings.TEMPORAL_NAMESPACE,
        api_key=settings.TEMPORAL_API_KEY or None,
        tls=bool(settings.TEMPORAL_API_KEY or settings.TEMPORAL_TLS_ENABLED),
        interceptors=[TracingInterceptor()] if settings.OTEL_ENABLED else [],
    )
    return _client


async def init_temporal_client() -> None:
    """Initializes the shared Temporal client on application startup."""
    await get_temporal_client()


async def close_temporal_client() -> None:
    """Resets the cached Temporal client reference on application shutdown."""
    global _client
    _client = None


async def start_circular_workflow(payload: CircularWorkflowInput) -> str:
    """Starts the durable CircularImplementationWorkflow and returns its workflow ID."""
    client = await get_temporal_client()
    workflow_id = f"circular-{payload.circular_id}"
    await client.start_workflow(
        CircularImplementationWorkflow.run,
        payload,
        id=workflow_id,
        task_queue=settings.TEMPORAL_CONTROL_PLANE_TASK_QUEUE,
        execution_timeout=timedelta(days=payload.pr_review_timeout_days + 2),
    )
    return workflow_id


async def start_url_ingestion_workflow(payload: UrlIngestionWorkflowInput) -> str:
    """Starts CircularUrlIngestionWorkflow on the control-plane queue and returns its ID."""
    client = await get_temporal_client()
    workflow_id = f"circular-ingest-{payload.circular_id}"
    await client.start_workflow(
        CircularUrlIngestionWorkflow.run,
        payload,
        id=workflow_id,
        task_queue=settings.TEMPORAL_CONTROL_PLANE_TASK_QUEUE,
        execution_timeout=timedelta(minutes=15),
        id_reuse_policy=WorkflowIDReusePolicy.ALLOW_DUPLICATE,
    )
    return workflow_id


async def cancel_workflow(workflow_id: str) -> None:
    """Cancels an in-flight Temporal workflow execution."""
    client = await get_temporal_client()
    handle = client.get_workflow_handle(workflow_id)
    await handle.cancel()


async def _signal_workflow(workflow_id: str, signal: Any, *args: Any) -> None:
    client = await get_temporal_client()
    handle = client.get_workflow_handle(workflow_id)
    await handle.signal(signal, *args)


async def signal_pr_review_feedback(
    workflow_id: str, signal: PrReviewFeedbackSignal
) -> None:
    """Signals a running CircularImplementationWorkflow with PR review feedback."""
    await _signal_workflow(
        workflow_id, CircularImplementationWorkflow.pr_review_feedback, signal
    )


async def signal_pr_closed(workflow_id: str, signal: PrClosedSignal) -> None:
    """Signals a running CircularImplementationWorkflow that its PR was merged/closed."""
    await _signal_workflow(
        workflow_id, CircularImplementationWorkflow.pr_closed, signal
    )


async def signal_terminate_sandbox(workflow_id: str) -> None:
    """Signals a running CircularImplementationWorkflow to terminate its EC2 sandbox."""
    await _signal_workflow(
        workflow_id, CircularImplementationWorkflow.terminate_sandbox
    )


_ACTIVITY_STAGE_MAP: dict[str, str] = {
    "ingest_circular_url_and_start_sandbox": "fetching_url",
    "provision_sandbox_ec2": "provisioning_sandbox",
    "wait_for_ec2_running": "booting_sandbox",
    "start_sandbox_ec2": "resuming_sandbox",
    "stop_sandbox_ec2": "stopping_sandbox",
    "record_circular_pull_requests": "recording_pull_requests",
    "run_compliance_pipeline": "starting_pipeline",
    "apply_pr_feedback": "applying_pr_feedback",
}

_SCHEDULED_STAGE_MAP: dict[str, str] = {
    "run_compliance_pipeline": "booting_sandbox",
    "apply_pr_feedback": "resuming_sandbox",
}


def _sanitize_stage_detail(raw_detail: Any) -> str | None:
    if not isinstance(raw_detail, str):
        return None
    cleaned = " ".join(raw_detail.split()).strip()
    if not cleaned or cleaned.startswith("circulars/"):
        return None
    return cleaned[:160]


async def describe_circular_live_stage(
    workflow_id: str,
) -> tuple[str | None, str | None]:
    """Queries Temporal workflow description for the active activity stage and detail."""
    try:
        client = await get_temporal_client()
        handle = client.get_workflow_handle(workflow_id)
        desc = await handle.describe()
    except Exception:
        logger.debug(
            "Unable to describe Temporal workflow %s for live stage",
            workflow_id,
            exc_info=True,
        )
        return None, None

    raw_desc = getattr(desc, "raw_description", None)
    pending_activities = (
        list(getattr(raw_desc, "pending_activities", ()) or ())
        if raw_desc is not None
        else []
    )
    if not pending_activities:
        return None, None

    # Prefer worker-facing activities if multiple activities are pending.
    preferred_order = (
        "run_compliance_pipeline",
        "apply_pr_feedback",
        "wait_for_ec2_running",
        "start_sandbox_ec2",
        "provision_sandbox_ec2",
        "ingest_circular_url_and_start_sandbox",
        "stop_sandbox_ec2",
    )
    by_name = {
        getattr(getattr(act, "activity_type", None), "name", ""): act
        for act in pending_activities
    }
    target = next(
        (by_name[name] for name in preferred_order if name in by_name),
        pending_activities[0],
    )
    activity_name = getattr(getattr(target, "activity_type", None), "name", "")
    state = getattr(target, "state", 0)
    heartbeat_details = getattr(target, "heartbeat_details", None)
    payloads = list(getattr(heartbeat_details, "payloads", ()) or ())

    if payloads:
        try:
            decoded = await desc.data_converter.decode(payloads)
            if decoded and isinstance(decoded[0], dict):
                stage = decoded[0].get("stage")
                detail = _sanitize_stage_detail(decoded[0].get("detail"))
                if isinstance(stage, str) and stage.strip():
                    return stage.strip(), detail
            elif decoded and isinstance(decoded[0], str) and activity_name == "wait_for_ec2_running":
                return "booting_sandbox", None
        except Exception:
            logger.debug(
                "Failed decoding Temporal heartbeat payloads for workflow %s",
                workflow_id,
                exc_info=True,
            )

    if (
        state == PendingActivityState.PENDING_ACTIVITY_STATE_SCHEDULED
        and activity_name in _SCHEDULED_STAGE_MAP
    ):
        return _SCHEDULED_STAGE_MAP[activity_name], None

    return _ACTIVITY_STAGE_MAP.get(activity_name), None
