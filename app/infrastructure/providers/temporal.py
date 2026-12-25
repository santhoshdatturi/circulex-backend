import logging
from datetime import timedelta
from typing import Any, Optional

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
