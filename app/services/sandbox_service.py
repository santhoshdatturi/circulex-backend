import logging
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from app.core.config import settings
from app.core.errors import DependencyUnavailable, ErrorCode
from app.infrastructure.providers import temporal as temporal_provider
from app.models.circular import CircularStatus, RegulatoryCircular
from app.models.sandbox import SandboxInstance, SandboxStatus
from app.workflows.contracts import CircularWorkflowInput

logger = logging.getLogger(__name__)


async def start_circular_sandbox(
    db: AsyncSession,
    *,
    circular: RegulatoryCircular,
    s3_object_key: str,
    repository_ids: list[UUID],
) -> SandboxInstance:
    """Creates/updates SandboxInstance and starts the Temporal EC2 lifecycle workflow."""
    task_queue = f"sandbox-{circular.id}"
    sandbox = (
        await db.execute(
            select(SandboxInstance).where(
                col(SandboxInstance.circular_id) == circular.id,
                col(SandboxInstance.team_id) == circular.team_id,
            )
        )
    ).scalar_one_or_none()

    if sandbox is None:
        sandbox = SandboxInstance(
            team_id=circular.team_id,
            circular_id=circular.id,
            instance_type=settings.EC2_SANDBOX_INSTANCE_TYPE,
            ami_id=settings.EC2_SANDBOX_AMI_ID or None,
            region=settings.AWS_REGION,
            temporal_task_queue=task_queue,
            status=SandboxStatus.PROVISIONING,
        )
        db.add(sandbox)
    else:
        sandbox.status = SandboxStatus.PROVISIONING
        sandbox.last_error = None
        sandbox.updated_at = datetime.now(UTC)
        db.add(sandbox)

    await db.flush()

    workflow_input = CircularWorkflowInput(
        circular_id=str(circular.id),
        team_id=circular.team_id,
        s3_object_key=s3_object_key,
        sandbox_task_queue=task_queue,
        repository_ids=[str(rid) for rid in repository_ids],
        instance_type=sandbox.instance_type,
        stop_on_pr_wait=settings.EC2_SANDBOX_STOP_ON_PR_WAIT,
        boot_timeout_seconds=settings.TEMPORAL_SANDBOX_BOOT_TIMEOUT_SECONDS,
    )

    try:
        workflow_id = await temporal_provider.start_circular_workflow(workflow_input)
    except Exception as exc:
        logger.exception(
            "Failed to start Temporal workflow for circular_id=%s", circular.id
        )
        raise DependencyUnavailable(
            "Workflow orchestration service is temporarily unavailable.",
            code=ErrorCode.WORKFLOW_UNAVAILABLE,
        ) from exc

    circular.temporal_workflow_id = workflow_id
    circular.status = CircularStatus.QUEUED
    circular.updated_at = datetime.now(UTC)
    db.add(circular)
    await db.flush()
    await db.refresh(sandbox)
    return sandbox
