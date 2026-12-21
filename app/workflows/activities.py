import asyncio
from datetime import UTC, datetime
from typing import Literal
from uuid import UUID

from sqlalchemy import case as sa_case
from sqlalchemy import update as sa_update
from sqlmodel import col
from temporalio import activity

from app.infrastructure.database import async_session_factory
from app.infrastructure.providers import ec2 as ec2_provider
from app.models.circular import (
    CircularRepository,
    CircularRepositoryStatus,
    CircularStatus,
    RegulatoryCircular,
)
from app.models.sandbox import SandboxInstance, SandboxStatus
from app.workflows.contracts import (
    ProvisionSandboxInput,
    ProvisionSandboxResult,
    RecordCircularPullRequestsInput,
    UpdateCircularStatusInput,
)


async def _update_sandbox_record(
    circular_id: str,
    *,
    status: SandboxStatus,
    ec2_instance_id: str | None = None,
    instance_type: str | None = None,
    ami_id: str | None = None,
    region: str | None = None,
    last_error: str | None = None,
    timestamp_field: Literal["provisioned_at", "stopped_at", "terminated_at"]
    | None = None,
    preserve_statuses: tuple[SandboxStatus, ...] = (),
) -> None:
    now = datetime.now(UTC)
    status_value: object = (
        sa_case(
            (
                col(SandboxInstance.status).in_(preserve_statuses),
                col(SandboxInstance.status),
            ),
            else_=status,
        )
        if preserve_statuses
        else status
    )
    values: dict[str, object] = {
        "status": status_value,
        "updated_at": now,
    }
    optional_fields = {
        "ec2_instance_id": ec2_instance_id,
        "instance_type": instance_type,
        "ami_id": ami_id,
        "region": region,
        "last_error": last_error[:2000] if last_error is not None else None,
    }
    for key, value in optional_fields.items():
        if value is not None:
            values[key] = value
    if timestamp_field is not None:
        values[timestamp_field] = now

    async with async_session_factory() as session:
        await session.execute(
            sa_update(SandboxInstance)
            .where(col(SandboxInstance.circular_id) == UUID(circular_id))
            .values(**values)
        )
        await session.commit()


async def _wait_until_running(
    instance_id: str, *, unexpected_states: tuple[str, ...]
) -> str:
    while True:
        state = await ec2_provider.describe_instance_state(instance_id)
        activity.heartbeat(state)
        if state == "running":
            return state
        if state in unexpected_states:
            raise RuntimeError(
                f"EC2 instance {instance_id} entered unexpected state '{state}'."
            )
        await asyncio.sleep(3)


@activity.defn(name="provision_sandbox_ec2")
async def provision_sandbox_ec2(
    payload: ProvisionSandboxInput,
) -> ProvisionSandboxResult:
    """Provisions an isolated EC2 sandbox and records its instance ID in Postgres."""
    result = await ec2_provider.provision_sandbox_instance(
        circular_id=payload.circular_id,
        team_id=payload.team_id,
        s3_object_key=payload.s3_object_key,
        temporal_task_queue=payload.sandbox_task_queue,
        instance_type=payload.instance_type,
        sandbox_api_jwt=payload.sandbox_api_jwt,
    )
    await _update_sandbox_record(
        payload.circular_id,
        status=SandboxStatus.PROVISIONING,
        ec2_instance_id=result["instance_id"],
        instance_type=result["instance_type"],
        ami_id=result["ami_id"],
        region=result["region"],
    )
    return ProvisionSandboxResult(
        instance_id=result["instance_id"],
        instance_type=result["instance_type"],
        ami_id=result["ami_id"],
        region=result["region"],
    )


@activity.defn(name="wait_for_ec2_running")
async def wait_for_ec2_running(instance_id: str, circular_id: str) -> str:
    """Polls EC2 state until the instance enters 'running'."""
    state = await _wait_until_running(
        instance_id,
        unexpected_states=("shutting-down", "terminated", "stopping", "stopped"),
    )
    await _update_sandbox_record(
        circular_id,
        status=SandboxStatus.RUNNING,
        timestamp_field="provisioned_at",
    )
    return state


@activity.defn(name="stop_sandbox_ec2")
async def stop_sandbox_ec2(instance_id: str, circular_id: str) -> None:
    """Stops the EC2 sandbox while preserving its EBS volume."""
    state = await ec2_provider.describe_instance_state(instance_id)
    if state in ("terminated", "shutting-down", "stopped", "stopping"):
        return

    await ec2_provider.stop_instance(instance_id)
    await _update_sandbox_record(
        circular_id,
        status=SandboxStatus.STOPPED,
        timestamp_field="stopped_at",
        preserve_statuses=(SandboxStatus.FAILED,),
    )


@activity.defn(name="start_sandbox_ec2")
async def start_sandbox_ec2(instance_id: str, circular_id: str) -> None:
    """Starts a stopped EC2 sandbox when PR review feedback arrives."""
    state = await ec2_provider.describe_instance_state(instance_id)
    if state == "stopped":
        await ec2_provider.start_instance(instance_id)
    await _wait_until_running(
        instance_id,
        unexpected_states=("shutting-down", "terminated"),
    )
    await _update_sandbox_record(circular_id, status=SandboxStatus.RUNNING)


@activity.defn(name="terminate_sandbox_ec2")
async def terminate_sandbox_ec2(instance_id: str, circular_id: str) -> None:
    """Terminates the EC2 sandbox and updates its audit record."""
    await _update_sandbox_record(circular_id, status=SandboxStatus.TERMINATING)
    await ec2_provider.terminate_instance(instance_id)
    await _update_sandbox_record(
        circular_id,
        status=SandboxStatus.TERMINATED,
        timestamp_field="terminated_at",
    )


@activity.defn(name="update_circular_status")
async def update_circular_status(payload: UpdateCircularStatusInput) -> None:
    """Persists circular workflow status transitions."""
    now = datetime.now(UTC)
    async with async_session_factory() as session:
        await session.execute(
            sa_update(RegulatoryCircular)
            .where(col(RegulatoryCircular.id) == UUID(payload.circular_id))
            .values(status=CircularStatus(payload.status), updated_at=now)
        )
        if payload.error_message:
            await session.execute(
                sa_update(SandboxInstance)
                .where(col(SandboxInstance.circular_id) == UUID(payload.circular_id))
                .values(
                    status=SandboxStatus.FAILED,
                    last_error=payload.error_message[:2000],
                    updated_at=now,
                )
            )
        await session.commit()


@activity.defn(name="record_circular_pull_requests")
async def record_circular_pull_requests(
    payload: RecordCircularPullRequestsInput,
) -> None:
    """Persists PR metadata opened by circulex-agent-runtime onto CircularRepository."""
    if not payload.pull_requests:
        return

    now = datetime.now(UTC)
    circular_uuid = UUID(payload.circular_id)
    async with async_session_factory() as session:
        for pr in payload.pull_requests:
            await session.execute(
                sa_update(CircularRepository)
                .where(
                    col(CircularRepository.circular_id) == circular_uuid,
                    col(CircularRepository.repository_id) == UUID(pr.repository_id),
                )
                .values(
                    branch_name=pr.branch_name,
                    pr_number=pr.pr_number,
                    pr_url=pr.pr_url,
                    status=CircularRepositoryStatus.PR_OPEN,
                    updated_at=now,
                )
            )
        await session.commit()
