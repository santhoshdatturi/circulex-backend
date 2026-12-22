import asyncio
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import update as sa_update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select
from temporalio import activity

from app.core.pricing import ensure_pricing_fresh, get_ebs_hourly_rate
from app.infrastructure.database import async_session_factory
from app.infrastructure.providers import ec2 as ec2_provider
from app.models.circular import (
    CircularRepository,
    CircularRepositoryStatus,
    CircularStatus,
    RegulatoryCircular,
)
from app.models.sandbox import SandboxInstance, SandboxStatus
from app.services import usage_service
from app.workflows.contracts import (
    ProvisionSandboxInput,
    ProvisionSandboxResult,
    RecordCircularPullRequestsInput,
    UpdateCircularStatusInput,
)


async def _find_target_sandbox(
    session: AsyncSession,
    circular_id: str,
    *,
    ec2_instance_id: str | None = None,
) -> SandboxInstance | None:
    circular_uuid = UUID(circular_id)
    base_stmt = select(SandboxInstance).where(
        col(SandboxInstance.billing_circular_id) == circular_uuid
    )
    ordering = (
        col(SandboxInstance.attempt_number).desc(),
        col(SandboxInstance.created_at).desc(),
    )
    if ec2_instance_id:
        match = (
            (
                await session.execute(
                    base_stmt.where(
                        col(SandboxInstance.ec2_instance_id) == ec2_instance_id
                    ).order_by(*ordering)
                )
            )
            .scalars()
            .first()
        )
        if match is not None:
            return match

    return (await session.execute(base_stmt.order_by(*ordering))).scalars().first()


async def _update_target_sandbox(
    circular_id: str,
    *,
    ec2_instance_id: str | None = None,
    preload_pricing: bool = False,
    mutate: Callable[[AsyncSession, SandboxInstance, datetime], Awaitable[None]],
) -> None:
    now = datetime.now(UTC)
    async with async_session_factory() as session:
        if preload_pricing:
            await ensure_pricing_fresh(session)
        sandbox = await _find_target_sandbox(
            session, circular_id, ec2_instance_id=ec2_instance_id
        )
        if sandbox is not None:
            await mutate(session, sandbox, now)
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

    async def _apply(
        _session: AsyncSession, sandbox: SandboxInstance, now: datetime
    ) -> None:
        sandbox.status = SandboxStatus.PROVISIONING
        sandbox.ec2_instance_id = result["instance_id"]
        sandbox.instance_type = result["instance_type"]
        sandbox.ami_id = result["ami_id"]
        sandbox.region = result["region"]
        if "ebs_volume_gb" in result:
            sandbox.ebs_volume_gb = int(result["ebs_volume_gb"])
        if "ebs_volume_type" in result:
            sandbox.ebs_volume_type = str(result["ebs_volume_type"])
        sandbox.ebs_hourly_rate_usd = get_ebs_hourly_rate(
            volume_gb=sandbox.ebs_volume_gb,
            volume_type=sandbox.ebs_volume_type,
            region=sandbox.region,
        )
        sandbox.updated_at = now
        _session.add(sandbox)

    await _update_target_sandbox(
        payload.circular_id, preload_pricing=True, mutate=_apply
    )

    return ProvisionSandboxResult(
        instance_id=result["instance_id"],
        instance_type=result["instance_type"],
        ami_id=result["ami_id"],
        region=result["region"],
    )


@activity.defn(name="wait_for_ec2_running")
async def wait_for_ec2_running(instance_id: str, circular_id: str) -> str:
    """Polls EC2 state until the instance enters 'running' and opens a compute interval."""
    state = await _wait_until_running(
        instance_id,
        unexpected_states=("shutting-down", "terminated", "stopping", "stopped"),
    )

    async def _apply(
        session: AsyncSession, sandbox: SandboxInstance, now: datetime
    ) -> None:
        sandbox.status = SandboxStatus.RUNNING
        if sandbox.provisioned_at is None:
            sandbox.provisioned_at = now
        sandbox.updated_at = now
        session.add(sandbox)
        await session.flush()
        await usage_service.open_compute_interval(
            session, sandbox=sandbox, started_at=now
        )

    await _update_target_sandbox(
        circular_id, ec2_instance_id=instance_id, mutate=_apply
    )
    return state


@activity.defn(name="stop_sandbox_ec2")
async def stop_sandbox_ec2(instance_id: str, circular_id: str) -> None:
    """Stops the EC2 sandbox while waiting for human PR review and closes compute interval."""
    state = await ec2_provider.describe_instance_state(instance_id)
    if state not in ("terminated", "shutting-down", "stopped", "stopping"):
        await ec2_provider.stop_instance(instance_id)

    async def _apply(
        session: AsyncSession, sandbox: SandboxInstance, now: datetime
    ) -> None:
        if sandbox.status != SandboxStatus.FAILED and state not in (
            "terminated",
            "shutting-down",
        ):
            sandbox.status = SandboxStatus.STOPPED
        sandbox.updated_at = now
        session.add(sandbox)
        await usage_service.close_open_compute_intervals(
            session, sandbox=sandbox, ended_at=now
        )

    await _update_target_sandbox(
        circular_id, ec2_instance_id=instance_id, mutate=_apply
    )


@activity.defn(name="start_sandbox_ec2")
async def start_sandbox_ec2(instance_id: str, circular_id: str) -> None:
    """Starts a stopped EC2 sandbox when PR review feedback arrives and opens a compute interval."""
    state = await ec2_provider.describe_instance_state(instance_id)
    if state == "stopped":
        await ec2_provider.start_instance(instance_id)
    await _wait_until_running(
        instance_id,
        unexpected_states=("shutting-down", "terminated"),
    )

    async def _apply(
        session: AsyncSession, sandbox: SandboxInstance, now: datetime
    ) -> None:
        sandbox.status = SandboxStatus.RUNNING
        sandbox.updated_at = now
        session.add(sandbox)
        await session.flush()
        await usage_service.open_compute_interval(
            session, sandbox=sandbox, started_at=now
        )

    await _update_target_sandbox(
        circular_id, ec2_instance_id=instance_id, mutate=_apply
    )


@activity.defn(name="terminate_sandbox_ec2")
async def terminate_sandbox_ec2(instance_id: str, circular_id: str) -> None:
    """Terminates the EC2 sandbox, closes open compute intervals, and finalizes EBS cost."""

    async def _mark_terminating(
        session: AsyncSession, sandbox: SandboxInstance, now: datetime
    ) -> None:
        sandbox.status = SandboxStatus.TERMINATING
        sandbox.updated_at = now
        session.add(sandbox)

    await _update_target_sandbox(
        circular_id, ec2_instance_id=instance_id, mutate=_mark_terminating
    )

    await ec2_provider.terminate_instance(instance_id)

    async def _mark_terminated(
        session: AsyncSession, sandbox: SandboxInstance, now: datetime
    ) -> None:
        sandbox.status = SandboxStatus.TERMINATED
        await usage_service.close_open_compute_intervals(
            session, sandbox=sandbox, ended_at=now
        )
        await usage_service.finalize_sandbox_ebs_cost(
            session, sandbox=sandbox, terminated_at=now
        )

    await _update_target_sandbox(
        circular_id, ec2_instance_id=instance_id, mutate=_mark_terminated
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
            sandbox = await _find_target_sandbox(session, payload.circular_id)
            if sandbox is not None:
                sandbox.status = SandboxStatus.FAILED
                sandbox.last_error = payload.error_message[:2000]
                sandbox.updated_at = now
                session.add(sandbox)
                await usage_service.close_open_compute_intervals(
                    session, sandbox=sandbox, ended_at=now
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
