import asyncio
import contextlib
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import update as sa_update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select
from temporalio import activity
from temporalio.exceptions import ApplicationError

from app.core.errors import ExternalServiceFailed, ValidationFailed
from app.core.pricing import ensure_pricing_fresh, get_ebs_hourly_rate
from app.infrastructure.database import async_session_factory
from app.infrastructure.providers import ec2 as ec2_provider
from app.infrastructure.storage import operations as storage_ops
from app.infrastructure.storage.enums import StorageScope
from app.models.circular import (
    CircularRepository,
    CircularRepositoryStatus,
    CircularStatus,
    RegulatoryCircular,
)
from app.models.file import StoredFile
from app.models.sandbox import SandboxInstance, SandboxStatus
from app.services import (
    sandbox_service,
    storage_service,
    url_ingestion_service,
    usage_service,
)
from app.workflows.contracts import (
    ProvisionSandboxInput,
    ProvisionSandboxResult,
    RecordCircularPullRequestsInput,
    UpdateCircularStatusInput,
    UrlIngestionWorkflowInput,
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


@activity.defn(name="ingest_circular_url_and_start_sandbox")
async def ingest_circular_url_and_start_sandbox(
    payload: UrlIngestionWorkflowInput,
) -> None:
    """Downloads a circular URL into S3, attaches StoredFile, and starts the sandbox workflow."""
    circular_uuid = UUID(payload.circular_id)
    uploaded_object_key: str | None = None

    async with async_session_factory() as session:
        circular = (
            await session.execute(
                select(RegulatoryCircular).where(
                    col(RegulatoryCircular.id) == circular_uuid,
                    col(RegulatoryCircular.team_id) == payload.team_id,
                )
            )
        ).scalar_one_or_none()
        if circular is None:
            return

        if circular.file_id is not None:
            existing_file = (
                await session.execute(
                    select(StoredFile).where(
                        col(StoredFile.id) == circular.file_id,
                        col(StoredFile.team_id) == payload.team_id,
                    )
                )
            ).scalar_one_or_none()
            if existing_file is None:
                raise ApplicationError(
                    "Linked circular file was not found.",
                    non_retryable=True,
                )
            s3_object_key = f"{StorageScope.CIRCULAR.value}/{existing_file.object_key}"
        else:
            try:
                fetched = await url_ingestion_service.fetch_circular_from_url(
                    payload.source_url
                )
            except ValidationFailed as exc:
                lower_msg = exc.safe_message.lower()
                err_code = (
                    "url_unsupported_format"
                    if "unsupported" in lower_msg
                    or "readable circular content" in lower_msg
                    or "enough content" in lower_msg
                    else "url_invalid"
                )
                raise ApplicationError(
                    exc.safe_message,
                    {
                        "error_code": err_code,
                        "safe_message": exc.safe_message,
                    },
                    type=err_code,
                    non_retryable=True,
                ) from exc
            except ExternalServiceFailed as exc:
                raise ApplicationError(
                    exc.safe_message,
                    {
                        "error_code": "url_unreachable",
                        "safe_message": exc.safe_message,
                    },
                    type="url_unreachable",
                    non_retryable=False,
                ) from exc

            stored_file = await storage_service.create_uploaded_file_from_bytes(
                session,
                team_id=payload.team_id,
                user_id=payload.user_id,
                filename=fetched.filename,
                mime_type=fetched.mime_type,
                data=fetched.data,
                scope=StorageScope.CIRCULAR,
                is_active=True,
            )
            uploaded_object_key = stored_file.object_key
            s3_object_key = f"{StorageScope.CIRCULAR.value}/{stored_file.object_key}"
            circular.file_id = stored_file.id
            if not payload.preserve_title:
                circular.title = fetched.inferred_title
            circular.updated_at = datetime.now(UTC)
            session.add(circular)
            await session.flush()

        try:
            await sandbox_service.start_circular_sandbox(
                session,
                circular=circular,
                s3_object_key=s3_object_key,
                repository_ids=[UUID(repo_id) for repo_id in payload.repository_ids],
            )
            await session.commit()
        except Exception:
            await session.rollback()
            if uploaded_object_key is not None:
                with contextlib.suppress(Exception):
                    await storage_ops.delete(
                        scope=StorageScope.CIRCULAR,
                        object_key=uploaded_object_key,
                    )
            raise


@activity.defn(name="update_circular_status")
async def update_circular_status(payload: UpdateCircularStatusInput) -> None:
    """Persists circular workflow status transitions and safe failure details."""
    now = datetime.now(UTC)
    circular_uuid = UUID(payload.circular_id)
    circular_values: dict[str, object] = {
        "status": CircularStatus(payload.status),
        "updated_at": now,
    }
    if payload.clear_error:
        circular_values["error_code"] = None
        circular_values["error_message"] = None
        circular_values["failed_at"] = None
    elif payload.error_code is not None or payload.error_message is not None:
        circular_values["error_code"] = (
            payload.error_code[:64] if payload.error_code else None
        )
        circular_values["error_message"] = (
            payload.error_message[:500] if payload.error_message else None
        )
        circular_values["failed_at"] = now

    async with async_session_factory() as session:
        await session.execute(
            sa_update(RegulatoryCircular)
            .where(col(RegulatoryCircular.id) == circular_uuid)
            .values(**circular_values)
        )

        if payload.clear_repo_errors:
            await session.execute(
                sa_update(CircularRepository)
                .where(col(CircularRepository.circular_id) == circular_uuid)
                .values(error_code=None, error_message=None, updated_at=now)
            )

        if payload.repo_errors:
            repo_uuids = [UUID(repo_err.repository_id) for repo_err in payload.repo_errors]
            links_by_repo_id = {
                link.repository_id: link
                for link in (
                    await session.execute(
                        select(CircularRepository).where(
                            col(CircularRepository.circular_id) == circular_uuid,
                            col(CircularRepository.repository_id).in_(repo_uuids),
                        )
                    )
                )
                .scalars()
                .all()
            }
            for repo_err in payload.repo_errors:
                repo_link = links_by_repo_id.get(UUID(repo_err.repository_id))
                if repo_link is None:
                    continue
                if repo_link.status in (
                    CircularRepositoryStatus.PENDING,
                    CircularRepositoryStatus.IN_PROGRESS,
                ):
                    repo_link.status = CircularRepositoryStatus.FAILED
                repo_link.error_code = repo_err.error_code[:64]
                repo_link.error_message = repo_err.error_message[:500]
                repo_link.updated_at = now
                session.add(repo_link)

        raw_detail = payload.raw_error or payload.error_message
        if raw_detail:
            sandbox = await _find_target_sandbox(session, payload.circular_id)
            if sandbox is not None:
                sandbox.last_error = raw_detail[:2000]
                sandbox.updated_at = now
                if payload.status == CircularStatus.FAILED.value:
                    sandbox.status = SandboxStatus.FAILED
                    await usage_service.close_open_compute_intervals(
                        session, sandbox=sandbox, ended_at=now
                    )
                session.add(sandbox)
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
                    error_code=None,
                    error_message=None,
                    updated_at=now,
                )
            )
        await session.commit()
