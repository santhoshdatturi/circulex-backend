import asyncio
import logging
from datetime import UTC, datetime
from typing import Any, cast
from uuid import UUID

from sqlalchemy import update as sa_update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload
from sqlmodel import col, select
from temporalio.service import RPCError, RPCStatusCode

from app.core.errors import (
    CircularNotFound,
    CircularTargetsRequired,
    ConflictError,
    DependencyUnavailable,
    ErrorCode,
    FileNotFound,
    RepositoryNotFound,
    ValidationFailed,
)
from app.infrastructure.providers import temporal as temporal_provider
from app.infrastructure.storage.enums import StorageScope
from app.models.circular import (
    CircularCreate,
    CircularRead,
    CircularRepository,
    CircularRepositoryStatus,
    CircularStatus,
    CircularUpdate,
    RegulatoryCircular,
)
from app.models.file import StoredFile
from app.models.github import ConnectedRepository
from app.models.mcp import McpServer
from app.services import (
    auth_service,
    compliance_report_service,
    sandbox_service,
    storage_service,
    url_ingestion_service,
    usage_service,
)
from app.workflows.contracts import UrlIngestionWorkflowInput

logger = logging.getLogger(__name__)

_ACTIVE_CIRCULAR_STATUSES = (
    CircularStatus.INGESTING,
    CircularStatus.QUEUED,
    CircularStatus.PROCESSING,
    CircularStatus.PR_OPEN,
    CircularStatus.PARTIALLY_MERGED,
)


async def _validate_team_repositories(
    db: AsyncSession, repository_ids: list[UUID], team_id: str
) -> list[UUID]:
    deduped = list(dict.fromkeys(repository_ids))
    if not deduped:
        return []

    found_ids = set(
        (
            await db.execute(
                select(col(ConnectedRepository.id)).where(
                    col(ConnectedRepository.team_id) == team_id,
                    col(ConnectedRepository.id).in_(deduped),
                )
            )
        )
        .scalars()
        .all()
    )
    missing = [repo_id for repo_id in deduped if repo_id not in found_ids]
    if missing:
        raise RepositoryNotFound(str(missing[0]))
    return deduped


async def _load_circular_with_repositories(
    db: AsyncSession, circular_id: UUID, team_id: str
) -> RegulatoryCircular | None:
    stmt = (
        select(RegulatoryCircular)
        .where(
            col(RegulatoryCircular.id) == circular_id,
            col(RegulatoryCircular.team_id) == team_id,
        )
        .options(
            selectinload(cast(Any, RegulatoryCircular.file)),
            selectinload(cast(Any, RegulatoryCircular.repositories)),
        )
    )
    return (await db.execute(stmt)).scalar_one_or_none()


async def list_circulars(
    db: AsyncSession,
    *,
    team_id: str,
    status: CircularStatus | None = None,
    limit: int = 50,
    offset: int = 0,
) -> list[RegulatoryCircular]:
    """Lists regulatory circulars belonging to a team with eager-loaded file and repositories."""
    stmt = (
        select(RegulatoryCircular)
        .where(col(RegulatoryCircular.team_id) == team_id)
        .options(
            selectinload(cast(Any, RegulatoryCircular.file)),
            selectinload(cast(Any, RegulatoryCircular.repositories)),
        )
    )
    if status is not None:
        stmt = stmt.where(col(RegulatoryCircular.status) == status)
    stmt = (
        stmt.order_by(col(RegulatoryCircular.created_at).desc())
        .offset(offset)
        .limit(limit)
    )
    return list((await db.execute(stmt)).scalars().all())


async def get_circular(
    db: AsyncSession,
    *,
    circular_id: UUID,
    team_id: str,
) -> RegulatoryCircular:
    """Loads a single team-scoped circular or raises CircularNotFound."""
    circular = await _load_circular_with_repositories(db, circular_id, team_id)
    if circular is None:
        raise CircularNotFound(str(circular_id))
    return circular


async def get_circular_read(
    db: AsyncSession,
    *,
    circular_id: UUID,
    team_id: str,
) -> CircularRead:
    """Loads a team-scoped circular and enriches it with live stage and artifact readiness."""
    circular = await get_circular(db, circular_id=circular_id, team_id=team_id)
    result = CircularRead.model_validate(circular)
    report_available, implementation_spec_available = (
        await compliance_report_service.get_artifact_availability(
            team_id=team_id,
            circular_id=circular.id,
        )
    )
    result.report_available = report_available
    result.implementation_spec_available = implementation_spec_available
    if (
        circular.temporal_workflow_id
        and circular.status in _ACTIVE_CIRCULAR_STATUSES
    ):
        stage, detail = await temporal_provider.describe_circular_live_stage(
            circular.temporal_workflow_id
        )
        result.live_stage = stage
        result.live_stage_detail = detail
    return result


async def _activate_uploaded_file(
    db: AsyncSession,
    *,
    file_id: UUID,
    team_id: str,
) -> str:
    activate_stmt = (
        sa_update(StoredFile)
        .where(
            col(StoredFile.id) == file_id,
            col(StoredFile.team_id) == team_id,
            col(StoredFile.is_active).is_(False),
        )
        .values(is_active=True)
        .returning(col(StoredFile.object_key))
    )
    object_key = (await db.execute(activate_stmt)).scalar_one_or_none()
    if object_key is None:
        raise ValidationFailed(
            "Uploaded file not found for this team or already linked.",
            code=ErrorCode.INVALID_FILE_STATE,
            context={"file_id": str(file_id)},
        )
    return f"{StorageScope.CIRCULAR.value}/{object_key}"


async def _start_url_ingestion_workflow(
    db: AsyncSession,
    *,
    circular: RegulatoryCircular,
    user_id: str,
    source_url: str,
    preserve_title: bool,
    repository_ids: list[UUID],
) -> None:
    payload = UrlIngestionWorkflowInput(
        circular_id=str(circular.id),
        team_id=circular.team_id,
        user_id=user_id,
        source_url=source_url,
        preserve_title=preserve_title,
        repository_ids=[str(repo_id) for repo_id in repository_ids],
    )
    try:
        workflow_id = await temporal_provider.start_url_ingestion_workflow(payload)
    except Exception as exc:
        logger.exception(
            "Failed to start URL ingestion workflow for circular_id=%s", circular.id
        )
        raise DependencyUnavailable(
            "Workflow orchestration service is temporarily unavailable.",
            code=ErrorCode.WORKFLOW_UNAVAILABLE,
        ) from exc

    circular.status = CircularStatus.INGESTING
    circular.temporal_workflow_id = workflow_id
    circular.updated_at = datetime.now(UTC)
    db.add(circular)
    await db.flush()


async def create_circular(
    db: AsyncSession,
    *,
    team_id: str,
    user_id: str,
    payload: CircularCreate,
) -> RegulatoryCircular:
    """Confirms an uploaded S3 file or queues async URL ingestion for a RegulatoryCircular."""
    deduped_repo_ids = list(dict.fromkeys(payload.repository_ids))
    target_repos = await sandbox_service.load_target_repositories(
        db, team_id=team_id, repository_ids=deduped_repo_ids
    )
    found_repo_ids = {UUID(spec.repository_id) for spec in target_repos}
    missing = [repo_id for repo_id in deduped_repo_ids if repo_id not in found_repo_ids]
    if missing:
        raise RepositoryNotFound(str(missing[0]))

    user_title = (payload.title or "").strip()
    base_fields = payload.model_dump(
        exclude={"repository_ids", "file_id", "source_url", "title"}
    )
    s3_object_key: str | None = None
    normalized_url: str | None = None

    if payload.source_url is not None:
        normalized_url = await asyncio.to_thread(
            url_ingestion_service.validate_public_circular_url,
            payload.source_url,
        )

    if not deduped_repo_ids:
        has_active_mcp = (
            await db.execute(
                select(McpServer.id)
                .where(
                    col(McpServer.team_id) == team_id,
                    col(McpServer.is_active).is_(True),
                )
                .limit(1)
            )
        ).scalar_one_or_none() is not None
        if not has_active_mcp:
            raise CircularTargetsRequired()

    if normalized_url is not None:
        await auth_service.ensure_user_and_team_exist(
            db, user_id=user_id, team_id=team_id
        )
        circular = RegulatoryCircular(
            **base_fields,
            title=user_title
            or url_ingestion_service.infer_fallback_title_from_url(normalized_url),
            file_id=None,
            source_url=normalized_url,
            status=CircularStatus.INGESTING,
            team_id=team_id,
            uploaded_by_id=user_id,
        )
        db.add(circular)
        await db.flush()
    else:
        assert payload.file_id is not None
        s3_object_key = await _activate_uploaded_file(
            db, file_id=payload.file_id, team_id=team_id
        )
        circular = RegulatoryCircular(
            **base_fields,
            title=user_title,
            file_id=payload.file_id,
            team_id=team_id,
            uploaded_by_id=user_id,
        )
        db.add(circular)
        try:
            await db.flush()
        except IntegrityError as exc:
            raise ConflictError(
                "Could not create regulatory circular with the provided references.",
                context={"file_id": str(payload.file_id)},
            ) from exc

    for repo_id in deduped_repo_ids:
        db.add(
            CircularRepository(
                team_id=team_id,
                circular_id=circular.id,
                repository_id=repo_id,
            )
        )
    if deduped_repo_ids:
        await db.flush()

    if payload.source_url is not None:
        assert circular.source_url is not None
        await _start_url_ingestion_workflow(
            db,
            circular=circular,
            user_id=user_id,
            source_url=circular.source_url,
            preserve_title=bool(user_title),
            repository_ids=deduped_repo_ids,
        )
    else:
        assert s3_object_key is not None
        await sandbox_service.start_circular_sandbox(
            db,
            circular=circular,
            s3_object_key=s3_object_key,
            target_repositories=target_repos,
        )

    loaded = await _load_circular_with_repositories(db, circular.id, team_id)
    assert loaded is not None
    return loaded


async def update_circular(
    db: AsyncSession,
    *,
    circular_id: UUID,
    team_id: str,
    payload: CircularUpdate,
) -> RegulatoryCircular:
    circular = await _load_circular_with_repositories(db, circular_id, team_id)
    if circular is None:
        raise CircularNotFound(str(circular_id))

    updates = payload.model_dump(exclude_unset=True)
    repository_ids = updates.pop("repository_ids", None)

    if repository_ids is not None:
        target_repo_ids = await _validate_team_repositories(db, repository_ids, team_id)
        existing_by_repo = {link.repository_id: link for link in circular.repositories}
        target_set = set(target_repo_ids)
        for repo_id, link in existing_by_repo.items():
            if repo_id not in target_set:
                await db.delete(link)
        for repo_id in target_repo_ids:
            if repo_id not in existing_by_repo:
                db.add(
                    CircularRepository(
                        team_id=team_id,
                        circular_id=circular.id,
                        repository_id=repo_id,
                    )
                )

    for field, value in updates.items():
        setattr(circular, field, value)

    if updates or repository_ids is not None:
        circular.updated_at = datetime.now(UTC)
        db.add(circular)
        await db.flush()
        db.expire(circular, ["repositories"])

    loaded = await _load_circular_with_repositories(db, circular.id, team_id)
    assert loaded is not None
    return loaded


async def retry_circular(
    db: AsyncSession,
    *,
    circular_id: UUID,
    team_id: str,
) -> RegulatoryCircular:
    """Restarts Temporal URL ingestion or sandbox processing for a failed regulatory circular."""
    circular = await _load_circular_with_repositories(db, circular_id, team_id)
    if circular is None:
        raise CircularNotFound(str(circular_id))

    if circular.status != CircularStatus.FAILED:
        raise ConflictError(
            "Only failed circulars can be retried.",
            context={"circular_id": str(circular_id), "status": str(circular.status)},
        )

    target_repo_ids = [link.repository_id for link in circular.repositories]
    now = datetime.now(UTC)
    circular.error_code = None
    circular.error_message = None
    circular.failed_at = None
    circular.updated_at = now
    db.add(circular)

    for link in circular.repositories:
        if link.status in (
            CircularRepositoryStatus.FAILED,
            CircularRepositoryStatus.IN_PROGRESS,
        ):
            link.status = CircularRepositoryStatus.PENDING
        link.error_code = None
        link.error_message = None
        link.updated_at = now
        db.add(link)

    if circular.file is not None:
        s3_object_key = f"{StorageScope.CIRCULAR.value}/{circular.file.object_key}"
        await sandbox_service.start_circular_sandbox(
            db,
            circular=circular,
            s3_object_key=s3_object_key,
            repository_ids=target_repo_ids,
        )
    elif circular.source_url is not None:
        fallback_title = url_ingestion_service.infer_fallback_title_from_url(
            circular.source_url
        )
        await _start_url_ingestion_workflow(
            db,
            circular=circular,
            user_id=circular.uploaded_by_id,
            source_url=circular.source_url,
            preserve_title=circular.title != fallback_title,
            repository_ids=target_repo_ids,
        )
    else:
        raise FileNotFound(str(circular.file_id))

    db.expire(circular, ["repositories"])
    loaded = await _load_circular_with_repositories(db, circular.id, team_id)
    assert loaded is not None
    return loaded


async def delete_circular(
    db: AsyncSession,
    *,
    circular_id: UUID,
    team_id: str,
) -> None:
    circular = (
        await db.execute(
            select(RegulatoryCircular).where(
                col(RegulatoryCircular.id) == circular_id,
                col(RegulatoryCircular.team_id) == team_id,
            )
        )
    ).scalar_one_or_none()
    if circular is None:
        raise CircularNotFound(str(circular_id))

    if circular.temporal_workflow_id and circular.status in _ACTIVE_CIRCULAR_STATUSES:
        try:
            if circular.status == CircularStatus.INGESTING:
                await temporal_provider.cancel_workflow(circular.temporal_workflow_id)
            else:
                await temporal_provider.signal_terminate_sandbox(
                    circular.temporal_workflow_id
                )
        except Exception as exc:
            if isinstance(exc, RPCError) and exc.status == RPCStatusCode.NOT_FOUND:
                logger.info(
                    "Temporal workflow %s already completed before circular deletion",
                    circular.temporal_workflow_id,
                )
            else:
                logger.exception(
                    "Failed to signal termination for workflow %s",
                    circular.temporal_workflow_id,
                )
                raise DependencyUnavailable(
                    "Workflow orchestration service is temporarily unavailable.",
                    code=ErrorCode.WORKFLOW_UNAVAILABLE,
                ) from exc

    await usage_service.detach_circular_billing_records(
        db,
        circular_id=circular_id,
        team_id=team_id,
        circular_title=circular.title,
    )

    file_id = circular.file_id
    await db.delete(circular)
    await db.flush()

    if file_id is not None:
        await storage_service.delete_file(db, file_id=file_id, team_id=team_id)
