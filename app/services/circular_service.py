import logging
from dataclasses import dataclass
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
    ConflictError,
    DependencyUnavailable,
    ErrorCode,
    FileNotFound,
    RepositoryNotFound,
    ValidationFailed,
)
from app.infrastructure.providers import temporal as temporal_provider
from app.infrastructure.storage import operations as storage_ops
from app.infrastructure.storage.enums import StorageScope
from app.models.circular import (
    CircularCreate,
    CircularRepository,
    CircularRepositoryStatus,
    CircularStatus,
    CircularUpdate,
    RegulatoryCircular,
)
from app.models.file import StoredFile
from app.models.github import ConnectedRepository
from app.services import (
    sandbox_service,
    storage_service,
    url_ingestion_service,
    usage_service,
)

logger = logging.getLogger(__name__)

_ACTIVE_CIRCULAR_STATUSES = (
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


@dataclass(frozen=True, slots=True)
class _ResolvedCircularSource:
    file_id: UUID
    title: str
    s3_object_key: str
    uploaded_object_key: str | None = None


async def _cleanup_orphaned_circular_upload(object_key: str | None) -> None:
    if object_key is None:
        return
    try:
        await storage_ops.delete(scope=StorageScope.CIRCULAR, object_key=object_key)
    except Exception:
        logger.warning(
            "Failed to clean up uploaded circular object_key=%s after create failure",
            object_key,
        )


async def _resolve_circular_source(
    db: AsyncSession,
    *,
    team_id: str,
    user_id: str,
    payload: CircularCreate,
) -> _ResolvedCircularSource:
    resolved_title = (payload.title or "").strip()
    if payload.source_url is not None:
        fetched = await url_ingestion_service.fetch_circular_from_url(
            payload.source_url
        )
        stored_file = await storage_service.create_uploaded_file_from_bytes(
            db,
            team_id=team_id,
            user_id=user_id,
            filename=fetched.filename,
            mime_type=fetched.mime_type,
            data=fetched.data,
            scope=StorageScope.CIRCULAR,
            is_active=True,
        )
        return _ResolvedCircularSource(
            file_id=stored_file.id,
            title=resolved_title or fetched.inferred_title,
            s3_object_key=f"{StorageScope.CIRCULAR.value}/{stored_file.object_key}",
            uploaded_object_key=stored_file.object_key,
        )

    assert payload.file_id is not None
    activate_stmt = (
        sa_update(StoredFile)
        .where(
            col(StoredFile.id) == payload.file_id,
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
            context={"file_id": str(payload.file_id)},
        )
    return _ResolvedCircularSource(
        file_id=payload.file_id,
        title=resolved_title,
        s3_object_key=f"{StorageScope.CIRCULAR.value}/{object_key}",
    )


async def create_circular(
    db: AsyncSession,
    *,
    team_id: str,
    user_id: str,
    payload: CircularCreate,
) -> RegulatoryCircular:
    """Confirms an uploaded S3 file (or ingests a public URL) and creates a RegulatoryCircular."""
    deduped_repo_ids = list(dict.fromkeys(payload.repository_ids))
    target_repos = await sandbox_service.load_target_repositories(
        db, team_id=team_id, repository_ids=deduped_repo_ids
    )
    found_repo_ids = {UUID(spec.repository_id) for spec in target_repos}
    missing = [repo_id for repo_id in deduped_repo_ids if repo_id not in found_repo_ids]
    if missing:
        raise RepositoryNotFound(str(missing[0]))

    source = await _resolve_circular_source(
        db, team_id=team_id, user_id=user_id, payload=payload
    )

    try:
        circular = RegulatoryCircular(
            **payload.model_dump(
                exclude={"repository_ids", "file_id", "source_url", "title"}
            ),
            title=source.title,
            file_id=source.file_id,
            team_id=team_id,
            uploaded_by_id=user_id,
        )
        db.add(circular)
        try:
            await db.flush()
        except IntegrityError as exc:
            raise ConflictError(
                "Could not create regulatory circular with the provided references.",
                context={"file_id": str(source.file_id)},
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

        await sandbox_service.start_circular_sandbox(
            db,
            circular=circular,
            s3_object_key=source.s3_object_key,
            target_repositories=target_repos,
        )
    except Exception:
        await _cleanup_orphaned_circular_upload(source.uploaded_object_key)
        raise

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
    """Restarts Temporal sandbox processing for a failed regulatory circular."""
    circular = await _load_circular_with_repositories(db, circular_id, team_id)
    if circular is None:
        raise CircularNotFound(str(circular_id))

    if circular.status != CircularStatus.FAILED:
        raise ConflictError(
            "Only failed circulars can be retried.",
            context={"circular_id": str(circular_id), "status": str(circular.status)},
        )

    if circular.file is None:
        raise FileNotFound(str(circular.file_id))

    s3_object_key = f"{StorageScope.CIRCULAR.value}/{circular.file.object_key}"
    target_repo_ids = [link.repository_id for link in circular.repositories]
    now = datetime.now(UTC)
    for link in circular.repositories:
        if link.status in (
            CircularRepositoryStatus.FAILED,
            CircularRepositoryStatus.IN_PROGRESS,
        ):
            link.status = CircularRepositoryStatus.PENDING
            link.updated_at = now
            db.add(link)

    await sandbox_service.start_circular_sandbox(
        db,
        circular=circular,
        s3_object_key=s3_object_key,
        repository_ids=target_repo_ids,
    )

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

    await storage_service.delete_file(db, file_id=file_id, team_id=team_id)
