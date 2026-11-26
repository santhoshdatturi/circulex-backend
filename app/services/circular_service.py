from datetime import UTC, datetime
from typing import Any, cast
from uuid import UUID

from sqlalchemy import update as sa_update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload
from sqlmodel import col, select

from app.core.errors import (
    CircularNotFound,
    ConflictError,
    ErrorCode,
    RepositoryNotFound,
    ValidationFailed,
)
from app.models.circular import (
    CircularCreate,
    CircularRepository,
    CircularUpdate,
    RegulatoryCircular,
)
from app.models.file import StoredFile
from app.models.github import ConnectedRepository
from app.services import storage_service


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


async def create_circular(
    db: AsyncSession,
    *,
    team_id: str,
    user_id: str,
    payload: CircularCreate,
) -> RegulatoryCircular:
    """Confirms an uploaded circular file in S3 and creates a RegulatoryCircular."""
    activate_stmt = (
        sa_update(StoredFile)
        .where(
            col(StoredFile.id) == payload.file_id,
            col(StoredFile.team_id) == team_id,
            col(StoredFile.is_active).is_(False),
        )
        .values(is_active=True)
        .returning(col(StoredFile.id))
    )
    activated = (await db.execute(activate_stmt)).scalar_one_or_none()
    if activated is None:
        raise ValidationFailed(
            "Uploaded file not found for this team or already linked.",
            code=ErrorCode.INVALID_FILE_STATE,
            context={"file_id": str(payload.file_id)},
        )

    target_repo_ids = await _validate_team_repositories(
        db, payload.repository_ids, team_id
    )

    circular = RegulatoryCircular(
        **payload.model_dump(exclude={"repository_ids"}),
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

    for repo_id in target_repo_ids:
        db.add(
            CircularRepository(
                team_id=team_id,
                circular_id=circular.id,
                repository_id=repo_id,
            )
        )
    if target_repo_ids:
        await db.flush()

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

    file_id = circular.file_id
    await db.delete(circular)
    await db.flush()

    await storage_service.delete_file(db, file_id=file_id, team_id=team_id)
