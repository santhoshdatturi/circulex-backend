import re
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

from sqlalchemy import delete as sa_delete
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from app.core.config import settings
from app.core.errors import DependencyUnavailable, ErrorCode, ValidationFailed
from app.core.errors import FileNotFound as FileNotFoundAppError
from app.infrastructure.storage import operations as storage_ops
from app.infrastructure.storage.enums import StorageScope
from app.models.file import StoredFile
from app.services import auth_service

_SAFE_FILENAME_RE = re.compile(r"[^A-Za-z0-9._-]+")


def _storage_unavailable() -> DependencyUnavailable:
    return DependencyUnavailable(
        "File storage is temporarily unavailable.",
        code=ErrorCode.STORAGE_UNAVAILABLE,
    )


def _sanitize_filename(filename: str) -> str:
    base = Path(filename).name.strip()
    sanitized = _SAFE_FILENAME_RE.sub("_", base).strip("._")
    return sanitized or "document"


async def create_upload_url(
    db: AsyncSession,
    *,
    team_id: str,
    user_id: str,
    filename: str,
    mime_type: str,
    scope: StorageScope = StorageScope.CIRCULAR,
) -> tuple[StoredFile, str]:
    """Generates a signed S3 PUT URL and creates an inactive StoredFile record."""
    if not filename.strip():
        raise ValidationFailed(
            "Filename is required.",
            code=ErrorCode.FILENAME_REQUIRED,
        )
    file_id = uuid4()
    safe_name = _sanitize_filename(filename)
    object_key = f"{team_id}/{file_id.hex}_{safe_name}"

    def _build_file() -> StoredFile:
        return StoredFile(
            id=file_id,
            team_id=team_id,
            uploaded_by_id=user_id,
            filename=filename,
            content_type=mime_type or "application/octet-stream",
            storage_scope=scope,
            object_key=object_key,
            is_active=False,
        )

    try:
        upload_url = await storage_ops.generate_upload_url(
            object_key=object_key,
            scope=scope,
            mime_type=mime_type or "application/octet-stream",
        )
    except Exception as exc:
        raise _storage_unavailable() from exc

    stored_file = _build_file()
    try:
        async with db.begin_nested():
            db.add(stored_file)
            await db.flush()
    except IntegrityError:
        await auth_service.ensure_user_and_team_exist(
            db, user_id=user_id, team_id=team_id
        )
        stored_file = _build_file()
        db.add(stored_file)
        await db.flush()

    await db.refresh(stored_file)
    return stored_file, upload_url


async def generate_download_url(
    db: AsyncSession,
    *,
    file_id: UUID,
    team_id: str,
) -> str:
    """Validates team ownership and generates a signed S3 GET URL."""
    result = await db.execute(
        select(StoredFile).where(
            col(StoredFile.id) == file_id,
            col(StoredFile.team_id) == team_id,
        )
    )
    stored_file = result.scalar_one_or_none()
    if stored_file is None or not stored_file.is_active:
        raise FileNotFoundAppError(str(file_id))

    try:
        return await storage_ops.generate_download_url(
            object_key=stored_file.object_key,
            scope=stored_file.storage_scope,
            filename=stored_file.filename,
        )
    except Exception as exc:
        raise _storage_unavailable() from exc


async def delete_file(
    db: AsyncSession,
    *,
    file_id: UUID,
    team_id: str,
) -> None:
    """Deletes a StoredFile record and its object in S3."""
    stmt = (
        sa_delete(StoredFile)
        .where(
            col(StoredFile.id) == file_id,
            col(StoredFile.team_id) == team_id,
        )
        .returning(StoredFile)
    )
    result = await db.execute(stmt)
    deleted = result.scalar_one_or_none()
    if deleted is None:
        raise FileNotFoundAppError(str(file_id))

    try:
        await storage_ops.delete(
            scope=deleted.storage_scope,
            object_key=deleted.object_key,
        )
    except Exception as exc:
        raise _storage_unavailable() from exc


async def cleanup_stale_inactive_files(
    db: AsyncSession,
    *,
    max_age_minutes: int | None = None,
) -> dict[str, int]:
    """Deletes inactive upload drafts older than max_age_minutes from S3 and DB."""
    age_minutes = (
        max_age_minutes
        if max_age_minutes is not None
        else settings.STALE_FILE_MAX_AGE_MINUTES
    )
    cutoff = datetime.now(UTC) - timedelta(minutes=age_minutes)

    stmt = select(StoredFile).where(
        col(StoredFile.is_active).is_(False),
        col(StoredFile.created_at) <= cutoff,
    )
    stale_files = list((await db.execute(stmt)).scalars().all())
    if not stale_files:
        return {"deleted_files": 0, "deleted_storage_objects": 0}

    grouped: dict[StorageScope, list[str]] = defaultdict(list)
    stale_ids: list[UUID] = []
    for item in stale_files:
        stale_ids.append(item.id)
        grouped[item.storage_scope].append(item.object_key)

    s3_deleted_count = 0
    try:
        for scope, object_keys in grouped.items():
            deleted_keys = await storage_ops.delete_many(object_keys, scope=scope)
            s3_deleted_count += len(deleted_keys)
    except Exception as exc:
        raise _storage_unavailable() from exc

    await db.execute(sa_delete(StoredFile).where(col(StoredFile.id).in_(stale_ids)))
    await db.flush()
    return {
        "deleted_files": len(stale_ids),
        "deleted_storage_objects": s3_deleted_count,
    }
