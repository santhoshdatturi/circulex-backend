from typing import Annotated, Optional
from uuid import UUID

from fastapi import APIRouter, Depends, Query, status
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from app.api.dependencies import (
    get_current_team_id,
    get_current_user_id,
    require_team_analyst,
)
from app.core.errors import ErrorCode, ValidationFailed
from app.infrastructure.database import get_db_session
from app.models.file import (
    FileDownloadResponse,
    FileUploadRequest,
    FileUploadResponse,
    StoredFile,
    StoredFileRead,
)
from app.services import storage_service

router = APIRouter(prefix="/files", tags=["Files"])


@router.get("", response_model=list[StoredFileRead])
async def list_files(
    team_id: Annotated[str, Depends(get_current_team_id)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    is_active: Annotated[Optional[bool], Query()] = True,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> list[StoredFileRead]:
    """Lists uploaded files belonging to the active team with their original filenames."""
    stmt = select(StoredFile).where(col(StoredFile.team_id) == team_id)
    if is_active is not None:
        stmt = stmt.where(col(StoredFile.is_active) == is_active)
    stmt = stmt.order_by(col(StoredFile.created_at).desc()).offset(offset).limit(limit)
    files = list((await db.execute(stmt)).scalars().all())
    return [StoredFileRead.model_validate(f) for f in files]


@router.post(
    "/upload-url",
    response_model=FileUploadResponse,
    status_code=status.HTTP_201_CREATED,
)
async def create_upload_url(
    payload: FileUploadRequest,
    user_id: Annotated[str, Depends(get_current_user_id)],
    team_id: Annotated[str, Depends(require_team_analyst)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> FileUploadResponse:
    """Generates a pre-signed S3 PUT URL for direct client upload."""
    if not payload.filename.strip():
        raise ValidationFailed(
            "Filename is required.",
            code=ErrorCode.FILENAME_REQUIRED,
        )

    stored_file, upload_url = await storage_service.create_upload_url(
        db,
        team_id=team_id,
        user_id=user_id,
        filename=payload.filename,
        mime_type=payload.mime_type,
        scope=payload.scope,
    )
    return FileUploadResponse(
        file_id=stored_file.id,
        object_key=stored_file.object_key,
        upload_url=upload_url,
    )


@router.get("/{file_id}/download-url", response_model=FileDownloadResponse)
async def get_download_url(
    file_id: UUID,
    team_id: Annotated[str, Depends(get_current_team_id)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> FileDownloadResponse:
    """Generates a pre-signed S3 GET URL for downloading a stored file."""
    download_url = await storage_service.generate_download_url(
        db,
        file_id=file_id,
        team_id=team_id,
    )
    return FileDownloadResponse(file_id=file_id, download_url=download_url)


@router.delete("/{file_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_file(
    file_id: UUID,
    team_id: Annotated[str, Depends(require_team_analyst)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> None:
    """Deletes a stored file record and its object in S3."""
    await storage_service.delete_file(
        db,
        file_id=file_id,
        team_id=team_id,
    )
