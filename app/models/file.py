from datetime import UTC, datetime
from typing import TYPE_CHECKING, Optional
from uuid import UUID, uuid4

from sqlmodel import Field, Relationship, SQLModel

from app.infrastructure.storage.enums import StorageScope

if TYPE_CHECKING:
    from app.models.team import Team


class StoredFileBase(SQLModel):
    filename: str = Field(min_length=1, max_length=255)
    content_type: str = Field(default="application/octet-stream", max_length=128)
    storage_scope: StorageScope = Field(default=StorageScope.CIRCULAR, nullable=False)
    object_key: str = Field(unique=True, index=True, nullable=False)


class StoredFile(StoredFileBase, table=True):
    __tablename__ = "stored_files"

    id: UUID = Field(default_factory=uuid4, primary_key=True, index=True)
    team_id: str = Field(foreign_key="teams.id", index=True, nullable=False)
    uploaded_by_id: str = Field(foreign_key="users.id", index=True, nullable=False)
    is_active: bool = Field(default=False, index=True, nullable=False)
    size_bytes: Optional[int] = Field(default=None, nullable=True)
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )

    team: Optional["Team"] = Relationship(back_populates="files")


class StoredFileRead(StoredFileBase):
    id: UUID
    team_id: str
    uploaded_by_id: str
    is_active: bool
    size_bytes: Optional[int] = None
    created_at: datetime


class FileUploadRequest(SQLModel):
    filename: str = Field(min_length=1, max_length=255)
    mime_type: str = Field(default="application/pdf", max_length=128)
    scope: StorageScope = StorageScope.CIRCULAR


class FileUploadResponse(SQLModel):
    file_id: UUID
    object_key: str
    upload_url: str


class FileDownloadResponse(SQLModel):
    file_id: UUID
    download_url: str
