from datetime import UTC, datetime
from typing import TYPE_CHECKING, Optional
from uuid import UUID, uuid4

from pydantic import BaseModel
from pydantic import Field as PydanticField
from sqlmodel import Field, Relationship, SQLModel

from app.infrastructure.storage.enums import StorageScope

if TYPE_CHECKING:
    from app.models.team import Team


class StoredFile(SQLModel, table=True):
    __tablename__ = "stored_files"

    id: UUID = Field(default_factory=uuid4, primary_key=True, index=True)
    team_id: str = Field(foreign_key="teams.id", index=True, nullable=False)
    uploaded_by_id: str = Field(foreign_key="users.id", index=True, nullable=False)
    filename: str = Field(min_length=1, max_length=255)
    content_type: str = Field(default="application/octet-stream", max_length=128)
    storage_scope: StorageScope = Field(default=StorageScope.CIRCULAR, nullable=False)
    object_key: str = Field(unique=True, index=True, nullable=False)
    is_active: bool = Field(default=False, index=True, nullable=False)
    size_bytes: Optional[int] = Field(default=None, nullable=True)
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )

    team: Optional["Team"] = Relationship(back_populates="files")


class FileUploadRequest(BaseModel):
    filename: str = PydanticField(min_length=1, max_length=255)
    mime_type: str = PydanticField(default="application/pdf", max_length=128)
    scope: StorageScope = StorageScope.CIRCULAR


class FileUploadResponse(BaseModel):
    file_id: UUID
    object_key: str
    upload_url: str


class FileDownloadResponse(BaseModel):
    file_id: UUID
    download_url: str
