from datetime import UTC, datetime
from enum import StrEnum
from typing import TYPE_CHECKING, List, Optional
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, model_validator
from pydantic import Field as PydanticField
from sqlalchemy import UniqueConstraint
from sqlmodel import Field, Relationship, SQLModel

from app.models.file import StoredFile

if TYPE_CHECKING:
    from app.models.github import ConnectedRepository
    from app.models.sandbox import SandboxInstance
    from app.models.team import Team


class CircularStatus(StrEnum):
    UPLOADED = "uploaded"
    INGESTING = "ingesting"
    QUEUED = "queued"
    PROCESSING = "processing"
    AWAITING_REVIEW = "awaiting_review"
    PR_OPEN = "pr_open"
    PARTIALLY_MERGED = "partially_merged"
    MERGED = "merged"
    CLOSED = "closed"
    TIMED_OUT = "timed_out"
    FAILED = "failed"


class CircularRepositoryStatus(StrEnum):
    PENDING = "pending"
    IN_PROGRESS = "in_progress"
    PR_OPEN = "pr_open"
    MERGED = "merged"
    CLOSED = "closed"
    FAILED = "failed"


class RegulatoryCircular(SQLModel, table=True):
    __tablename__ = "regulatory_circulars"

    id: UUID = Field(default_factory=uuid4, primary_key=True, index=True)
    team_id: str = Field(foreign_key="teams.id", index=True, nullable=False)
    uploaded_by_id: str = Field(foreign_key="users.id", index=True, nullable=False)
    file_id: Optional[UUID] = Field(
        default=None,
        foreign_key="stored_files.id",
        unique=True,
        index=True,
        nullable=True,
    )
    source_url: Optional[str] = Field(default=None, max_length=2048)
    title: str = Field(min_length=1, max_length=255)
    regulator: Optional[str] = Field(default=None, max_length=120)
    reference_number: Optional[str] = Field(default=None, max_length=120)
    notes: Optional[str] = Field(default=None, max_length=2000)
    status: CircularStatus = Field(
        default=CircularStatus.UPLOADED, index=True, nullable=False
    )
    error_code: Optional[str] = Field(default=None, max_length=64)
    error_message: Optional[str] = Field(default=None, max_length=500)
    failed_at: Optional[datetime] = Field(default=None, nullable=True)
    temporal_workflow_id: Optional[str] = Field(default=None, index=True, nullable=True)
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )

    team: Optional["Team"] = Relationship(back_populates="circulars")
    file: Optional["StoredFile"] = Relationship()
    repositories: List["CircularRepository"] = Relationship(
        back_populates="circular",
        sa_relationship_kwargs={"cascade": "all, delete-orphan"},
    )
    sandboxes: List["SandboxInstance"] = Relationship(
        back_populates="circular",
        sa_relationship_kwargs={"passive_deletes": True},
    )


class CircularRepository(SQLModel, table=True):
    """Tracks each target repository and its branch/PR for a regulatory circular."""

    __tablename__ = "circular_repositories"
    __table_args__ = (
        UniqueConstraint(
            "circular_id",
            "repository_id",
            name="uq_circular_repo_circular_repository",
        ),
    )

    id: UUID = Field(default_factory=uuid4, primary_key=True, index=True)
    team_id: str = Field(foreign_key="teams.id", index=True, nullable=False)
    circular_id: UUID = Field(
        foreign_key="regulatory_circulars.id", index=True, nullable=False
    )
    repository_id: UUID = Field(
        foreign_key="connected_repositories.id", index=True, nullable=False
    )
    branch_name: Optional[str] = Field(default=None, max_length=255)
    pr_number: Optional[int] = Field(default=None, nullable=True)
    pr_url: Optional[str] = Field(default=None, nullable=True)
    status: CircularRepositoryStatus = Field(
        default=CircularRepositoryStatus.PENDING, index=True, nullable=False
    )
    error_code: Optional[str] = Field(default=None, max_length=64)
    error_message: Optional[str] = Field(default=None, max_length=500)
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )

    circular: Optional["RegulatoryCircular"] = Relationship(
        back_populates="repositories"
    )
    repository: Optional["ConnectedRepository"] = Relationship(
        back_populates="circular_links"
    )


class CircularRepositoryRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    circular_id: UUID
    repository_id: UUID
    branch_name: Optional[str] = None
    pr_number: Optional[int] = None
    pr_url: Optional[str] = None
    status: CircularRepositoryStatus
    error_code: Optional[str] = None
    error_message: Optional[str] = None
    created_at: datetime
    updated_at: datetime


class CircularCreate(BaseModel):
    title: Optional[str] = PydanticField(default=None, max_length=255)
    regulator: Optional[str] = PydanticField(default=None, max_length=120)
    reference_number: Optional[str] = PydanticField(default=None, max_length=120)
    notes: Optional[str] = PydanticField(default=None, max_length=2000)
    file_id: Optional[UUID] = None
    source_url: Optional[str] = PydanticField(default=None, max_length=2048)
    repository_ids: List[UUID] = PydanticField(default_factory=list)

    @model_validator(mode="after")
    def validate_source(self) -> "CircularCreate":
        has_file = self.file_id is not None
        cleaned_url = (self.source_url or "").strip()
        has_url = bool(cleaned_url)
        if has_file == has_url:
            raise ValueError("Provide exactly one of 'file_id' or 'source_url'.")

        cleaned_title = self.title.strip() if self.title is not None else None
        self.title = cleaned_title or None
        if has_file and self.title is None:
            raise ValueError("'title' is required when creating from 'file_id'.")

        self.source_url = cleaned_url or None
        return self


class CircularUpdate(BaseModel):
    title: Optional[str] = PydanticField(default=None, min_length=1, max_length=255)
    regulator: Optional[str] = PydanticField(default=None, max_length=120)
    reference_number: Optional[str] = PydanticField(default=None, max_length=120)
    notes: Optional[str] = PydanticField(default=None, max_length=2000)
    repository_ids: Optional[List[UUID]] = None


class CircularRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    team_id: str
    uploaded_by_id: str
    title: str
    regulator: Optional[str] = None
    reference_number: Optional[str] = None
    notes: Optional[str] = None
    file_id: Optional[UUID] = None
    file: Optional[StoredFile] = None
    source_url: Optional[str] = None
    status: CircularStatus
    error_code: Optional[str] = None
    error_message: Optional[str] = None
    failed_at: Optional[datetime] = None
    live_stage: Optional[str] = None
    live_stage_detail: Optional[str] = None
    report_available: bool = False
    implementation_spec_available: bool = False
    temporal_workflow_id: Optional[str] = None
    repositories: List[CircularRepositoryRead] = PydanticField(default_factory=list)
    created_at: datetime
    updated_at: datetime
