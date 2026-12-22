from datetime import UTC, datetime
from enum import StrEnum
from typing import TYPE_CHECKING, List, Optional
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict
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


class CircularBase(SQLModel):
    title: str = Field(min_length=1, max_length=255)
    regulator: Optional[str] = Field(default=None, max_length=120)
    reference_number: Optional[str] = Field(default=None, max_length=120)
    notes: Optional[str] = Field(default=None, max_length=2000)


class RegulatoryCircular(CircularBase, table=True):
    __tablename__ = "regulatory_circulars"

    id: UUID = Field(default_factory=uuid4, primary_key=True, index=True)
    team_id: str = Field(foreign_key="teams.id", index=True, nullable=False)
    uploaded_by_id: str = Field(foreign_key="users.id", index=True, nullable=False)
    file_id: UUID = Field(
        foreign_key="stored_files.id", unique=True, index=True, nullable=False
    )
    status: CircularStatus = Field(
        default=CircularStatus.UPLOADED, index=True, nullable=False
    )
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
    created_at: datetime
    updated_at: datetime


class CircularCreate(CircularBase):
    file_id: UUID
    repository_ids: List[UUID] = Field(default_factory=list)


class CircularUpdate(BaseModel):
    title: Optional[str] = PydanticField(default=None, min_length=1, max_length=255)
    regulator: Optional[str] = PydanticField(default=None, max_length=120)
    reference_number: Optional[str] = PydanticField(default=None, max_length=120)
    notes: Optional[str] = PydanticField(default=None, max_length=2000)
    repository_ids: Optional[List[UUID]] = None


class CircularRead(CircularBase):
    id: UUID
    team_id: str
    uploaded_by_id: str
    file_id: UUID
    file: Optional[StoredFile] = None
    status: CircularStatus
    temporal_workflow_id: Optional[str] = None
    repositories: List[CircularRepositoryRead] = Field(default_factory=list)
    created_at: datetime
    updated_at: datetime
