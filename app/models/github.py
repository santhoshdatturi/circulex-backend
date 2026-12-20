from datetime import UTC, datetime
from typing import TYPE_CHECKING, List, Optional
from uuid import UUID, uuid4

from pydantic import BaseModel
from pydantic import Field as PydanticField
from sqlalchemy import UniqueConstraint
from sqlmodel import Field, Relationship, SQLModel

if TYPE_CHECKING:
    from app.models.circular import CircularRepository
    from app.models.team import Team


class GitHubInstallation(SQLModel, table=True):
    __tablename__ = "github_installations"

    id: UUID = Field(default_factory=uuid4, primary_key=True, index=True)
    team_id: str = Field(foreign_key="teams.id", index=True, nullable=False)
    connected_by_id: str = Field(foreign_key="users.id", index=True, nullable=False)
    github_installation_id: int = Field(unique=True, index=True, nullable=False)
    account_login: str = Field(min_length=1, max_length=120)
    account_type: str = Field(default="Organization", max_length=40)
    avatar_url: Optional[str] = Field(default=None, nullable=True)
    repository_selection: str = Field(default="all", max_length=20)
    is_active: bool = Field(default=True, nullable=False)
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )

    team: Optional["Team"] = Relationship(back_populates="github_installations")
    repositories: List["ConnectedRepository"] = Relationship(
        back_populates="installation",
        sa_relationship_kwargs={"cascade": "all, delete-orphan"},
    )


class ConnectedRepository(SQLModel, table=True):
    __tablename__ = "connected_repositories"
    __table_args__ = (
        UniqueConstraint(
            "team_id",
            "github_repo_id",
            name="uq_connected_repo_team_github_id",
        ),
    )

    id: UUID = Field(default_factory=uuid4, primary_key=True, index=True)
    team_id: str = Field(foreign_key="teams.id", index=True, nullable=False)
    installation_id: UUID = Field(
        foreign_key="github_installations.id", index=True, nullable=False
    )
    connected_by_id: str = Field(foreign_key="users.id", index=True, nullable=False)
    github_repo_id: int = Field(index=True, nullable=False)
    full_name: str = Field(min_length=3, max_length=255)
    default_branch: str = Field(default="main", min_length=1, max_length=120)
    private: bool = Field(default=True, nullable=False)
    html_url: Optional[str] = Field(default=None, nullable=True)
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )

    team: Optional["Team"] = Relationship(back_populates="repositories")
    installation: Optional["GitHubInstallation"] = Relationship(
        back_populates="repositories"
    )
    circular_links: List["CircularRepository"] = Relationship(
        back_populates="repository",
        sa_relationship_kwargs={"cascade": "all, delete-orphan"},
    )


class GitHubInstallationCallbackRequest(BaseModel):
    github_installation_id: int
    state: Optional[str] = None
    code: Optional[str] = None


class GitHubInstallUrlResponse(BaseModel):
    install_url: str


class ConnectedRepositoryUpdate(BaseModel):
    default_branch: Optional[str] = PydanticField(
        default=None, min_length=1, max_length=120
    )
