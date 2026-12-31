from datetime import UTC, datetime
from typing import TYPE_CHECKING, List, Optional

from sqlmodel import Field, Relationship, SQLModel

if TYPE_CHECKING:
    from app.models.agent_token import AgentToken
    from app.models.circular import RegulatoryCircular
    from app.models.file import StoredFile
    from app.models.github import ConnectedRepository, GitHubInstallation
    from app.models.mcp import McpServer
    from app.models.sandbox import SandboxInstance
    from app.models.usage import A2AUsageEvent, AiUsageEvent, SandboxComputeInterval


class Team(SQLModel, table=True):
    """Minimal bank/team tenant synced from Clerk Organizations via webhooks."""

    __tablename__ = "teams"

    id: str = Field(primary_key=True, index=True)
    name: str = Field(default="Team", min_length=1, max_length=150)
    slug: Optional[str] = Field(default=None, index=True, max_length=80)
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )

    files: List["StoredFile"] = Relationship(
        back_populates="team",
        sa_relationship_kwargs={"cascade": "all, delete-orphan"},
    )
    circulars: List["RegulatoryCircular"] = Relationship(
        back_populates="team",
        sa_relationship_kwargs={"cascade": "all, delete-orphan"},
    )
    github_installations: List["GitHubInstallation"] = Relationship(
        back_populates="team",
        sa_relationship_kwargs={"cascade": "all, delete-orphan"},
    )
    repositories: List["ConnectedRepository"] = Relationship(
        back_populates="team",
        sa_relationship_kwargs={"cascade": "all, delete-orphan"},
    )
    mcp_servers: List["McpServer"] = Relationship(
        back_populates="team",
        sa_relationship_kwargs={"cascade": "all, delete-orphan"},
    )
    sandboxes: List["SandboxInstance"] = Relationship(
        back_populates="team",
        sa_relationship_kwargs={"cascade": "all, delete-orphan"},
    )
    compute_intervals: List["SandboxComputeInterval"] = Relationship(
        back_populates="team",
        sa_relationship_kwargs={"cascade": "all, delete-orphan"},
    )
    ai_usage_events: List["AiUsageEvent"] = Relationship(
        back_populates="team",
        sa_relationship_kwargs={"cascade": "all, delete-orphan"},
    )
    a2a_usage_events: List["A2AUsageEvent"] = Relationship(
        back_populates="team",
        sa_relationship_kwargs={"cascade": "all, delete-orphan"},
    )
    agent_tokens: List["AgentToken"] = Relationship(
        back_populates="team",
        sa_relationship_kwargs={"cascade": "all, delete-orphan"},
    )
