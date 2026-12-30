from datetime import UTC, datetime
from typing import Any, Optional
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict
from sqlalchemy import (
    JSON,
    BigInteger,
    Column,
    DateTime,
    Index,
    Integer,
    LargeBinary,
    String,
    UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlmodel import Field, SQLModel

_JSON_VARIANT = JSON().with_variant(JSONB(), "postgresql")


def team_owner_key(team_id: str) -> str:
    """Canonical owner identifier scoping A2A task records to a team."""
    return f"team:{team_id}"


class A2ATaskRecord(SQLModel, table=True):
    """Persisted A2A protocol Task rows managed by VersionedDatabaseTaskStore."""

    __tablename__ = "a2a_tasks"
    __table_args__ = (
        Index("idx_a2a_tasks_owner_last_updated", "owner", "last_updated"),
    )

    id: str = Field(
        sa_column=Column(String(36), primary_key=True, index=True),
    )
    context_id: str = Field(
        sa_column=Column(String(128), nullable=False, index=True),
    )
    kind: str = Field(
        default="task",
        sa_column=Column(String(16), nullable=False, default="task"),
    )
    owner: Optional[str] = Field(
        default=None,
        sa_column=Column(String(255), nullable=True),
    )
    # Naive UTC timestamp matching protobuf Timestamp.ToDatetime() in a2a-sdk.
    last_updated: Optional[datetime] = Field(
        default=None,
        sa_column=Column(DateTime, nullable=True),
    )
    status: dict[str, Any] = Field(
        sa_column=Column(_JSON_VARIANT, nullable=False),
    )
    artifacts: Optional[list[dict[str, Any]]] = Field(
        default=None,
        sa_column=Column(_JSON_VARIANT, nullable=True),
    )
    history: Optional[list[dict[str, Any]]] = Field(
        default=None,
        sa_column=Column(_JSON_VARIANT, nullable=True),
    )
    protocol_version: Optional[str] = Field(
        default=None,
        sa_column=Column(String(16), nullable=True),
    )
    task_metadata: Optional[dict[str, Any]] = Field(
        default=None,
        sa_column=Column("metadata", _JSON_VARIANT, nullable=True),
    )


class A2ATaskVersionRecord(SQLModel, table=True):
    """Optimistic CAS version side table for VersionedDatabaseTaskStore."""

    __tablename__ = "a2a_task_versions"

    task_id: str = Field(
        sa_column=Column(String(36), primary_key=True),
    )
    owner: Optional[str] = Field(
        default=None,
        sa_column=Column(String(255), nullable=True),
    )
    version: int = Field(
        sa_column=Column(BigInteger, nullable=False),
    )


class A2ATaskEventRecord(SQLModel, table=True):
    """Append-only serialized StreamResponse events for cross-replica A2A streaming."""

    __tablename__ = "a2a_task_events"

    seq: Optional[int] = Field(
        default=None,
        sa_column=Column(
            BigInteger().with_variant(Integer, "sqlite"),
            primary_key=True,
            autoincrement=True,
        ),
    )
    task_id: str = Field(
        sa_column=Column(String(36), nullable=False, index=True),
    )
    owner: Optional[str] = Field(
        default=None,
        sa_column=Column(String(255), nullable=True),
    )
    task_version: int = Field(
        sa_column=Column(BigInteger, nullable=False),
    )
    event_data: bytes = Field(
        sa_column=Column(LargeBinary, nullable=False),
    )


class A2AContext(SQLModel, table=True):
    """Tenant-scoped multi-turn working memory and sliding message history per A2A context_id."""

    __tablename__ = "a2a_contexts"
    __table_args__ = (
        UniqueConstraint(
            "team_id",
            "context_id",
            name="uq_a2a_contexts_team_context",
        ),
    )

    id: UUID = Field(default_factory=uuid4, primary_key=True, index=True)
    team_id: str = Field(
        foreign_key="teams.id", ondelete="CASCADE", index=True, nullable=False
    )
    user_id: str = Field(
        foreign_key="users.id", ondelete="CASCADE", index=True, nullable=False
    )
    context_id: str = Field(
        sa_column=Column(String(128), nullable=False, index=True),
    )
    active_circular_id: Optional[UUID] = Field(default=None, nullable=True)
    active_file_id: Optional[UUID] = Field(default=None, nullable=True)
    active_proposal_id: Optional[str] = Field(
        default=None, max_length=128, nullable=True
    )
    active_mcp_server_id: Optional[UUID] = Field(default=None, nullable=True)
    pending_skill: Optional[str] = Field(default=None, max_length=64, nullable=True)
    pending_params: dict[str, Any] = Field(
        default_factory=dict,
        sa_column=Column(_JSON_VARIANT, nullable=False, default=dict),
    )
    messages: list[dict[str, Any]] = Field(
        default_factory=list,
        sa_column=Column(_JSON_VARIANT, nullable=False, default=list),
    )
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC),
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC),
        sa_column=Column(DateTime(timezone=True), nullable=False, index=True),
    )


class A2AContextRead(BaseModel):
    """Public REST response schema for a persisted A2A conversation context."""

    model_config = ConfigDict(from_attributes=True)

    context_id: str
    team_id: str
    user_id: str
    active_circular_id: Optional[UUID] = None
    active_file_id: Optional[UUID] = None
    active_proposal_id: Optional[str] = None
    active_mcp_server_id: Optional[UUID] = None
    pending_skill: Optional[str] = None
    messages: list[dict[str, Any]]
    created_at: datetime
    updated_at: datetime
