from datetime import UTC, datetime
from enum import StrEnum
from typing import Optional
from uuid import UUID, uuid4

from sqlmodel import Field, SQLModel

from app.models.common import check_enum
from app.models.mcp import McpTransport


class SandboxStatus(StrEnum):
    PROVISIONING = "provisioning"
    RUNNING = "running"
    STOPPED = "stopped"
    TERMINATING = "terminating"
    TERMINATED = "terminated"
    FAILED = "failed"


class SandboxInstanceBase(SQLModel):
    ec2_instance_id: Optional[str] = Field(default=None, index=True, max_length=64)
    instance_type: str = Field(default="t3.medium", max_length=40)
    ami_id: Optional[str] = Field(default=None, max_length=64)
    region: str = Field(default="ap-south-1", max_length=32)
    temporal_task_queue: str = Field(index=True, max_length=160)
    status: SandboxStatus = Field(
        default=SandboxStatus.PROVISIONING,
        sa_column=check_enum(
            SandboxStatus,
            constraint_name="ck_sandbox_instances_status",
            index=True,
        ),
    )
    last_error: Optional[str] = Field(default=None, max_length=2000)


class SandboxInstance(SandboxInstanceBase, table=True):
    __tablename__ = "sandbox_instances"

    id: UUID = Field(default_factory=uuid4, primary_key=True, index=True)
    team_id: str = Field(foreign_key="teams.id", index=True, nullable=False)
    circular_id: UUID = Field(
        foreign_key="regulatory_circulars.id",
        unique=True,
        index=True,
        nullable=False,
    )
    provisioned_at: Optional[datetime] = Field(default=None, nullable=True)
    stopped_at: Optional[datetime] = Field(default=None, nullable=True)
    terminated_at: Optional[datetime] = Field(default=None, nullable=True)
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )


class SandboxInstanceRead(SandboxInstanceBase):
    id: UUID
    team_id: str
    circular_id: UUID
    provisioned_at: Optional[datetime] = None
    stopped_at: Optional[datetime] = None
    terminated_at: Optional[datetime] = None
    created_at: datetime
    updated_at: datetime


class ScopedGitHubTokenItem(SQLModel):
    github_installation_id: int
    token: str
    expires_at: str
    repositories: list[str]


class SandboxGitHubTokensResponse(SQLModel):
    circular_id: UUID
    tokens: list[ScopedGitHubTokenItem]


class SandboxMcpServerItem(SQLModel):
    id: UUID
    name: str
    url: str
    transport: McpTransport
    headers: dict[str, str] = Field(default_factory=dict)


class SandboxMcpServersResponse(SQLModel):
    circular_id: UUID
    servers: list[SandboxMcpServerItem]
