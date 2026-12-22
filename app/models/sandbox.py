from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from typing import TYPE_CHECKING, List, Optional
from uuid import UUID, uuid4

import sqlalchemy as sa
from pydantic import BaseModel
from pydantic import Field as PydanticField
from sqlalchemy import Column, ForeignKey, Numeric, String
from sqlmodel import Field, Relationship, SQLModel

from app.models.common import check_enum
from app.models.mcp import McpTransport

if TYPE_CHECKING:
    from app.models.circular import RegulatoryCircular
    from app.models.team import Team
    from app.models.usage import SandboxComputeInterval


class SandboxStatus(StrEnum):
    PROVISIONING = "provisioning"
    RUNNING = "running"
    STOPPED = "stopped"
    TERMINATING = "terminating"
    TERMINATED = "terminated"
    FAILED = "failed"


class SandboxInstance(SQLModel, table=True):
    __tablename__ = "sandbox_instances"

    id: UUID = Field(default_factory=uuid4, primary_key=True, index=True)
    team_id: str = Field(
        sa_column=Column(
            String,
            ForeignKey("teams.id", ondelete="CASCADE"),
            index=True,
            nullable=False,
        )
    )
    circular_id: Optional[UUID] = Field(
        default=None,
        sa_column=Column(
            sa.Uuid,
            ForeignKey("regulatory_circulars.id", ondelete="SET NULL"),
            index=True,
            nullable=True,
        ),
    )
    billing_circular_id: UUID = Field(index=True, nullable=False)
    circular_title: Optional[str] = Field(default=None, max_length=255)
    attempt_number: int = Field(default=1, nullable=False)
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
    ebs_volume_gb: int = Field(default=30, nullable=False)
    ebs_volume_type: str = Field(default="gp3", max_length=16)
    ebs_hourly_rate_usd: Decimal = Field(
        default=Decimal("0.000000"),
        sa_column=Column(Numeric(12, 6), nullable=False, default=Decimal("0.000000")),
    )
    ebs_cost_usd: Decimal = Field(
        default=Decimal("0.000000"),
        sa_column=Column(Numeric(14, 6), nullable=False, default=Decimal("0.000000")),
    )
    settled_at: Optional[datetime] = Field(default=None, nullable=True, index=True)
    provisioned_at: Optional[datetime] = Field(default=None, nullable=True)
    terminated_at: Optional[datetime] = Field(default=None, nullable=True)
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )

    team: Optional["Team"] = Relationship(back_populates="sandboxes")
    circular: Optional["RegulatoryCircular"] = Relationship(back_populates="sandboxes")
    compute_intervals: List["SandboxComputeInterval"] = Relationship(
        back_populates="sandbox",
        sa_relationship_kwargs={"cascade": "all, delete-orphan"},
    )


class ScopedGitHubTokenItem(BaseModel):
    github_installation_id: int
    token: str
    expires_at: str
    repositories: list[str]


class SandboxGitHubTokensResponse(BaseModel):
    circular_id: UUID
    tokens: list[ScopedGitHubTokenItem]


class SandboxMcpServerItem(BaseModel):
    id: UUID
    name: str
    url: str
    transport: McpTransport
    headers: dict[str, str] = PydanticField(default_factory=dict)


class SandboxMcpServersResponse(BaseModel):
    circular_id: UUID
    servers: list[SandboxMcpServerItem]
