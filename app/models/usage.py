from datetime import UTC, datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Optional
from uuid import UUID, uuid4

import sqlalchemy as sa
from pydantic import BaseModel
from pydantic import Field as PydanticField
from sqlalchemy import Column, ForeignKey, Numeric, String
from sqlmodel import Field, Relationship, SQLModel

if TYPE_CHECKING:
    from app.models.sandbox import SandboxInstance
    from app.models.team import Team


class SandboxComputeInterval(SQLModel, table=True):
    """Tracks each EC2 running interval (start -> stop/terminate) and its compute cost."""

    __tablename__ = "sandbox_compute_intervals"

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
    sandbox_id: UUID = Field(
        sa_column=Column(
            sa.Uuid,
            ForeignKey("sandbox_instances.id", ondelete="CASCADE"),
            index=True,
            nullable=False,
        )
    )
    ec2_instance_id: Optional[str] = Field(default=None, index=True, max_length=64)
    instance_type: str = Field(max_length=40)
    region: str = Field(max_length=32)
    started_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )
    ended_at: Optional[datetime] = Field(default=None, nullable=True, index=True)
    duration_seconds: Optional[int] = Field(default=None, nullable=True)
    billable_seconds: Optional[int] = Field(default=None, nullable=True)
    hourly_rate_usd: Decimal = Field(
        default=Decimal("0.000000"),
        sa_column=Column(Numeric(12, 6), nullable=False, default=Decimal("0.000000")),
    )
    estimated_cost_usd: Decimal = Field(
        default=Decimal("0.000000"),
        sa_column=Column(Numeric(14, 6), nullable=False, default=Decimal("0.000000")),
    )
    settled_at: Optional[datetime] = Field(default=None, nullable=True, index=True)
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )

    team: Optional["Team"] = Relationship(back_populates="compute_intervals")
    sandbox: Optional["SandboxInstance"] = Relationship(
        back_populates="compute_intervals"
    )


class AiTokenUsageBase(SQLModel):
    """Shared AI token, rate-snapshot, and cost columns for AI billing ledgers."""

    model_id: str = Field(max_length=160)
    provider: Optional[str] = Field(default=None, max_length=64)
    input_tokens: int = Field(default=0, ge=0)
    output_tokens: int = Field(default=0, ge=0)
    cached_input_tokens: int = Field(default=0, ge=0)
    total_tokens: int = Field(default=0, ge=0)
    input_rate_per_1m_usd: Decimal = Field(
        default=Decimal("0.000000"),
        max_digits=12,
        decimal_places=6,
        nullable=False,
    )
    output_rate_per_1m_usd: Decimal = Field(
        default=Decimal("0.000000"),
        max_digits=12,
        decimal_places=6,
        nullable=False,
    )
    cached_input_rate_per_1m_usd: Decimal = Field(
        default=Decimal("0.000000"),
        max_digits=12,
        decimal_places=6,
        nullable=False,
    )
    estimated_cost_usd: Decimal = Field(
        default=Decimal("0.000000"),
        max_digits=14,
        decimal_places=6,
        nullable=False,
    )
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )


class AiUsageEvent(AiTokenUsageBase, table=True):
    """Idempotent per-invocation LLM token and cost ledger attributed to a circular."""

    __tablename__ = "ai_usage_events"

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
    idempotency_key: str = Field(unique=True, index=True, max_length=255)
    pipeline_phase: str = Field(max_length=40)
    stage: str = Field(max_length=64)
    cache_write_tokens: int = Field(default=0, ge=0)
    cache_write_rate_per_1m_usd: Decimal = Field(
        default=Decimal("0.000000"),
        sa_column=Column(Numeric(12, 6), nullable=False, default=Decimal("0.000000")),
    )
    settled_at: Optional[datetime] = Field(default=None, nullable=True, index=True)

    team: Optional["Team"] = Relationship(back_populates="ai_usage_events")


class A2AUsageEvent(AiTokenUsageBase, table=True):
    """Per-request LLM token and cost ledger for authenticated A2A routing calls."""

    __tablename__ = "a2a_usage_events"

    id: UUID = Field(default_factory=uuid4, primary_key=True, index=True)
    team_id: str = Field(
        sa_column=Column(
            String,
            ForeignKey("teams.id", ondelete="CASCADE"),
            index=True,
            nullable=False,
        )
    )
    user_id: Optional[str] = Field(
        default=None,
        sa_column=Column(
            String,
            ForeignKey("users.id", ondelete="SET NULL"),
            index=True,
            nullable=True,
        ),
    )
    task_id: str = Field(index=True, max_length=64)
    settled_at: Optional[datetime] = Field(default=None, nullable=True, index=True)

    team: Optional["Team"] = Relationship(back_populates="a2a_usage_events")


class SandboxAiUsageItem(BaseModel):
    idempotency_key: str = PydanticField(min_length=1, max_length=255)
    pipeline_phase: str = PydanticField(min_length=1, max_length=40)
    stage: str = PydanticField(min_length=1, max_length=64)
    model_id: str = PydanticField(min_length=1, max_length=160)
    provider: Optional[str] = PydanticField(default=None, max_length=64)
    input_tokens: int = PydanticField(ge=0)
    output_tokens: int = PydanticField(ge=0)
    cached_input_tokens: int = PydanticField(default=0, ge=0)
    cache_write_tokens: int = PydanticField(default=0, ge=0)
    total_tokens: int = PydanticField(ge=0)


class SandboxUsageIngestRequest(BaseModel):
    events: list[SandboxAiUsageItem] = PydanticField(
        default_factory=list, max_length=200
    )


class SandboxUsageIngestResponse(BaseModel):
    circular_id: UUID
    recorded_count: int
    duplicate_count: int


class Ec2UsageBreakdown(BaseModel):
    total_compute_seconds: int
    total_billable_seconds: int
    compute_cost_usd: Decimal
    ebs_cost_usd: Decimal
    total_ec2_cost_usd: Decimal


class AiUsageBreakdown(BaseModel):
    total_calls: int
    total_input_tokens: int
    total_output_tokens: int
    total_cached_input_tokens: int
    total_tokens: int
    total_ai_cost_usd: Decimal


class AiAgentUsageBreakdown(BaseModel):
    stage: str
    calls: int
    input_tokens: int
    output_tokens: int
    cached_input_tokens: int
    total_tokens: int
    models_used: list[str] = PydanticField(default_factory=list)
    estimated_cost_usd: Decimal


class CircularUsageResponse(BaseModel):
    circular_id: UUID
    circular_deleted: bool
    circular_title: Optional[str] = None
    ec2: Ec2UsageBreakdown
    ai: AiUsageBreakdown
    agents: list[AiAgentUsageBreakdown] = PydanticField(default_factory=list)
    total_cost_usd: Decimal
    outstanding_cost_usd: Decimal
    settled_cost_usd: Decimal


class CircularBillingSummaryItem(BaseModel):
    circular_id: UUID
    circular_deleted: bool
    circular_title: Optional[str] = None
    ec2_compute_cost_usd: Decimal
    ebs_cost_usd: Decimal
    ai_cost_usd: Decimal
    total_tokens: int
    total_cost_usd: Decimal
    outstanding_cost_usd: Decimal
    settled_cost_usd: Decimal


class TeamUsageSummaryResponse(BaseModel):
    team_id: str
    ec2_compute_cost_usd: Decimal
    ebs_cost_usd: Decimal
    ai_cost_usd: Decimal
    a2a_ai_cost_usd: Decimal = Decimal("0.000000")
    total_tokens: int
    a2a_tokens: int = 0
    total_cost_usd: Decimal
    outstanding_cost_usd: Decimal
    settled_cost_usd: Decimal
    has_outstanding_bills: bool
    circulars: list[CircularBillingSummaryItem] = PydanticField(default_factory=list)


class SettleTeamBillsResponse(BaseModel):
    team_id: str
    settled_intervals: int
    settled_sandboxes: int
    settled_ai_events: int
    settled_a2a_events: int = 0
    settled_amount_usd: Decimal
    remaining_outstanding_cost_usd: Decimal
