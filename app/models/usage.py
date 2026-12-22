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


class AiUsageEvent(SQLModel, table=True):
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
    model_id: str = Field(max_length=160)
    provider: Optional[str] = Field(default=None, max_length=64)
    input_tokens: int = Field(default=0, ge=0)
    output_tokens: int = Field(default=0, ge=0)
    cached_input_tokens: int = Field(default=0, ge=0)
    cache_write_tokens: int = Field(default=0, ge=0)
    total_tokens: int = Field(default=0, ge=0)
    input_rate_per_1m_usd: Decimal = Field(
        default=Decimal("0.000000"),
        sa_column=Column(Numeric(12, 6), nullable=False, default=Decimal("0.000000")),
    )
    output_rate_per_1m_usd: Decimal = Field(
        default=Decimal("0.000000"),
        sa_column=Column(Numeric(12, 6), nullable=False, default=Decimal("0.000000")),
    )
    cached_input_rate_per_1m_usd: Decimal = Field(
        default=Decimal("0.000000"),
        sa_column=Column(Numeric(12, 6), nullable=False, default=Decimal("0.000000")),
    )
    cache_write_rate_per_1m_usd: Decimal = Field(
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

    team: Optional["Team"] = Relationship(back_populates="ai_usage_events")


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
    events: list[SandboxAiUsageItem] = PydanticField(default_factory=list, max_length=200)


class SandboxUsageIngestResponse(BaseModel):
    circular_id: UUID
    recorded_count: int
    duplicate_count: int


class ComputeIntervalRead(BaseModel):
    id: UUID
    sandbox_id: UUID
    ec2_instance_id: Optional[str] = None
    instance_type: str
    region: str
    started_at: datetime
    ended_at: Optional[datetime] = None
    duration_seconds: int
    billable_seconds: int
    hourly_rate_usd: Decimal
    estimated_cost_usd: Decimal
    is_live: bool
    settled_at: Optional[datetime] = None


class SandboxBillingRead(BaseModel):
    sandbox_id: UUID
    attempt_number: int
    ec2_instance_id: Optional[str] = None
    instance_type: str
    region: str
    status: str
    ebs_volume_gb: int
    ebs_volume_type: str
    ebs_cost_usd: Decimal
    compute_cost_usd: Decimal
    active_seconds: int
    billable_seconds: int
    provisioned_at: Optional[datetime] = None
    terminated_at: Optional[datetime] = None
    settled_at: Optional[datetime] = None


class Ec2UsageBreakdown(BaseModel):
    total_compute_seconds: int
    total_billable_seconds: int
    compute_cost_usd: Decimal
    ebs_cost_usd: Decimal
    total_ec2_cost_usd: Decimal
    sandboxes: list[SandboxBillingRead] = PydanticField(default_factory=list)
    intervals: list[ComputeIntervalRead] = PydanticField(default_factory=list)


class AiUsageStageSummary(BaseModel):
    stage: str
    pipeline_phase: str
    calls: int
    input_tokens: int
    output_tokens: int
    cached_input_tokens: int
    total_tokens: int
    estimated_cost_usd: Decimal


class AiUsageModelSummary(BaseModel):
    model_id: str
    calls: int
    input_tokens: int
    output_tokens: int
    cached_input_tokens: int
    total_tokens: int
    estimated_cost_usd: Decimal


class AiUsageBreakdown(BaseModel):
    total_calls: int
    total_input_tokens: int
    total_output_tokens: int
    total_cached_input_tokens: int
    total_tokens: int
    total_ai_cost_usd: Decimal
    by_stage: list[AiUsageStageSummary] = PydanticField(default_factory=list)
    by_model: list[AiUsageModelSummary] = PydanticField(default_factory=list)


class CircularUsageResponse(BaseModel):
    circular_id: UUID
    circular_deleted: bool
    circular_title: Optional[str] = None
    ec2: Ec2UsageBreakdown
    ai: AiUsageBreakdown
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
    total_tokens: int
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
    settled_amount_usd: Decimal
    remaining_outstanding_cost_usd: Decimal
