from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid4

from pydantic import BaseModel
from pydantic import Field as PydanticField
from sqlalchemy import Column, Numeric
from sqlmodel import Field, SQLModel


class Ec2PricingRate(SQLModel, table=True):
    """Versioned EC2 compute hourly rates stored in the `pricing` schema."""

    __tablename__ = "ec2_pricing_rates"
    __table_args__ = {"schema": "pricing"}

    id: UUID = Field(default_factory=uuid4, primary_key=True, index=True)
    region: str = Field(index=True, min_length=1, max_length=32)
    instance_type: str = Field(index=True, min_length=1, max_length=40)
    os_type: str = Field(default="linux", min_length=1, max_length=24)
    tenancy: str = Field(default="shared", min_length=1, max_length=24)
    hourly_rate_usd: Decimal = Field(
        sa_column=Column(Numeric(12, 6), nullable=False),
    )
    min_billable_seconds: int = Field(default=60, ge=0)
    is_active: bool = Field(default=True, index=True, nullable=False)
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )


class EbsPricingRate(SQLModel, table=True):
    """Versioned EBS storage GB-month rates stored in the `pricing` schema."""

    __tablename__ = "ebs_pricing_rates"
    __table_args__ = {"schema": "pricing"}

    id: UUID = Field(default_factory=uuid4, primary_key=True, index=True)
    region: str = Field(index=True, min_length=1, max_length=32)
    volume_type: str = Field(index=True, min_length=1, max_length=16)
    gb_month_rate_usd: Decimal = Field(
        sa_column=Column(Numeric(12, 6), nullable=False),
    )
    is_active: bool = Field(default=True, index=True, nullable=False)
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )


class AiModelPricingRate(SQLModel, table=True):
    """Versioned AI model token rates (per 1M tokens) stored in the `pricing` schema."""

    __tablename__ = "ai_model_pricing_rates"
    __table_args__ = {"schema": "pricing"}

    id: UUID = Field(default_factory=uuid4, primary_key=True, index=True)
    provider: str = Field(default="*", index=True, min_length=1, max_length=64)
    model_id: str = Field(index=True, min_length=1, max_length=160)
    input_per_1m_usd: Decimal = Field(
        sa_column=Column(Numeric(12, 6), nullable=False),
    )
    output_per_1m_usd: Decimal = Field(
        sa_column=Column(Numeric(12, 6), nullable=False),
    )
    cached_input_per_1m_usd: Decimal = Field(
        default=Decimal("0.000000"),
        sa_column=Column(Numeric(12, 6), nullable=False, default=Decimal("0.000000")),
    )
    cache_write_per_1m_usd: Decimal = Field(
        default=Decimal("0.000000"),
        sa_column=Column(Numeric(12, 6), nullable=False, default=Decimal("0.000000")),
    )
    is_active: bool = Field(default=True, index=True, nullable=False)
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )


class Ec2PricingRateCreate(BaseModel):
    region: str = PydanticField(min_length=1, max_length=32)
    instance_type: str = PydanticField(min_length=1, max_length=40)
    os_type: str = PydanticField(default="linux", min_length=1, max_length=24)
    tenancy: str = PydanticField(default="shared", min_length=1, max_length=24)
    hourly_rate_usd: Decimal = PydanticField(ge=Decimal(0))
    min_billable_seconds: int = PydanticField(default=60, ge=0)


class EbsPricingRateCreate(BaseModel):
    region: str = PydanticField(min_length=1, max_length=32)
    volume_type: str = PydanticField(min_length=1, max_length=16)
    gb_month_rate_usd: Decimal = PydanticField(ge=Decimal(0))


class AiModelPricingRateCreate(BaseModel):
    provider: str = PydanticField(default="*", min_length=1, max_length=64)
    model_id: str = PydanticField(min_length=1, max_length=160)
    input_per_1m_usd: Decimal = PydanticField(ge=Decimal(0))
    output_per_1m_usd: Decimal = PydanticField(ge=Decimal(0))
    cached_input_per_1m_usd: Decimal = PydanticField(
        default=Decimal("0.000000"), ge=Decimal(0)
    )
    cache_write_per_1m_usd: Decimal = PydanticField(
        default=Decimal("0.000000"), ge=Decimal(0)
    )


class PricingCatalogResponse(BaseModel):
    ec2_rates: list[Ec2PricingRate]
    ebs_rates: list[EbsPricingRate]
    ai_rates: list[AiModelPricingRate]


class PricingReloadResponse(BaseModel):
    ec2_count: int
    ebs_count: int
    ai_count: int
