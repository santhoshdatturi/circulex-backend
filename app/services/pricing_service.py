from __future__ import annotations

from typing import Any, Protocol, TypeVar

from sqlalchemy import update as sa_update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from app.core.pricing import load_pricing_catalog
from app.models.pricing import (
    AiModelPricingRate,
    AiModelPricingRateCreate,
    EbsPricingRate,
    EbsPricingRateCreate,
    Ec2PricingRate,
    Ec2PricingRateCreate,
    PricingCatalogResponse,
    PricingReloadResponse,
)


class _ActiveRateModel(Protocol):
    is_active: Any
    created_at: Any


_RateT = TypeVar("_RateT", bound=_ActiveRateModel)


async def _fetch_active(db: AsyncSession, model: type[_RateT]) -> list[_RateT]:
    return list(
        (
            await db.execute(
                select(model)
                .where(col(model.is_active).is_(True))
                .order_by(col(model.created_at).desc())
            )
        )
        .scalars()
        .all()
    )


async def _publish_rate(
    db: AsyncSession,
    model: type[_RateT],
    *,
    key_filters: list[Any],
    row: _RateT,
) -> _RateT:
    await db.execute(
        sa_update(model)
        .where(*key_filters, col(model.is_active).is_(True))
        .values(is_active=False)
    )
    db.add(row)
    await db.flush()
    await db.refresh(row)
    await load_pricing_catalog(db)
    return row


async def list_active_pricing(db: AsyncSession) -> PricingCatalogResponse:
    """Returns all currently active EC2, EBS, and AI pricing rows ordered newest first."""
    return PricingCatalogResponse(
        ec2_rates=await _fetch_active(db, Ec2PricingRate),
        ebs_rates=await _fetch_active(db, EbsPricingRate),
        ai_rates=await _fetch_active(db, AiModelPricingRate),
    )


async def publish_ec2_rate(
    db: AsyncSession, payload: Ec2PricingRateCreate
) -> Ec2PricingRate:
    """Deactivates any prior active EC2 rate for the same key and inserts a new active row."""
    region = payload.region.strip().lower()
    instance_type = payload.instance_type.strip().lower()
    os_type = payload.os_type.strip().lower()
    tenancy = payload.tenancy.strip().lower()

    return await _publish_rate(
        db,
        Ec2PricingRate,
        key_filters=[
            col(Ec2PricingRate.region) == region,
            col(Ec2PricingRate.instance_type) == instance_type,
            col(Ec2PricingRate.os_type) == os_type,
            col(Ec2PricingRate.tenancy) == tenancy,
        ],
        row=Ec2PricingRate(
            region=region,
            instance_type=instance_type,
            os_type=os_type,
            tenancy=tenancy,
            hourly_rate_usd=payload.hourly_rate_usd,
            min_billable_seconds=payload.min_billable_seconds,
            is_active=True,
        ),
    )


async def publish_ebs_rate(
    db: AsyncSession, payload: EbsPricingRateCreate
) -> EbsPricingRate:
    """Deactivates any prior active EBS rate for the same key and inserts a new active row."""
    region = payload.region.strip().lower()
    volume_type = payload.volume_type.strip().lower()

    return await _publish_rate(
        db,
        EbsPricingRate,
        key_filters=[
            col(EbsPricingRate.region) == region,
            col(EbsPricingRate.volume_type) == volume_type,
        ],
        row=EbsPricingRate(
            region=region,
            volume_type=volume_type,
            gb_month_rate_usd=payload.gb_month_rate_usd,
            is_active=True,
        ),
    )


async def publish_ai_rate(
    db: AsyncSession, payload: AiModelPricingRateCreate
) -> AiModelPricingRate:
    """Deactivates any prior active AI model rate for the same key and inserts a new active row."""
    provider = payload.provider.strip().lower()
    model_id = payload.model_id.strip().lower()

    return await _publish_rate(
        db,
        AiModelPricingRate,
        key_filters=[
            col(AiModelPricingRate.provider) == provider,
            col(AiModelPricingRate.model_id) == model_id,
        ],
        row=AiModelPricingRate(
            provider=provider,
            model_id=model_id,
            input_per_1m_usd=payload.input_per_1m_usd,
            output_per_1m_usd=payload.output_per_1m_usd,
            cached_input_per_1m_usd=payload.cached_input_per_1m_usd,
            cache_write_per_1m_usd=payload.cache_write_per_1m_usd,
            is_active=True,
        ),
    )


async def reload_pricing(db: AsyncSession) -> PricingReloadResponse:
    """Reloads the in-memory PricingCatalog from the database."""
    catalog = await load_pricing_catalog(db)
    return PricingReloadResponse(
        ec2_count=len(catalog.ec2_rates),
        ebs_count=len(catalog.ebs_rates),
        ai_count=len(catalog.ai_rates),
    )
