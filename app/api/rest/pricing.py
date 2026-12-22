from typing import Annotated

from fastapi import APIRouter, Depends, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import get_token_claims, require_pricing_admin
from app.infrastructure.database import get_db_session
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
from app.services import pricing_service

router = APIRouter(
    prefix="/pricing",
    tags=["Pricing Catalog"],
)


@router.get("", response_model=PricingCatalogResponse)
async def get_active_pricing_catalog(
    _claims: Annotated[dict[str, object], Depends(get_token_claims)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> PricingCatalogResponse:
    """Lists all currently active EC2, EBS, and AI pricing rates."""
    return await pricing_service.list_active_pricing(db)


@router.post(
    "/ec2",
    response_model=Ec2PricingRate,
    status_code=status.HTTP_201_CREATED,
)
async def upsert_ec2_pricing_rate(
    payload: Ec2PricingRateCreate,
    _admin: Annotated[None, Depends(require_pricing_admin)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> Ec2PricingRate:
    """Publishes a new active EC2 pricing rate version and refreshes the catalog cache."""
    return await pricing_service.publish_ec2_rate(db, payload)


@router.post(
    "/ebs",
    response_model=EbsPricingRate,
    status_code=status.HTTP_201_CREATED,
)
async def upsert_ebs_pricing_rate(
    payload: EbsPricingRateCreate,
    _admin: Annotated[None, Depends(require_pricing_admin)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> EbsPricingRate:
    """Publishes a new active EBS pricing rate version and refreshes the catalog cache."""
    return await pricing_service.publish_ebs_rate(db, payload)


@router.post(
    "/ai",
    response_model=AiModelPricingRate,
    status_code=status.HTTP_201_CREATED,
)
async def upsert_ai_pricing_rate(
    payload: AiModelPricingRateCreate,
    _admin: Annotated[None, Depends(require_pricing_admin)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> AiModelPricingRate:
    """Publishes a new active AI model pricing rate version and refreshes the catalog cache."""
    return await pricing_service.publish_ai_rate(db, payload)


@router.post("/reload", response_model=PricingReloadResponse)
async def reload_pricing_catalog(
    _admin: Annotated[None, Depends(require_pricing_admin)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> PricingReloadResponse:
    """Forces an immediate reload of the in-memory pricing catalog from PostgreSQL."""
    return await pricing_service.reload_pricing(db)
