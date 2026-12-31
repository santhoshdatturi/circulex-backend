from typing import Annotated

from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import get_current_team_id, require_team_admin
from app.infrastructure.database import get_db_session
from app.models.usage import SettleTeamBillsResponse, TeamUsageSummaryResponse
from app.services import usage_ingestion_service, usage_reporting_service

router = APIRouter(
    prefix="/usage",
    tags=["Usage & Billing"],
)


@router.get("/summary", response_model=TeamUsageSummaryResponse)
async def get_team_usage_summary(
    team_id: Annotated[str, Depends(get_current_team_id)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> TeamUsageSummaryResponse:
    """Returns team-level EC2 + AI usage bills, including retained deleted circulars."""
    return await usage_reporting_service.get_team_usage_summary(db, team_id=team_id)


@router.post("/settle", response_model=SettleTeamBillsResponse)
async def settle_team_bills(
    team_id: Annotated[str, Depends(require_team_admin)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> SettleTeamBillsResponse:
    """Marks closed compute intervals, terminated EBS charges, and AI bills as settled."""
    return await usage_ingestion_service.settle_team_bills(db, team_id=team_id)
