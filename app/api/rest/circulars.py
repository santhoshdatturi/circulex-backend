from typing import Annotated, Any, Optional, cast
from uuid import UUID

from fastapi import APIRouter, Depends, Query, status
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload
from sqlmodel import col, select

from app.api.dependencies import (
    get_current_team_id,
    get_current_user_id,
    require_team_analyst,
)
from app.core.errors import CircularNotFound, SandboxNotFound
from app.infrastructure.database import get_db_session
from app.models.circular import (
    CircularCreate,
    CircularRead,
    CircularStatus,
    CircularUpdate,
    RegulatoryCircular,
)
from app.models.sandbox import SandboxInstance, SandboxInstanceRead
from app.services import circular_service

router = APIRouter(
    prefix="/circulars",
    tags=["Regulatory Circulars"],
)


@router.post("", response_model=CircularRead, status_code=status.HTTP_201_CREATED)
async def create_circular(
    payload: CircularCreate,
    user_id: Annotated[str, Depends(get_current_user_id)],
    team_id: Annotated[str, Depends(require_team_analyst)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> CircularRead:
    """Confirms an S3 upload and registers a new regulatory circular."""
    circular = await circular_service.create_circular(
        db,
        team_id=team_id,
        user_id=user_id,
        payload=payload,
    )
    return CircularRead.model_validate(circular)


@router.get("", response_model=list[CircularRead])
async def list_circulars(
    team_id: Annotated[str, Depends(get_current_team_id)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    circular_status: Annotated[Optional[CircularStatus], Query(alias="status")] = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> list[CircularRead]:
    """Lists regulatory circulars belonging to the active team."""
    stmt = (
        select(RegulatoryCircular)
        .where(col(RegulatoryCircular.team_id) == team_id)
        .options(
            selectinload(cast(Any, RegulatoryCircular.file)),
            selectinload(cast(Any, RegulatoryCircular.repositories)),
        )
    )
    if circular_status is not None:
        stmt = stmt.where(col(RegulatoryCircular.status) == circular_status)
    stmt = (
        stmt.order_by(col(RegulatoryCircular.created_at).desc())
        .offset(offset)
        .limit(limit)
    )
    circulars = list((await db.execute(stmt)).scalars().all())
    return [CircularRead.model_validate(c) for c in circulars]


@router.get("/{circular_id}", response_model=CircularRead)
async def get_circular(
    circular_id: UUID,
    team_id: Annotated[str, Depends(get_current_team_id)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> CircularRead:
    result = await db.execute(
        select(RegulatoryCircular)
        .where(
            col(RegulatoryCircular.id) == circular_id,
            col(RegulatoryCircular.team_id) == team_id,
        )
        .options(
            selectinload(cast(Any, RegulatoryCircular.file)),
            selectinload(cast(Any, RegulatoryCircular.repositories)),
        )
    )
    circular = result.scalar_one_or_none()
    if circular is None:
        raise CircularNotFound(str(circular_id))
    return CircularRead.model_validate(circular)


@router.patch("/{circular_id}", response_model=CircularRead)
async def update_circular(
    circular_id: UUID,
    payload: CircularUpdate,
    team_id: Annotated[str, Depends(require_team_analyst)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> CircularRead:
    updated = await circular_service.update_circular(
        db,
        circular_id=circular_id,
        team_id=team_id,
        payload=payload,
    )
    return CircularRead.model_validate(updated)


@router.post("/{circular_id}/retry", response_model=CircularRead)
async def retry_circular(
    circular_id: UUID,
    team_id: Annotated[str, Depends(require_team_analyst)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> CircularRead:
    """Restarts sandbox processing for a failed regulatory circular."""
    circular = await circular_service.retry_circular(
        db,
        circular_id=circular_id,
        team_id=team_id,
    )
    return CircularRead.model_validate(circular)


@router.delete("/{circular_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_circular(
    circular_id: UUID,
    team_id: Annotated[str, Depends(require_team_analyst)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> None:
    await circular_service.delete_circular(
        db,
        circular_id=circular_id,
        team_id=team_id,
    )


@router.get("/{circular_id}/sandbox", response_model=SandboxInstanceRead)
async def get_circular_sandbox(
    circular_id: UUID,
    team_id: Annotated[str, Depends(get_current_team_id)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> SandboxInstanceRead:
    """Returns read-only EC2 sandbox status and metadata for a regulatory circular."""
    sandbox = (
        await db.execute(
            select(SandboxInstance).where(
                col(SandboxInstance.circular_id) == circular_id,
                col(SandboxInstance.team_id) == team_id,
            )
        )
    ).scalar_one_or_none()
    if sandbox is None:
        raise SandboxNotFound(str(circular_id))
    return SandboxInstanceRead.model_validate(sandbox)
