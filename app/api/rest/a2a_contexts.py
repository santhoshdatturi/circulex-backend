from typing import Annotated

from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import get_current_team_id, require_team_analyst
from app.core.errors import NotFoundError
from app.infrastructure.database import get_db_session
from app.models.a2a import A2AContextRead
from app.services import a2a_context_service

router = APIRouter(prefix="/a2a/contexts", tags=["A2A"])


@router.get("", response_model=list[A2AContextRead])
async def list_a2a_contexts(
    team_id: Annotated[str, Depends(get_current_team_id)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> list[A2AContextRead]:
    """Lists multi-turn A2A conversation contexts for the authenticated team."""
    contexts = await a2a_context_service.list_contexts(
        db, team_id=team_id, limit=limit, offset=offset
    )
    return [A2AContextRead.model_validate(ctx) for ctx in contexts]


@router.delete("/{context_id}")
async def delete_a2a_context(
    context_id: str,
    team_id: Annotated[str, Depends(require_team_analyst)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> dict[str, int | str]:
    """Deletes a specific A2A conversation context and its persisted tasks."""
    cleaned_id = context_id.strip()
    summary = await a2a_context_service.delete_context(
        db, team_id=team_id, context_id=cleaned_id
    )
    if summary is None:
        raise NotFoundError(
            "A2A conversation context not found.",
            context={"context_id": cleaned_id},
        )
    return {"status": "deleted", "context_id": cleaned_id, **summary}
