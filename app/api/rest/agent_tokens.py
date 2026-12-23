from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import (
    get_current_team_id,
    get_current_team_role,
    get_current_user_id,
)
from app.core.constants import TeamRole
from app.infrastructure.database import get_db_session
from app.models.agent_token import (
    AgentToken,
    AgentTokenCreateRequest,
    AgentTokenCreateResponse,
)
from app.services import agent_token_service

router = APIRouter(prefix="/agent-tokens", tags=["Agent Tokens"])


@router.get("", response_model=list[AgentToken])
async def list_agent_tokens(
    user_id: Annotated[str, Depends(get_current_user_id)],
    team_id: Annotated[str, Depends(get_current_team_id)],
    team_role: Annotated[TeamRole, Depends(get_current_team_role)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> list[AgentToken]:
    """
    Lists A2A agent tokens for the active team.
    Admins see all team tokens; non-admins see tokens they created.
    """
    return await agent_token_service.list_agent_tokens(
        db,
        user_id=user_id,
        team_id=team_id,
        team_role=team_role,
    )


@router.post(
    "",
    response_model=AgentTokenCreateResponse,
    status_code=status.HTTP_201_CREATED,
)
async def create_agent_token(
    payload: AgentTokenCreateRequest,
    user_id: Annotated[str, Depends(get_current_user_id)],
    team_id: Annotated[str, Depends(get_current_team_id)],
    team_role: Annotated[TeamRole, Depends(get_current_team_role)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> AgentTokenCreateResponse:
    """
    Mints an A2A Agent Bearer token inheriting the caller's user_id, team_id,
    and team_role with the user-selected expiration window.
    """
    record, access_token = await agent_token_service.create_agent_token(
        db,
        user_id=user_id,
        team_id=team_id,
        team_role=team_role,
        payload=payload,
    )
    return AgentTokenCreateResponse(token=record, access_token=access_token)


@router.delete("/{token_id}", response_model=AgentToken)
async def revoke_agent_token(
    token_id: UUID,
    user_id: Annotated[str, Depends(get_current_user_id)],
    team_id: Annotated[str, Depends(get_current_team_id)],
    team_role: Annotated[TeamRole, Depends(get_current_team_role)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> AgentToken:
    """Revokes an A2A agent token (creators can revoke their own; admins can revoke any in the team)."""
    return await agent_token_service.revoke_agent_token(
        db,
        token_id=token_id,
        user_id=user_id,
        team_id=team_id,
        team_role=team_role,
    )
