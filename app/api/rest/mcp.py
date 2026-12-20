from typing import Annotated, Any, cast
from uuid import UUID

from fastapi import APIRouter, Depends, status
from sqlalchemy import delete as sa_delete
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import defer
from sqlmodel import col, select

from app.api.dependencies import (
    get_current_team_id,
    get_current_user_id,
    require_team_admin,
)
from app.core.errors import McpServerNotFound
from app.infrastructure.database import get_db_session
from app.models.mcp import (
    McpServer,
    McpServerCreate,
    McpServerRead,
    McpServerTestResponse,
    McpServerUpdate,
)
from app.services import mcp_service

router = APIRouter(prefix="/mcp-servers", tags=["MCP Servers"])


@router.get("", response_model=list[McpServerRead])
async def list_mcp_servers(
    team_id: Annotated[str, Depends(get_current_team_id)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> list[McpServerRead]:
    """Lists team MCP server connections without exposing encrypted credentials."""
    stmt = (
        select(McpServer)
        .where(col(McpServer.team_id) == team_id)
        .options(defer(cast(Any, McpServer.encrypted_auth_config)))
        .order_by(col(McpServer.created_at).desc())
    )
    servers = list((await db.execute(stmt)).scalars().all())
    return [McpServerRead.model_validate(server) for server in servers]


@router.post("", response_model=McpServerRead, status_code=status.HTTP_201_CREATED)
async def create_mcp_server(
    payload: McpServerCreate,
    user_id: Annotated[str, Depends(get_current_user_id)],
    team_id: Annotated[str, Depends(require_team_admin)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> McpServerRead:
    server = await mcp_service.create_mcp_server(
        db,
        team_id=team_id,
        user_id=user_id,
        payload=payload,
    )
    return McpServerRead.model_validate(server)


@router.patch("/{server_id}", response_model=McpServerRead)
async def update_mcp_server(
    server_id: UUID,
    payload: McpServerUpdate,
    team_id: Annotated[str, Depends(require_team_admin)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> McpServerRead:
    server = await mcp_service.update_mcp_server(
        db,
        team_id=team_id,
        server_id=server_id,
        payload=payload,
    )
    return McpServerRead.model_validate(server)


@router.post("/{server_id}/test", response_model=McpServerTestResponse)
async def test_mcp_server(
    server_id: UUID,
    team_id: Annotated[str, Depends(require_team_admin)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> McpServerTestResponse:
    return await mcp_service.test_mcp_server(
        db,
        team_id=team_id,
        server_id=server_id,
    )


@router.delete("/{server_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_mcp_server(
    server_id: UUID,
    team_id: Annotated[str, Depends(require_team_admin)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> None:
    stmt = (
        sa_delete(McpServer)
        .where(
            col(McpServer.id) == server_id,
            col(McpServer.team_id) == team_id,
        )
        .returning(col(McpServer.id))
    )
    deleted_id = (await db.execute(stmt)).scalar_one_or_none()
    if deleted_id is None:
        raise McpServerNotFound(str(server_id))
