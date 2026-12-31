from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import get_sandbox_team_id
from app.infrastructure.database import get_db_session
from app.models.sandbox import (
    SandboxGitHubTokensResponse,
    SandboxMcpServersResponse,
)
from app.models.usage import SandboxUsageIngestRequest, SandboxUsageIngestResponse
from app.services import sandbox_service, usage_ingestion_service

router = APIRouter(
    prefix="/internal/sandboxes",
    tags=["Internal Sandboxes"],
)


@router.post("/{circular_id}/github-token", response_model=SandboxGitHubTokensResponse)
async def mint_sandbox_github_tokens(
    circular_id: UUID,
    team_id: Annotated[str, Depends(get_sandbox_team_id)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> SandboxGitHubTokensResponse:
    """
    Issues on-demand, 1-hour, repository-scoped GitHub App installation tokens
    for an active EC2 sandbox authenticated via its SANDBOX_API_JWT.
    """
    tokens = await sandbox_service.mint_github_tokens_for_sandbox(
        db,
        circular_id=circular_id,
        team_id=team_id,
    )
    return SandboxGitHubTokensResponse(circular_id=circular_id, tokens=tokens)


@router.post("/{circular_id}/mcp-servers", response_model=SandboxMcpServersResponse)
async def get_sandbox_mcp_servers(
    circular_id: UUID,
    team_id: Annotated[str, Depends(get_sandbox_team_id)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> SandboxMcpServersResponse:
    """
    Returns active MCP server endpoints and resolved outbound auth headers
    for an active EC2 sandbox authenticated via its SANDBOX_API_JWT.
    """
    servers = await sandbox_service.get_mcp_servers_for_sandbox(
        db,
        circular_id=circular_id,
        team_id=team_id,
    )
    return SandboxMcpServersResponse(circular_id=circular_id, servers=servers)


@router.post("/{circular_id}/usage", response_model=SandboxUsageIngestResponse)
async def ingest_sandbox_ai_usage(
    circular_id: UUID,
    payload: SandboxUsageIngestRequest,
    team_id: Annotated[str, Depends(get_sandbox_team_id)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> SandboxUsageIngestResponse:
    """
    Idempotently ingests AI token usage events reported by an active EC2 sandbox
    authenticated via its SANDBOX_API_JWT.
    """
    await sandbox_service.require_active_sandbox(
        db,
        circular_id=circular_id,
        team_id=team_id,
    )
    recorded, duplicates = await usage_ingestion_service.ingest_ai_usage_events(
        db,
        circular_id=circular_id,
        team_id=team_id,
        events=payload.events,
    )
    return SandboxUsageIngestResponse(
        circular_id=circular_id,
        recorded_count=recorded,
        duplicate_count=duplicates,
    )
