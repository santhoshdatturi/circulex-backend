from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, status
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from app.api.dependencies import (
    get_current_team_id,
    get_current_user_id,
    require_team_admin,
)
from app.infrastructure.database import get_db_session
from app.models.github import (
    ConnectedRepository,
    ConnectedRepositoryUpdate,
    GitHubInstallation,
    GitHubInstallationCallbackRequest,
    GitHubInstallUrlResponse,
)
from app.services import github_service

router = APIRouter(
    prefix="/github",
    tags=["GitHub App"],
)


@router.get("/install-url", response_model=GitHubInstallUrlResponse)
async def get_github_install_url(
    user_id: Annotated[str, Depends(get_current_user_id)],
    team_id: Annotated[str, Depends(require_team_admin)],
) -> GitHubInstallUrlResponse:
    """Returns the Circulex GitHub App installation URL with a signed state token."""
    return GitHubInstallUrlResponse(
        install_url=github_service.build_install_url(team_id, user_id)
    )


@router.post("/installations/callback", response_model=GitHubInstallation)
async def github_installation_callback(
    payload: GitHubInstallationCallbackRequest,
    user_id: Annotated[str, Depends(get_current_user_id)],
    team_id: Annotated[str, Depends(require_team_admin)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> GitHubInstallation:
    """
    Completes the GitHub App installation callback (dashboard or Marketplace),
    fetches installation details from GitHub, and upserts the local record.
    """
    return await github_service.connect_installation_from_callback(
        db,
        team_id=team_id,
        user_id=user_id,
        payload=payload,
    )


@router.get("/installations", response_model=list[GitHubInstallation])
async def list_github_installations(
    team_id: Annotated[str, Depends(get_current_team_id)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> list[GitHubInstallation]:
    stmt = (
        select(GitHubInstallation)
        .where(col(GitHubInstallation.team_id) == team_id)
        .order_by(col(GitHubInstallation.created_at).desc())
    )
    return list((await db.execute(stmt)).scalars().all())


@router.post(
    "/installations/{installation_id}/sync",
    response_model=list[ConnectedRepository],
)
async def sync_installation_repositories(
    installation_id: UUID,
    user_id: Annotated[str, Depends(get_current_user_id)],
    team_id: Annotated[str, Depends(require_team_admin)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> list[ConnectedRepository]:
    """Re-synchronizes accessible repositories for a linked GitHub App installation."""
    return await github_service.sync_installation_by_id(
        db,
        team_id=team_id,
        installation_id=installation_id,
        user_id=user_id,
    )


@router.delete(
    "/installations/{installation_id}",
    status_code=status.HTTP_204_NO_CONTENT,
)
async def disconnect_github_installation(
    installation_id: UUID,
    team_id: Annotated[str, Depends(require_team_admin)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> None:
    """Uninstalls the GitHub App on GitHub and removes the installation record."""
    await github_service.disconnect_installation(
        db,
        team_id=team_id,
        installation_id=installation_id,
    )


@router.get("/repositories", response_model=list[ConnectedRepository])
async def list_connected_repositories(
    team_id: Annotated[str, Depends(get_current_team_id)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> list[ConnectedRepository]:
    stmt = (
        select(ConnectedRepository)
        .where(col(ConnectedRepository.team_id) == team_id)
        .order_by(col(ConnectedRepository.created_at).desc())
    )
    return list((await db.execute(stmt)).scalars().all())


@router.patch(
    "/repositories/{repository_id}",
    response_model=ConnectedRepository,
)
async def update_connected_repository(
    repository_id: UUID,
    payload: ConnectedRepositoryUpdate,
    team_id: Annotated[str, Depends(require_team_admin)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> ConnectedRepository:
    return await github_service.update_repository(
        db,
        repository_id=repository_id,
        team_id=team_id,
        payload=payload,
    )
