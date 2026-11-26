from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, status
from sqlalchemy import delete as sa_delete
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from app.api.dependencies import (
    get_current_team_id,
    get_current_user_id,
    require_team_admin,
)
from app.core.errors import RepositoryNotFound
from app.infrastructure.database import get_db_session
from app.models.github import (
    ConnectedRepository,
    ConnectedRepositoryCreate,
    ConnectedRepositoryRead,
    ConnectedRepositoryUpdate,
    GitHubAvailableRepository,
    GitHubInstallation,
    GitHubInstallationCallbackRequest,
    GitHubInstallationRead,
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


@router.post("/installations/callback", response_model=GitHubInstallationRead)
async def github_installation_callback(
    payload: GitHubInstallationCallbackRequest,
    user_id: Annotated[str, Depends(get_current_user_id)],
    team_id: Annotated[str, Depends(require_team_admin)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> GitHubInstallationRead:
    """
    Completes the GitHub App installation callback (dashboard or Marketplace),
    fetches installation details from GitHub, and upserts the local record.
    """
    installation = await github_service.connect_installation_from_callback(
        db,
        team_id=team_id,
        user_id=user_id,
        payload=payload,
    )
    return GitHubInstallationRead.model_validate(installation)


@router.get("/installations", response_model=list[GitHubInstallationRead])
async def list_github_installations(
    team_id: Annotated[str, Depends(get_current_team_id)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> list[GitHubInstallationRead]:
    stmt = (
        select(GitHubInstallation)
        .where(col(GitHubInstallation.team_id) == team_id)
        .order_by(col(GitHubInstallation.created_at).desc())
    )
    installations = list((await db.execute(stmt)).scalars().all())
    return [GitHubInstallationRead.model_validate(inst) for inst in installations]


@router.get(
    "/installations/{installation_id}/available-repositories",
    response_model=list[GitHubAvailableRepository],
)
async def list_available_repositories(
    installation_id: UUID,
    team_id: Annotated[str, Depends(get_current_team_id)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> list[GitHubAvailableRepository]:
    """Lists live repositories accessible under a linked GitHub App installation."""
    return await github_service.list_available_repositories(
        db,
        team_id=team_id,
        installation_id=installation_id,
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


@router.post(
    "/repositories",
    response_model=ConnectedRepositoryRead,
    status_code=status.HTTP_201_CREATED,
)
async def connect_repository(
    payload: ConnectedRepositoryCreate,
    user_id: Annotated[str, Depends(get_current_user_id)],
    team_id: Annotated[str, Depends(require_team_admin)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> ConnectedRepositoryRead:
    """Connects a repository accessible via a linked GitHub App installation."""
    repository = await github_service.connect_repository(
        db,
        team_id=team_id,
        user_id=user_id,
        payload=payload,
    )
    return ConnectedRepositoryRead.model_validate(repository)


@router.get("/repositories", response_model=list[ConnectedRepositoryRead])
async def list_connected_repositories(
    team_id: Annotated[str, Depends(get_current_team_id)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> list[ConnectedRepositoryRead]:
    stmt = (
        select(ConnectedRepository)
        .where(col(ConnectedRepository.team_id) == team_id)
        .order_by(col(ConnectedRepository.created_at).desc())
    )
    repositories = list((await db.execute(stmt)).scalars().all())
    return [ConnectedRepositoryRead.model_validate(repo) for repo in repositories]


@router.patch(
    "/repositories/{repository_id}",
    response_model=ConnectedRepositoryRead,
)
async def update_connected_repository(
    repository_id: UUID,
    payload: ConnectedRepositoryUpdate,
    team_id: Annotated[str, Depends(require_team_admin)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> ConnectedRepositoryRead:
    repository = await github_service.update_repository(
        db,
        repository_id=repository_id,
        team_id=team_id,
        payload=payload,
    )
    return ConnectedRepositoryRead.model_validate(repository)


@router.delete(
    "/repositories/{repository_id}",
    status_code=status.HTTP_204_NO_CONTENT,
)
async def disconnect_repository(
    repository_id: UUID,
    team_id: Annotated[str, Depends(require_team_admin)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> None:
    stmt = (
        sa_delete(ConnectedRepository)
        .where(
            col(ConnectedRepository.id) == repository_id,
            col(ConnectedRepository.team_id) == team_id,
        )
        .returning(col(ConnectedRepository.id))
    )
    deleted_id = (await db.execute(stmt)).scalar_one_or_none()
    if deleted_id is None:
        raise RepositoryNotFound(str(repository_id))
