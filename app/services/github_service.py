import logging
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any
from urllib.parse import quote
from uuid import UUID

from sqlalchemy import delete as sa_delete
from sqlalchemy import update as sa_update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select
from temporalio.service import RPCError, RPCStatusCode

from app.core.config import settings
from app.core.errors import (
    ConflictError,
    ErrorCode,
    Forbidden,
    GitHubInstallationNotFound,
    RepositoryNotFound,
    ValidationFailed,
)
from app.core.security import create_github_install_state, verify_github_install_state
from app.infrastructure.providers import github as github_provider
from app.infrastructure.providers import temporal as temporal_provider
from app.models.circular import (
    CircularRepository,
    CircularRepositoryStatus,
    CircularStatus,
    RegulatoryCircular,
)
from app.models.github import (
    ConnectedRepository,
    ConnectedRepositoryUpdate,
    GitHubInstallation,
    GitHubInstallationCallbackRequest,
)
from app.services import auth_service
from app.workflows.contracts import (
    PrClosedSignal,
    PrReviewFeedbackSignal,
    derive_circular_status_from_prs,
)

logger = logging.getLogger(__name__)


def build_install_url(team_id: str, user_id: str) -> str:
    """Builds the GitHub App installation URL with an HMAC-signed state token."""
    slug = settings.GITHUB_APP_SLUG or "circulex-app"
    state = create_github_install_state(team_id, user_id)
    return (
        f"https://github.com/apps/{slug}/installations/new"
        f"?state={quote(state, safe='')}"
    )


async def connect_installation_from_callback(
    db: AsyncSession,
    *,
    team_id: str,
    user_id: str,
    payload: GitHubInstallationCallbackRequest,
) -> GitHubInstallation:
    """
    Completes a GitHub App installation callback:
    - Dashboard installs verify HMAC-signed `state`.
    - Marketplace installs verify via GitHub App OAuth `code`.
    - Existing team installations allow an authenticated team admin to refresh metadata
      on GitHub update redirects (`setup_action=update`).
    """
    existing = (
        await db.execute(
            select(GitHubInstallation).where(
                col(GitHubInstallation.github_installation_id)
                == payload.github_installation_id
            )
        )
    ).scalar_one_or_none()

    if existing is not None and existing.team_id != team_id:
        raise ConflictError(
            "This GitHub App installation is already connected to another team.",
            code=ErrorCode.GITHUB_INSTALLATION_CONFLICT,
            context={"github_installation_id": payload.github_installation_id},
        )

    if payload.state:
        try:
            verify_github_install_state(
                payload.state,
                expected_team_id=team_id,
                expected_user_id=user_id,
            )
        except ValueError as exc:
            raise ValidationFailed(str(exc), code=ErrorCode.INVALID_REQUEST) from exc
    elif existing is None:
        if not payload.code:
            raise Forbidden(
                "Could not verify ownership of this GitHub App installation."
            )
        accessible_ids = (
            await github_provider.exchange_oauth_code_and_list_installation_ids(
                payload.code
            )
        )
        if payload.github_installation_id not in accessible_ids:
            raise Forbidden(
                "Could not verify ownership of this GitHub App installation."
            )

    remote = await github_provider.get_installation(payload.github_installation_id)
    now = datetime.now(UTC)

    if existing is not None:
        existing.account_login = remote["account_login"]
        existing.account_type = remote["account_type"]
        existing.avatar_url = remote["avatar_url"]
        existing.repository_selection = remote["repository_selection"]
        existing.is_active = remote["is_active"]
        existing.updated_at = now
        db.add(existing)
        await db.flush()
        await sync_installation_repositories(db, installation=existing, user_id=user_id)
        await db.refresh(existing)
        return existing

    def _build_installation() -> GitHubInstallation:
        return GitHubInstallation(
            github_installation_id=remote["github_installation_id"],
            account_login=remote["account_login"],
            account_type=remote["account_type"],
            avatar_url=remote["avatar_url"],
            repository_selection=remote["repository_selection"],
            is_active=remote["is_active"],
            team_id=team_id,
            connected_by_id=user_id,
            created_at=now,
            updated_at=now,
        )

    installation = _build_installation()
    try:
        async with db.begin_nested():
            db.add(installation)
            await db.flush()
    except IntegrityError as exc:
        concurrent = (
            await db.execute(
                select(GitHubInstallation).where(
                    col(GitHubInstallation.github_installation_id)
                    == payload.github_installation_id
                )
            )
        ).scalar_one_or_none()
        if concurrent is not None:
            if concurrent.team_id == team_id:
                await sync_installation_repositories(
                    db, installation=concurrent, user_id=user_id
                )
                return concurrent
            raise ConflictError(
                "This GitHub App installation is already connected.",
                code=ErrorCode.GITHUB_INSTALLATION_CONFLICT,
                context={"github_installation_id": payload.github_installation_id},
            ) from exc

        # User or Team webhook may not have landed yet — ensure both exist and retry
        await auth_service.ensure_user_and_team_exist(
            db, user_id=user_id, team_id=team_id
        )
        installation = _build_installation()
        db.add(installation)
        await db.flush()

    await db.refresh(installation)
    await sync_installation_repositories(db, installation=installation, user_id=user_id)
    return installation


async def sync_installation_repositories(
    db: AsyncSession,
    *,
    installation: GitHubInstallation,
    user_id: str | None = None,
) -> list[ConnectedRepository]:
    """Synchronizes all accessible repositories for a GitHub App installation from GitHub."""
    remote_repos = await github_provider.list_installation_repositories(
        installation.github_installation_id
    )
    existing_repos = list(
        (
            await db.execute(
                select(ConnectedRepository).where(
                    col(ConnectedRepository.installation_id) == installation.id,
                    col(ConnectedRepository.team_id) == installation.team_id,
                )
            )
        )
        .scalars()
        .all()
    )
    existing_by_gh_id = {repo.github_repo_id: repo for repo in existing_repos}
    remote_by_gh_id = {int(repo["github_repo_id"]): repo for repo in remote_repos}
    now = datetime.now(UTC)

    for gh_repo_id, existing in existing_by_gh_id.items():
        if gh_repo_id not in remote_by_gh_id:
            await db.delete(existing)

    actor_id = user_id or installation.connected_by_id
    synced: list[ConnectedRepository] = []
    for gh_repo_id, remote in remote_by_gh_id.items():
        existing = existing_by_gh_id.get(gh_repo_id)
        if existing is not None:
            existing.full_name = str(remote["full_name"])
            existing.private = bool(remote["private"])
            existing.html_url = remote["html_url"]
            existing.updated_at = now
            db.add(existing)
            synced.append(existing)
        else:
            created = ConnectedRepository(
                github_repo_id=gh_repo_id,
                full_name=str(remote["full_name"]),
                default_branch=str(remote["default_branch"]),
                private=bool(remote["private"]),
                html_url=remote["html_url"],
                team_id=installation.team_id,
                installation_id=installation.id,
                connected_by_id=actor_id,
                created_at=now,
                updated_at=now,
            )
            db.add(created)
            synced.append(created)

    await db.flush()
    for repo in synced:
        await db.refresh(repo)
    return synced


async def sync_installation_by_id(
    db: AsyncSession,
    *,
    team_id: str,
    installation_id: UUID,
    user_id: str,
) -> list[ConnectedRepository]:
    """Refreshes installation metadata and repositories from GitHub for a team."""
    installation = (
        await db.execute(
            select(GitHubInstallation).where(
                col(GitHubInstallation.id) == installation_id,
                col(GitHubInstallation.team_id) == team_id,
            )
        )
    ).scalar_one_or_none()
    if installation is None:
        raise GitHubInstallationNotFound(str(installation_id))

    remote = await github_provider.get_installation(installation.github_installation_id)
    installation.account_login = remote["account_login"]
    installation.account_type = remote["account_type"]
    installation.avatar_url = remote["avatar_url"]
    installation.repository_selection = remote["repository_selection"]
    installation.is_active = remote["is_active"]
    installation.updated_at = datetime.now(UTC)
    db.add(installation)
    await db.flush()

    return await sync_installation_repositories(
        db, installation=installation, user_id=user_id
    )


async def update_repository(
    db: AsyncSession,
    *,
    repository_id: UUID,
    team_id: str,
    payload: ConnectedRepositoryUpdate,
) -> ConnectedRepository:
    result = await db.execute(
        select(ConnectedRepository).where(
            col(ConnectedRepository.id) == repository_id,
            col(ConnectedRepository.team_id) == team_id,
        )
    )
    repository = result.scalar_one_or_none()
    if repository is None:
        raise RepositoryNotFound(str(repository_id))

    updates = payload.model_dump(exclude_unset=True)
    if not updates:
        return repository

    for field, value in updates.items():
        setattr(repository, field, value)
    repository.updated_at = datetime.now(UTC)
    db.add(repository)
    await db.flush()
    await db.refresh(repository)
    return repository


async def disconnect_installation(
    db: AsyncSession,
    *,
    team_id: str,
    installation_id: UUID,
) -> None:
    """Uninstalls the GitHub App on GitHub and deletes the local installation record."""
    installation = (
        await db.execute(
            select(GitHubInstallation).where(
                col(GitHubInstallation.id) == installation_id,
                col(GitHubInstallation.team_id) == team_id,
            )
        )
    ).scalar_one_or_none()
    if installation is None:
        raise GitHubInstallationNotFound(str(installation_id))

    await github_provider.delete_installation(installation.github_installation_id)
    await db.delete(installation)
    await db.flush()


async def handle_github_webhook(
    db: AsyncSession,
    *,
    event_name: str,
    event: dict[str, Any],
) -> str:
    """Synchronizes local installation and repository state with GitHub webhooks."""
    action = str(event.get("action") or "")
    installation_data = event.get("installation")
    if not isinstance(installation_data, dict) or "id" not in installation_data:
        return f"{event_name}:{action}" if action else event_name

    github_installation_id = int(installation_data["id"])

    if event_name == "installation":
        if action == "deleted":
            installation = (
                await db.execute(
                    select(GitHubInstallation).where(
                        col(GitHubInstallation.github_installation_id)
                        == github_installation_id
                    )
                )
            ).scalar_one_or_none()
            if installation is not None:
                await db.delete(installation)
                await db.flush()
        elif action in ("suspend", "unsuspend"):
            await db.execute(
                sa_update(GitHubInstallation)
                .where(
                    col(GitHubInstallation.github_installation_id)
                    == github_installation_id
                )
                .values(
                    is_active=(action == "unsuspend"),
                    updated_at=datetime.now(UTC),
                )
            )

    elif event_name == "installation_repositories":
        installation = (
            await db.execute(
                select(GitHubInstallation).where(
                    col(GitHubInstallation.github_installation_id)
                    == github_installation_id
                )
            )
        ).scalar_one_or_none()
        if installation is not None:
            if action == "added":
                await sync_installation_repositories(db, installation=installation)
            elif action == "removed":
                removed = event.get("repositories_removed") or []
                removed_ids = [
                    int(r["id"]) for r in removed if isinstance(r, dict) and "id" in r
                ]
                if removed_ids:
                    await db.execute(
                        sa_delete(ConnectedRepository).where(
                            col(ConnectedRepository.installation_id) == installation.id,
                            col(ConnectedRepository.github_repo_id).in_(removed_ids),
                        )
                    )
            repo_selection = event.get("repository_selection")
            if isinstance(repo_selection, str) and repo_selection:
                installation.repository_selection = repo_selection
                installation.updated_at = datetime.now(UTC)
                db.add(installation)
                await db.flush()

    elif event_name in ("pull_request", "pull_request_review"):
        await _handle_pull_request_webhook(db, event_name=event_name, event=event)

    return f"{event_name}:{action}" if action else event_name


async def _sync_circular_status_after_pr_close(
    db: AsyncSession, circular: RegulatoryCircular
) -> None:
    """Recomputes circular status from DB repository PR states when no workflow is active."""
    if circular.status not in (
        CircularStatus.PR_OPEN,
        CircularStatus.PARTIALLY_MERGED,
        CircularStatus.TIMED_OUT,
    ):
        return

    pr_statuses = list(
        (
            await db.execute(
                select(col(CircularRepository.status)).where(
                    col(CircularRepository.circular_id) == circular.id,
                    col(CircularRepository.pr_number).is_not(None),
                )
            )
        )
        .scalars()
        .all()
    )
    if not pr_statuses:
        return

    new_status = CircularStatus(derive_circular_status_from_prs(pr_statuses))
    if new_status == CircularStatus.PR_OPEN or new_status == circular.status:
        return

    circular.status = new_status
    circular.updated_at = datetime.now(UTC)
    db.add(circular)
    await db.flush()


async def _try_signal_workflow(
    signal_fn: Callable[[str, Any], Awaitable[None]],
    workflow_id: str,
    signal_payload: Any,
    *,
    context: str,
) -> bool:
    """Delivers a Temporal workflow signal, returning False if the workflow already ended."""
    try:
        await signal_fn(workflow_id, signal_payload)
        return True
    except RPCError as exc:
        if exc.status != RPCStatusCode.NOT_FOUND:
            raise
        logger.info(
            "Temporal workflow %s already completed before %s",
            workflow_id,
            context,
        )
        return False


async def _handle_pull_request_webhook(
    db: AsyncSession,
    *,
    event_name: str,
    event: dict[str, Any],
) -> None:
    """Routes GitHub PR merge/close and review feedback webhooks to Temporal."""
    action = str(event.get("action") or "")
    repo_data = event.get("repository")
    pr_data = event.get("pull_request")
    if not isinstance(repo_data, dict) or not isinstance(pr_data, dict):
        return

    github_repo_id = repo_data.get("id")
    repo_full_name = str(repo_data.get("full_name") or "")
    pr_number = pr_data.get("number")
    if github_repo_id is None or pr_number is None:
        return

    link_row = (
        await db.execute(
            select(CircularRepository, RegulatoryCircular)
            .join(
                ConnectedRepository,
                col(CircularRepository.repository_id) == col(ConnectedRepository.id),
            )
            .join(
                RegulatoryCircular,
                col(CircularRepository.circular_id) == col(RegulatoryCircular.id),
            )
            .where(
                col(ConnectedRepository.github_repo_id) == int(github_repo_id),
                col(CircularRepository.pr_number) == int(pr_number),
            )
        )
    ).first()
    if link_row is None:
        return

    link, circular = link_row
    workflow_id = circular.temporal_workflow_id

    if event_name == "pull_request" and action == "closed":
        merged = bool(pr_data.get("merged", False))
        link.status = (
            CircularRepositoryStatus.MERGED
            if merged
            else CircularRepositoryStatus.CLOSED
        )
        link.updated_at = datetime.now(UTC)
        db.add(link)
        await db.flush()
        signaled = bool(
            workflow_id
            and await _try_signal_workflow(
                temporal_provider.signal_pr_closed,
                workflow_id,
                PrClosedSignal(
                    repository_full_name=repo_full_name,
                    pr_number=int(pr_number),
                    merged=merged,
                ),
                context=f"PR close {repo_full_name}#{pr_number}",
            )
        )
        if not signaled:
            await _sync_circular_status_after_pr_close(db, circular)

    elif event_name == "pull_request_review" and action == "submitted":
        review = event.get("review")
        if not isinstance(review, dict):
            return
        state = str(review.get("state") or "").lower()
        body = str(review.get("body") or "").strip()
        reviewer = str((review.get("user") or {}).get("login") or "reviewer")
        if workflow_id and state in ("changes_requested", "commented") and body:
            await _try_signal_workflow(
                temporal_provider.signal_pr_review_feedback,
                workflow_id,
                PrReviewFeedbackSignal(
                    repository_full_name=repo_full_name,
                    pr_number=int(pr_number),
                    reviewer=reviewer,
                    state=state,
                    body=body,
                ),
                context=f"PR review {repo_full_name}#{pr_number}",
            )
