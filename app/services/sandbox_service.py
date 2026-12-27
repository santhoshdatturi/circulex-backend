import asyncio
import logging
from collections import defaultdict
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import func
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from app.core.config import settings
from app.core.errors import (
    DependencyUnavailable,
    ErrorCode,
    Forbidden,
    SandboxNotFound,
)
from app.core.pricing import ensure_pricing_fresh, get_ebs_hourly_rate
from app.core.security import create_sandbox_jwt
from app.infrastructure.providers import github as github_provider
from app.infrastructure.providers import temporal as temporal_provider
from app.infrastructure.providers.mcp import McpAuthError, McpConnectionError
from app.models.circular import CircularRepository, CircularStatus, RegulatoryCircular
from app.models.github import ConnectedRepository, GitHubInstallation
from app.models.mcp import McpServer
from app.models.sandbox import (
    SandboxInstance,
    SandboxMcpServerItem,
    SandboxStatus,
    ScopedGitHubTokenItem,
)
from app.services import mcp_service
from app.workflows.contracts import CircularWorkflowInput, TargetRepositorySpec

logger = logging.getLogger(__name__)

_INACTIVE_SANDBOX_STATUSES = (
    SandboxStatus.TERMINATING,
    SandboxStatus.TERMINATED,
    SandboxStatus.FAILED,
)


async def load_target_repositories(
    db: AsyncSession,
    *,
    team_id: str,
    repository_ids: list[UUID],
) -> list[TargetRepositorySpec]:
    if not repository_ids:
        return []

    rows = (
        await db.execute(
            select(ConnectedRepository, GitHubInstallation)
            .join(
                GitHubInstallation,
                col(ConnectedRepository.installation_id) == col(GitHubInstallation.id),
            )
            .where(
                col(ConnectedRepository.team_id) == team_id,
                col(ConnectedRepository.id).in_(repository_ids),
            )
        )
    ).all()

    by_id = {repo.id: (repo, inst) for repo, inst in rows}
    specs: list[TargetRepositorySpec] = []
    for repo_id in repository_ids:
        pair = by_id.get(repo_id)
        if pair is None:
            continue
        repo, inst = pair
        specs.append(
            TargetRepositorySpec(
                repository_id=str(repo.id),
                github_repo_id=repo.github_repo_id,
                full_name=repo.full_name,
                default_branch=repo.default_branch,
                github_installation_id=inst.github_installation_id,
            )
        )
    return specs


async def start_circular_sandbox(
    db: AsyncSession,
    *,
    circular: RegulatoryCircular,
    s3_object_key: str,
    repository_ids: list[UUID] | None = None,
    target_repositories: list[TargetRepositorySpec] | None = None,
) -> SandboxInstance:
    """Creates a new SandboxInstance attempt and starts the Temporal EC2 lifecycle workflow."""
    task_queue = f"sandbox-{circular.id}"
    max_attempt = (
        await db.execute(
            select(func.max(SandboxInstance.attempt_number)).where(
                col(SandboxInstance.billing_circular_id) == circular.id,
                col(SandboxInstance.team_id) == circular.team_id,
            )
        )
    ).scalar_one()
    next_attempt = int(max_attempt or 0) + 1

    await ensure_pricing_fresh(db)
    ebs_gb = settings.EC2_SANDBOX_EBS_VOLUME_GB
    ebs_type = settings.EC2_SANDBOX_EBS_VOLUME_TYPE
    sandbox = SandboxInstance(
        team_id=circular.team_id,
        circular_id=circular.id,
        billing_circular_id=circular.id,
        circular_title=circular.title,
        attempt_number=next_attempt,
        instance_type=settings.EC2_SANDBOX_INSTANCE_TYPE,
        ami_id=settings.EC2_SANDBOX_AMI_ID or None,
        region=settings.AWS_REGION,
        ebs_volume_gb=ebs_gb,
        ebs_volume_type=ebs_type,
        ebs_hourly_rate_usd=get_ebs_hourly_rate(
            volume_gb=ebs_gb,
            volume_type=ebs_type,
            region=settings.AWS_REGION,
        ),
        temporal_task_queue=task_queue,
        status=SandboxStatus.PROVISIONING,
    )
    db.add(sandbox)
    await db.flush()

    target_repos = (
        target_repositories
        if target_repositories is not None
        else await load_target_repositories(
            db, team_id=circular.team_id, repository_ids=repository_ids or []
        )
    )
    sandbox_api_jwt = create_sandbox_jwt(
        str(circular.id),
        circular.team_id,
        ttl_seconds=(settings.TEMPORAL_PR_REVIEW_TIMEOUT_DAYS + 1) * 86400,
    )

    workflow_input = CircularWorkflowInput(
        circular_id=str(circular.id),
        team_id=circular.team_id,
        s3_object_key=s3_object_key,
        sandbox_task_queue=task_queue,
        sandbox_api_jwt=sandbox_api_jwt,
        repositories=target_repos,
        circular_title=circular.title,
        regulator=circular.regulator,
        reference_number=circular.reference_number,
        instance_type=sandbox.instance_type,
        stop_on_pr_wait=settings.EC2_SANDBOX_STOP_ON_PR_WAIT,
        boot_timeout_seconds=settings.TEMPORAL_SANDBOX_BOOT_TIMEOUT_SECONDS,
        pr_review_timeout_days=settings.TEMPORAL_PR_REVIEW_TIMEOUT_DAYS,
        sandbox_retention_seconds=settings.TEMPORAL_SANDBOX_RETENTION_SECONDS,
    )

    try:
        workflow_id = await temporal_provider.start_circular_workflow(workflow_input)
    except Exception as exc:
        logger.exception(
            "Failed to start Temporal workflow for circular_id=%s", circular.id
        )
        raise DependencyUnavailable(
            "Workflow orchestration service is temporarily unavailable.",
            code=ErrorCode.WORKFLOW_UNAVAILABLE,
        ) from exc

    circular.temporal_workflow_id = workflow_id
    circular.status = CircularStatus.QUEUED
    circular.updated_at = datetime.now(UTC)
    db.add(circular)
    await db.flush()
    await db.refresh(sandbox)
    return sandbox


async def require_active_sandbox(
    db: AsyncSession,
    *,
    circular_id: UUID,
    team_id: str,
) -> SandboxInstance:
    sandbox = await get_sandbox_by_circular(
        db, circular_id=circular_id, team_id=team_id
    )
    if sandbox.circular_id is None or sandbox.status in _INACTIVE_SANDBOX_STATUSES:
        raise Forbidden("Sandbox is no longer active.")
    return sandbox


async def mint_github_tokens_for_sandbox(
    db: AsyncSession,
    *,
    circular_id: UUID,
    team_id: str,
) -> list[ScopedGitHubTokenItem]:
    """
    Mints short-lived (1-hour), repository-scoped GitHub installation tokens
    for an active sandbox's target repositories.
    """
    await require_active_sandbox(db, circular_id=circular_id, team_id=team_id)

    rows = (
        await db.execute(
            select(ConnectedRepository, GitHubInstallation)
            .join(
                CircularRepository,
                col(CircularRepository.repository_id) == col(ConnectedRepository.id),
            )
            .join(
                GitHubInstallation,
                col(ConnectedRepository.installation_id) == col(GitHubInstallation.id),
            )
            .where(
                col(CircularRepository.circular_id) == circular_id,
                col(CircularRepository.team_id) == team_id,
            )
        )
    ).all()

    repos_by_installation: dict[int, list[ConnectedRepository]] = defaultdict(list)
    for repo, inst in rows:
        if inst.is_active:
            repos_by_installation[inst.github_installation_id].append(repo)

    installations = list(repos_by_installation.items())
    if not installations:
        return []

    minted_tokens = await asyncio.gather(
        *(
            github_provider.create_scoped_installation_access_token(
                gh_installation_id,
                repository_ids=[r.github_repo_id for r in repos],
            )
            for gh_installation_id, repos in installations
        )
    )
    return [
        ScopedGitHubTokenItem(
            github_installation_id=gh_installation_id,
            token=minted["token"],
            expires_at=minted["expires_at"],
            repositories=[r.full_name for r in repos],
        )
        for (gh_installation_id, repos), minted in zip(
            installations, minted_tokens, strict=True
        )
    ]


async def get_mcp_servers_for_sandbox(
    db: AsyncSession,
    *,
    circular_id: UUID,
    team_id: str,
) -> list[SandboxMcpServerItem]:
    """
    Loads all active MCP servers for the sandbox's team and resolves their
    outbound authentication headers on demand.
    """
    await require_active_sandbox(db, circular_id=circular_id, team_id=team_id)

    servers = (
        (
            await db.execute(
                select(McpServer)
                .where(
                    col(McpServer.team_id) == team_id,
                    col(McpServer.is_active).is_(True),
                )
                .order_by(col(McpServer.name).asc())
            )
        )
        .scalars()
        .all()
    )
    if not servers:
        return []

    results = await asyncio.gather(
        *(mcp_service.resolve_server_auth_headers(server) for server in servers),
        return_exceptions=True,
    )
    items: list[SandboxMcpServerItem] = []
    for server, result in zip(servers, results, strict=True):
        if isinstance(result, (McpAuthError, McpConnectionError, ValueError)):
            logger.warning(
                "Skipping MCP server id=%s name=%s for circular_id=%s due to %s",
                server.id,
                server.name,
                circular_id,
                type(result).__name__,
            )
            continue
        if isinstance(result, BaseException):
            raise result
        items.append(
            SandboxMcpServerItem(
                id=server.id,
                name=server.name,
                url=server.url,
                transport=server.transport,
                headers=result,
            )
        )
    return items


async def get_sandbox_by_circular(
    db: AsyncSession,
    *,
    circular_id: UUID,
    team_id: str,
) -> SandboxInstance:
    sandbox = (
        (
            await db.execute(
                select(SandboxInstance)
                .where(
                    col(SandboxInstance.billing_circular_id) == circular_id,
                    col(SandboxInstance.team_id) == team_id,
                )
                .order_by(
                    col(SandboxInstance.attempt_number).desc(),
                    col(SandboxInstance.created_at).desc(),
                )
            )
        )
        .scalars()
        .first()
    )
    if sandbox is None:
        raise SandboxNotFound(str(circular_id))
    return sandbox
