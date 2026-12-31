import logging
from collections import defaultdict
from datetime import UTC, datetime
from typing import Any, Optional

from sqlalchemy import delete as sa_delete
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from app.core.errors import ConflictError, ErrorCode
from app.core.security import fetch_clerk_team_profile, fetch_clerk_user_profile
from app.infrastructure.providers import github as github_provider
from app.infrastructure.storage import operations as storage_ops
from app.infrastructure.storage.enums import StorageScope
from app.models.a2a import A2AContext
from app.models.circular import CircularRepository, RegulatoryCircular
from app.models.file import StoredFile
from app.models.github import GitHubInstallation
from app.models.team import Team
from app.models.user import User
from app.services import (
    a2a_context_service,
    usage_ingestion_service,
    usage_reporting_service,
)

logger = logging.getLogger(__name__)


def _extract_clerk_webhook_profile(data: dict[str, Any]) -> dict[str, Optional[str]]:
    email: Optional[str] = None
    email_addresses = data.get("email_addresses") or []
    primary_id = data.get("primary_email_address_id")
    if isinstance(email_addresses, list):
        for entry in email_addresses:
            if not isinstance(entry, dict):
                continue
            addr = entry.get("email_address")
            if primary_id and entry.get("id") == primary_id and addr:
                email = str(addr)
                break
            if email is None and addr:
                email = str(addr)

    first_name = data.get("first_name") or ""
    last_name = data.get("last_name") or ""
    full_name = " ".join(part for part in (first_name, last_name) if part).strip()
    display_name = (
        full_name
        or data.get("username")
        or (email.split("@")[0] if email and "@" in email else "User")
    )
    avatar_url = data.get("image_url") or data.get("profile_image_url")
    return {
        "email": email,
        "display_name": display_name,
        "avatar_url": avatar_url,
    }


async def ensure_user_exists(
    db: AsyncSession,
    clerk_user_id: str,
    *,
    claims: Optional[dict[str, Any]] = None,
    fetch_remote: bool = True,
) -> tuple[User, bool]:
    """
    Returns (User, is_new_user). Creates the User row if missing, safely handling
    concurrent creation races via a savepoint.
    """
    result = await db.execute(select(User).where(col(User.id) == clerk_user_id))
    existing = result.scalar_one_or_none()
    if existing is not None:
        return existing, False

    profile: dict[str, Optional[str]] = {}
    if fetch_remote:
        profile = await fetch_clerk_user_profile(clerk_user_id)

    claims = claims or {}
    email = profile.get("email") or claims.get("email")
    name = (
        profile.get("display_name")
        or claims.get("name")
        or (email.split("@")[0] if isinstance(email, str) and "@" in email else "User")
    )
    avatar_url = (
        profile.get("avatar_url") or claims.get("picture") or claims.get("image_url")
    )
    now = datetime.now(UTC)

    new_user = User(
        id=clerk_user_id,
        email=email,
        display_name=name,
        avatar_url=avatar_url,
        created_at=now,
        updated_at=now,
    )
    try:
        async with db.begin_nested():
            db.add(new_user)
            await db.flush()
    except IntegrityError:
        result = await db.execute(select(User).where(col(User.id) == clerk_user_id))
        concurrent_user = result.scalar_one()
        return concurrent_user, False

    await db.refresh(new_user)
    return new_user, True


async def ensure_team_exists(
    db: AsyncSession,
    team_id: str,
    *,
    fetch_remote: bool = True,
) -> tuple[Team, bool]:
    """
    Returns (Team, is_new_team). Creates the Team row if missing (e.g. if Clerk's
    organization.created webhook has not landed yet).
    """
    result = await db.execute(select(Team).where(col(Team.id) == team_id))
    existing = result.scalar_one_or_none()
    if existing is not None:
        return existing, False

    profile: dict[str, Optional[str]] = {}
    if fetch_remote:
        profile = await fetch_clerk_team_profile(team_id)

    now = datetime.now(UTC)
    new_team = Team(
        id=team_id,
        name=profile.get("name") or "Team",
        slug=profile.get("slug"),
        created_at=now,
        updated_at=now,
    )
    try:
        async with db.begin_nested():
            db.add(new_team)
            await db.flush()
    except IntegrityError:
        result = await db.execute(select(Team).where(col(Team.id) == team_id))
        concurrent_team = result.scalar_one()
        return concurrent_team, False

    await db.refresh(new_team)
    return new_team, True


async def ensure_user_and_team_exist(
    db: AsyncSession,
    *,
    user_id: str,
    team_id: str,
) -> None:
    """Safety net ensuring both User and Team exist if Clerk webhooks haven't landed."""
    await ensure_user_exists(db, user_id)
    await ensure_team_exists(db, team_id)


async def upsert_user_from_webhook(db: AsyncSession, data: dict[str, Any]) -> None:
    clerk_user_id = data.get("id")
    if not isinstance(clerk_user_id, str) or not clerk_user_id:
        return

    profile = _extract_clerk_webhook_profile(data)
    now = datetime.now(UTC)

    result = await db.execute(select(User).where(col(User.id) == clerk_user_id))
    user = result.scalar_one_or_none()
    if user is None:
        user = User(
            id=clerk_user_id,
            email=profile["email"],
            display_name=profile["display_name"] or "User",
            avatar_url=profile["avatar_url"],
            created_at=now,
            updated_at=now,
        )
        db.add(user)
    else:
        user.email = profile["email"]
        user.display_name = profile["display_name"] or user.display_name
        user.avatar_url = profile["avatar_url"]
        user.updated_at = now
        db.add(user)

    await db.flush()


async def upsert_team_from_webhook(db: AsyncSession, data: dict[str, Any]) -> None:
    team_id = data.get("id")
    if not isinstance(team_id, str) or not team_id:
        return

    name = str(data.get("name") or "Team")
    slug = data.get("slug")
    now = datetime.now(UTC)

    result = await db.execute(select(Team).where(col(Team.id) == team_id))
    team = result.scalar_one_or_none()
    if team is None:
        team = Team(
            id=team_id,
            name=name,
            slug=slug if isinstance(slug, str) else None,
            created_at=now,
            updated_at=now,
        )
        db.add(team)
    else:
        team.name = name
        team.slug = slug if isinstance(slug, str) else team.slug
        team.updated_at = now
        db.add(team)

    await db.flush()


async def delete_team_from_webhook(db: AsyncSession, team_id: str) -> None:
    """
    Refuses deletion if the team has any outstanding usage bills; otherwise cleans up
    GitHub installations, S3 objects, and cascades deletion of the Team and all usage records.
    """
    team = (
        await db.execute(select(Team).where(col(Team.id) == team_id))
    ).scalar_one_or_none()
    if team is None:
        return

    if await usage_reporting_service.has_outstanding_bills(db, team_id=team_id):
        raise ConflictError(
            "Cannot delete team while outstanding usage bills exist.",
            code=ErrorCode.OUTSTANDING_BILLS_EXIST,
            context={"team_id": team_id},
        )

    installations = list(
        (
            await db.execute(
                select(GitHubInstallation).where(
                    col(GitHubInstallation.team_id) == team_id
                )
            )
        )
        .scalars()
        .all()
    )
    for inst in installations:
        try:
            await github_provider.delete_installation(inst.github_installation_id)
        except Exception:
            logger.exception(
                "Failed to uninstall GitHub installation %s for deleted team %s",
                inst.github_installation_id,
                team_id,
            )

    files = list(
        (await db.execute(select(StoredFile).where(col(StoredFile.team_id) == team_id)))
        .scalars()
        .all()
    )
    keys_by_scope: dict[StorageScope, list[str]] = defaultdict(list)
    for f in files:
        keys_by_scope[f.storage_scope].append(f.object_key)
    for scope, object_keys in keys_by_scope.items():
        try:
            await storage_ops.delete_many(object_keys=object_keys, scope=scope)
        except Exception:
            logger.exception(
                "Failed to delete S3 objects for deleted team %s scope=%s",
                team_id,
                scope,
            )

    # Delete child billing, A2A, & circular records before StoredFile/Team to satisfy strict FKs
    await usage_ingestion_service.delete_team_billing_records(db, team_id=team_id)
    await a2a_context_service.delete_team_a2a_state(db, team_id=team_id)
    await db.execute(
        sa_delete(CircularRepository).where(col(CircularRepository.team_id) == team_id)
    )
    await db.execute(
        sa_delete(RegulatoryCircular).where(col(RegulatoryCircular.team_id) == team_id)
    )
    await db.delete(team)
    await db.flush()


async def handle_clerk_webhook(db: AsyncSession, event: dict[str, Any]) -> str:
    """Processes verified Clerk user and organization (team) lifecycle webhooks."""
    event_type = str(event.get("type") or "")
    data = event.get("data")
    if not isinstance(data, dict):
        return event_type

    if event_type in ("user.created", "user.updated"):
        await upsert_user_from_webhook(db, data)
    elif event_type == "user.deleted":
        clerk_user_id = data.get("id")
        if isinstance(clerk_user_id, str) and clerk_user_id:
            await db.execute(
                sa_delete(A2AContext).where(col(A2AContext.user_id) == clerk_user_id)
            )
            await db.execute(sa_delete(User).where(col(User.id) == clerk_user_id))
    elif event_type in ("organization.created", "organization.updated"):
        await upsert_team_from_webhook(db, data)
    elif event_type == "organization.deleted":
        team_id = data.get("id")
        if isinstance(team_id, str) and team_id:
            await delete_team_from_webhook(db, team_id)

    return event_type
