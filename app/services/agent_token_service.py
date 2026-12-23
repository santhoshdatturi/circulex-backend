from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from app.core.constants import TeamRole
from app.core.errors import AgentTokenNotFound, Forbidden
from app.core.security import create_a2a_agent_jwt
from app.models.agent_token import AgentToken, AgentTokenCreateRequest
from app.services import auth_service


async def list_agent_tokens(
    db: AsyncSession,
    *,
    user_id: str,
    team_id: str,
    team_role: TeamRole,
) -> list[AgentToken]:
    """Lists A2A agent tokens for a team (admins see all; others see only their own)."""
    stmt = select(AgentToken).where(col(AgentToken.team_id) == team_id)
    if team_role != TeamRole.ADMIN:
        stmt = stmt.where(col(AgentToken.created_by_id) == user_id)
    stmt = stmt.order_by(col(AgentToken.created_at).desc())
    return list((await db.execute(stmt)).scalars().all())


async def create_agent_token(
    db: AsyncSession,
    *,
    user_id: str,
    team_id: str,
    team_role: TeamRole,
    payload: AgentTokenCreateRequest,
) -> tuple[AgentToken, str]:
    """Mints an A2A Agent Bearer JWT for the caller's team (admins may choose a target role)."""
    target_role = payload.role or team_role
    if target_role != team_role and team_role != TeamRole.ADMIN:
        raise Forbidden("Only team admins can create tokens for another role.")

    token_id = uuid4()
    now = datetime.now(UTC)
    expires_at = now + timedelta(seconds=payload.expires_in_seconds)

    access_token = create_a2a_agent_jwt(
        token_id=str(token_id),
        user_id=user_id,
        team_id=team_id,
        team_role=str(target_role),
        ttl_seconds=payload.expires_in_seconds,
    )
    token_preview = f"{access_token[:10]}...{access_token[-4:]}"

    def _build_record() -> AgentToken:
        return AgentToken(
            id=token_id,
            team_id=team_id,
            created_by_id=user_id,
            name=payload.name,
            role=target_role,
            token_preview=token_preview,
            expires_at=expires_at,
            created_at=now,
        )

    record = _build_record()
    try:
        async with db.begin_nested():
            db.add(record)
            await db.flush()
    except IntegrityError:
        await auth_service.ensure_user_and_team_exist(
            db, user_id=user_id, team_id=team_id
        )
        record = _build_record()
        db.add(record)
        await db.flush()

    await db.refresh(record)
    return record, access_token


async def revoke_agent_token(
    db: AsyncSession,
    *,
    token_id: UUID,
    user_id: str,
    team_id: str,
    team_role: TeamRole,
) -> AgentToken:
    """Revokes a team agent token (creators can revoke own; admins can revoke any)."""
    stmt = select(AgentToken).where(
        col(AgentToken.id) == token_id,
        col(AgentToken.team_id) == team_id,
    )
    record = (await db.execute(stmt)).scalar_one_or_none()
    if record is None:
        raise AgentTokenNotFound(str(token_id))
    if team_role != TeamRole.ADMIN and record.created_by_id != user_id:
        raise Forbidden("You can only revoke agent tokens you created.")

    if record.revoked_at is None:
        record.revoked_at = datetime.now(UTC)
        await db.flush()
        await db.refresh(record)
    return record
