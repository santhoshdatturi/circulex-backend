from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Annotated, Any, Dict, Optional
from uuid import UUID

from fastapi import Depends, Header
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from app.core.constants import TeamRole
from app.core.errors import (
    AuthenticationRequired,
    DependencyUnavailable,
    Forbidden,
    InvalidAuthenticationToken,
)
from app.core.security import (
    is_a2a_agent_jwt,
    verify_a2a_agent_jwt,
    verify_clerk_token,
    verify_pricing_admin,
    verify_sandbox_jwt,
)
from app.core.telemetry import set_span_attributes
from app.models.agent_token import AgentToken

security = HTTPBearer(auto_error=False)


@dataclass(frozen=True, slots=True)
class AuthenticatedCaller:
    """Verified Clerk caller identity, active team, and normalized team role."""

    user_id: str
    team_id: str
    team_role: TeamRole


async def verify_bearer_claims(token: str) -> Dict[str, Any]:
    """Statelessly verifies a raw Clerk Bearer JWT and returns its claims."""
    cleaned = token.strip()
    if not cleaned:
        raise AuthenticationRequired()
    if is_a2a_agent_jwt(cleaned):
        raise InvalidAuthenticationToken(
            "A2A agent tokens cannot be used on REST API endpoints."
        )
    try:
        token_claims = await verify_clerk_token(cleaned)
    except ValueError as exc:
        raise InvalidAuthenticationToken() from exc
    if not token_claims.get("sub"):
        raise InvalidAuthenticationToken()
    set_span_attributes({"circulex.user_id": str(token_claims["sub"])})
    return token_claims


def extract_team_id_from_claims(token_claims: Dict[str, Any]) -> str:
    """Extracts the active Clerk Organization (Team) ID from verified JWT claims."""
    org_claim = token_claims.get("o")
    team_id = token_claims.get("org_id") or (
        org_claim.get("id") if isinstance(org_claim, dict) else None
    )
    if not team_id:
        raise Forbidden("An active team is required to perform this action.")
    resolved_team_id = str(team_id)
    set_span_attributes({"circulex.team_id": resolved_team_id})
    return resolved_team_id


def extract_team_role_from_claims(token_claims: Dict[str, Any]) -> TeamRole:
    """Extracts and normalizes the active team role from Clerk v1 or v2 JWT claims."""
    org_claim = token_claims.get("o")
    raw_role = token_claims.get("org_role") or (
        org_claim.get("rol") if isinstance(org_claim, dict) else None
    )
    if not isinstance(raw_role, str) or not raw_role.strip():
        raise Forbidden("A valid team role is required to perform this action.")

    normalized = raw_role.strip()
    if not normalized.startswith("org:"):
        normalized = f"org:{normalized}"

    try:
        role = TeamRole(normalized)
    except ValueError as exc:
        raise Forbidden(f"Unsupported team role: {raw_role}") from exc
    set_span_attributes({"circulex.team_role": str(role)})
    return role


def _as_utc(dt: datetime) -> datetime:
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt


async def _verify_agent_token_claims(
    raw_token: str,
    *,
    db: AsyncSession,
) -> Dict[str, Any]:
    try:
        claims = verify_a2a_agent_jwt(raw_token)
        token_uuid = UUID(str(claims["jti"]))
    except (ValueError, KeyError) as exc:
        raise InvalidAuthenticationToken("Invalid agent token.") from exc

    team_id = extract_team_id_from_claims(claims)
    record = (
        await db.execute(
            select(AgentToken).where(
                col(AgentToken.id) == token_uuid,
                col(AgentToken.team_id) == team_id,
            )
        )
    ).scalar_one_or_none()
    if record is None or record.revoked_at is not None:
        raise InvalidAuthenticationToken("Agent token has been revoked.")

    now = datetime.now(UTC)
    if _as_utc(record.expires_at) <= now:
        raise InvalidAuthenticationToken("Agent token has expired.")

    record.last_used_at = now
    await db.flush()
    return claims


async def authenticate_authorization_header(
    authorization: str | None,
    *,
    db: AsyncSession,
) -> AuthenticatedCaller:
    """
    Authenticates an `Authorization: Bearer <token>` header for A2A handlers.
    Supports both dashboard-issued Circulex A2A Agent JWTs and Clerk session JWTs.
    """
    if not authorization:
        raise AuthenticationRequired()
    scheme, _, token = authorization.strip().partition(" ")
    if scheme.lower() != "bearer" or not token.strip():
        raise InvalidAuthenticationToken("Authorization header must use Bearer scheme.")

    raw_token = token.strip()
    is_agent_token = is_a2a_agent_jwt(raw_token)
    claims = (
        await _verify_agent_token_claims(raw_token, db=db)
        if is_agent_token
        else await verify_bearer_claims(raw_token)
    )
    user_id = str(claims["sub"])
    team_id = extract_team_id_from_claims(claims)
    team_role = extract_team_role_from_claims(claims)
    set_span_attributes(
        {
            "circulex.user_id": user_id,
            "circulex.team_id": team_id,
            "circulex.team_role": str(team_role),
            "circulex.caller": "a2a_agent_token" if is_agent_token else "clerk_jwt",
        }
    )
    return AuthenticatedCaller(
        user_id=user_id,
        team_id=team_id,
        team_role=team_role,
    )


async def get_token_claims(
    credentials: Annotated[Optional[HTTPAuthorizationCredentials], Depends(security)],
) -> Dict[str, Any]:
    """Statelessly verifies the Clerk Bearer JWT and returns its claims."""
    if not credentials or not credentials.credentials:
        raise AuthenticationRequired()
    return await verify_bearer_claims(credentials.credentials)


async def get_current_user_id(
    token_claims: Annotated[Dict[str, Any], Depends(get_token_claims)],
) -> str:
    """Returns the Clerk user ID (`sub`) directly from the verified JWT without a DB query."""
    return str(token_claims["sub"])


async def get_current_team_id(
    token_claims: Annotated[Dict[str, Any], Depends(get_token_claims)],
) -> str:
    """
    Returns the active Clerk Organization (Team) ID directly from the verified JWT.
    Supports both Clerk v1 (`org_id`) and v2 (`o.id`) session claims.
    """
    return extract_team_id_from_claims(token_claims)


async def get_current_team_role(
    token_claims: Annotated[Dict[str, Any], Depends(get_token_claims)],
) -> TeamRole:
    """Extracts and normalizes the active team role from Clerk v1 or v2 JWT claims."""
    return extract_team_role_from_claims(token_claims)


def require_team_roles(*allowed_roles: TeamRole):
    """Dependency factory enforcing that the caller holds one of the allowed TeamRoles."""

    async def _dependency(
        team_id: Annotated[str, Depends(get_current_team_id)],
        role: Annotated[TeamRole, Depends(get_current_team_role)],
    ) -> str:
        if role not in allowed_roles:
            raise Forbidden("You do not have permission to perform this action.")
        return team_id

    return _dependency


require_team_admin = require_team_roles(TeamRole.ADMIN)
require_team_analyst = require_team_roles(TeamRole.ADMIN, TeamRole.ANALYST)
require_team_reviewer = require_team_roles(TeamRole.ADMIN, TeamRole.REVIEWER)


async def get_sandbox_team_id(
    circular_id: UUID,
    credentials: Annotated[Optional[HTTPAuthorizationCredentials], Depends(security)],
) -> str:
    """Verifies a sandbox Bearer JWT against the path circular_id and returns team_id."""
    if not credentials or not credentials.credentials:
        raise AuthenticationRequired()

    try:
        team_id = verify_sandbox_jwt(
            credentials.credentials,
            expected_circular_id=str(circular_id),
        )
    except ValueError as exc:
        raise InvalidAuthenticationToken(str(exc)) from exc
    set_span_attributes(
        {
            "circulex.team_id": team_id,
            "circulex.circular_id": str(circular_id),
            "circulex.caller": "sandbox",
        }
    )
    return team_id


async def require_pricing_admin(
    authorization: Annotated[Optional[str], Header()] = None,
) -> None:
    """Enforces ops Bearer token authentication via PRICING_ADMIN_SECRET."""
    if not authorization:
        raise AuthenticationRequired()
    try:
        verify_pricing_admin(authorization)
    except RuntimeError as exc:
        raise DependencyUnavailable(str(exc)) from exc
    except ValueError as exc:
        raise InvalidAuthenticationToken(str(exc)) from exc
