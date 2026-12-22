from typing import Annotated, Any, Dict, Optional
from uuid import UUID

from fastapi import Depends, Header
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.core.constants import TeamRole
from app.core.errors import (
    AuthenticationRequired,
    DependencyUnavailable,
    Forbidden,
    InvalidAuthenticationToken,
)
from app.core.security import (
    verify_clerk_token,
    verify_pricing_admin,
    verify_sandbox_jwt,
)
from app.core.telemetry import set_span_attributes

security = HTTPBearer(auto_error=False)


async def get_token_claims(
    credentials: Annotated[Optional[HTTPAuthorizationCredentials], Depends(security)],
) -> Dict[str, Any]:
    """Statelessly verifies the Clerk Bearer JWT and returns its claims."""
    if not credentials or not credentials.credentials:
        raise AuthenticationRequired()

    try:
        token_claims = await verify_clerk_token(credentials.credentials)
    except ValueError as exc:
        raise InvalidAuthenticationToken() from exc

    if not token_claims.get("sub"):
        raise InvalidAuthenticationToken()

    set_span_attributes({"circulex.user_id": str(token_claims["sub"])})
    return token_claims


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
    org_claim = token_claims.get("o")
    team_id = token_claims.get("org_id") or (
        org_claim.get("id") if isinstance(org_claim, dict) else None
    )
    if not team_id:
        raise Forbidden("An active team is required to perform this action.")
    resolved_team_id = str(team_id)
    set_span_attributes({"circulex.team_id": resolved_team_id})
    return resolved_team_id


async def get_current_team_role(
    token_claims: Annotated[Dict[str, Any], Depends(get_token_claims)],
) -> TeamRole:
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
