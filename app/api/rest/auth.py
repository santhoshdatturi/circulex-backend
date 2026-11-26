from typing import Annotated, Any, Dict, Optional

from fastapi import APIRouter, Depends
from fastapi.security import HTTPAuthorizationCredentials
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import get_token_claims, security
from app.infrastructure.database import get_db_session
from app.models.user import SessionResponse, UserRead
from app.services import auth_service

router = APIRouter(prefix="/auth", tags=["Authentication"])


@router.post("/session", response_model=SessionResponse)
async def sync_session(
    token_claims: Annotated[Dict[str, Any], Depends(get_token_claims)],
    credentials: Annotated[Optional[HTTPAuthorizationCredentials], Depends(security)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> SessionResponse:
    """
    Syncs the Clerk user into PostgreSQL on login/sign-up (local/dev fallback)
    and returns the active session record.
    """
    clerk_user_id = str(token_claims["sub"])
    is_mock = bool(credentials and credentials.credentials.startswith("mock-token-"))
    user, is_new_user = await auth_service.ensure_user_exists(
        db,
        clerk_user_id,
        claims=token_claims,
        fetch_remote=not is_mock,
    )
    return SessionResponse(
        user=UserRead.model_validate(user),
        is_new_user=is_new_user,
    )
