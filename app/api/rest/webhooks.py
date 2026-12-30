from typing import Annotated

from fastapi import APIRouter, Depends, Header, Query, Request
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import DependencyUnavailable, ErrorCode, ValidationFailed
from app.core.security import (
    verify_cleanup_webhook,
    verify_clerk_webhook,
    verify_github_webhook,
)
from app.infrastructure.database import get_db_session
from app.services import (
    a2a_context_service,
    auth_service,
    github_service,
    storage_service,
)

router = APIRouter(prefix="/webhooks", tags=["Webhooks"])


@router.post("/clerk")
async def clerk_webhook(
    request: Request,
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> dict[str, str]:
    """Receives and verifies Svix-signed Clerk user lifecycle webhooks."""
    payload = await request.body()
    try:
        event = verify_clerk_webhook(payload, request.headers)
    except RuntimeError as exc:
        raise DependencyUnavailable(
            "Webhook service is temporarily unavailable.",
            context={"reason": str(exc)},
        ) from exc
    except ValueError as exc:
        raise ValidationFailed(
            "Invalid webhook request.",
            code=ErrorCode.INVALID_REQUEST,
            context={"reason": str(exc)},
        ) from exc

    event_type = await auth_service.handle_clerk_webhook(db, event)
    return {"status": "ok", "event_type": event_type}


@router.post("/github")
async def github_webhook(
    request: Request,
    db: Annotated[AsyncSession, Depends(get_db_session)],
    x_github_event: Annotated[str | None, Header()] = None,
    x_hub_signature_256: Annotated[str | None, Header()] = None,
) -> dict[str, str]:
    """Receives and verifies HMAC-SHA256-signed GitHub App webhooks."""
    payload = await request.body()
    try:
        event = verify_github_webhook(payload, x_hub_signature_256)
    except RuntimeError as exc:
        raise DependencyUnavailable(
            "Webhook service is temporarily unavailable.",
            context={"reason": str(exc)},
        ) from exc
    except ValueError as exc:
        raise ValidationFailed(
            "Invalid webhook request.",
            code=ErrorCode.INVALID_REQUEST,
            context={"reason": str(exc)},
        ) from exc

    event_name = x_github_event or "unknown"
    handled = await github_service.handle_github_webhook(
        db, event_name=event_name, event=event
    )
    return {"status": "ok", "event": handled}


def _require_cleanup_auth(authorization: str | None) -> None:
    try:
        verify_cleanup_webhook(authorization)
    except RuntimeError as exc:
        raise DependencyUnavailable(
            "Webhook service is temporarily unavailable.",
            context={"reason": str(exc)},
        ) from exc
    except ValueError as exc:
        raise ValidationFailed(
            "Invalid webhook request.",
            code=ErrorCode.INVALID_REQUEST,
            context={"reason": str(exc)},
        ) from exc


@router.post("/files/cleanup")
async def cleanup_stale_files_webhook(
    db: Annotated[AsyncSession, Depends(get_db_session)],
    authorization: Annotated[str | None, Header()] = None,
) -> dict[str, int | str]:
    """Deletes unconfirmed inactive upload drafts older than the configured TTL (default 1h)."""
    _require_cleanup_auth(authorization)
    summary = await storage_service.cleanup_stale_inactive_files(db)
    return {"status": "ok", **summary}


@router.post("/a2a/cleanup")
async def cleanup_stale_a2a_webhook(
    db: Annotated[AsyncSession, Depends(get_db_session)],
    authorization: Annotated[str | None, Header()] = None,
    retention_days: Annotated[int | None, Query(ge=1, le=3650)] = None,
) -> dict[str, int | str]:
    """Deletes A2A contexts, tasks, versions, and events older than retention_days."""
    _require_cleanup_auth(authorization)
    summary = await a2a_context_service.cleanup_stale_a2a_state(
        db, retention_days=retention_days
    )
    return {"status": "ok", **summary}
