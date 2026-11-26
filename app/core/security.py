import base64
import hashlib
import hmac
import json
import logging
import time
from typing import Any, Dict, Mapping, Optional

from clerk_backend_api import Clerk
from clerk_backend_api.security import VerifyTokenOptions, verify_token_async
from clerk_backend_api.security.types import TokenVerificationError
from svix.webhooks import Webhook, WebhookVerificationError

from app.core.config import settings

logger = logging.getLogger(__name__)

_clerk_client: Optional[Clerk] = None


def get_clerk_client() -> Optional[Clerk]:
    """Returns a cached Clerk Backend API client when CLERK_SECRET_KEY is set."""
    global _clerk_client
    if _clerk_client is not None:
        return _clerk_client
    if settings.CLERK_SECRET_KEY:
        _clerk_client = Clerk(bearer_auth=settings.CLERK_SECRET_KEY)
    return _clerk_client


def _decode_unverified_jwt_payload(token: str) -> Dict[str, Any]:
    parts = token.split(".")
    if len(parts) != 3:
        raise ValueError("Invalid JWT structure.")
    payload_b64 = parts[1] + "=" * (-len(parts[1]) % 4)
    decoded = base64.urlsafe_b64decode(payload_b64.encode("utf-8"))
    data = json.loads(decoded.decode("utf-8"))
    if not isinstance(data, dict):
        raise ValueError("Invalid JWT payload.")
    return data


async def verify_clerk_token(token: str) -> Dict[str, Any]:
    """
    Verifies a Clerk session JWT using clerk-backend-api and returns claims.
    Supports mock tokens for automated tests with prefix 'mock-token-'.
    """
    if token.startswith("mock-token-"):
        raw = token.replace("mock-token-", "", 1)
        parts = raw.split("|")
        uid = parts[0]
        team_id = parts[1] if len(parts) > 1 else "org_default_team"
        team_role = parts[2] if len(parts) > 2 else "org:admin"
        claims: Dict[str, Any] = {
            "sub": uid,
            "email": f"{uid}@example.com",
            "name": f"User {uid[:8]}",
        }
        if team_id:
            claims["org_id"] = team_id
            claims["org_role"] = team_role
        return claims

    if settings.CLERK_SECRET_KEY or settings.CLERK_JWT_KEY:
        options = VerifyTokenOptions(
            secret_key=settings.CLERK_SECRET_KEY or None,
            jwt_key=settings.CLERK_JWT_KEY or None,
            authorized_parties=settings.CLERK_AUTHORIZED_PARTIES or None,
        )
        try:
            return await verify_token_async(token, options)
        except TokenVerificationError as exc:
            logger.warning("Clerk token verification failed: %s", exc.reason)
            raise ValueError(f"Invalid authentication token: {exc.reason}") from exc
        except Exception as exc:
            logger.error("Clerk token verification error: %s", exc)
            raise ValueError(f"Invalid authentication token: {exc}") from exc

    if settings.ENV in ("development", "test"):
        try:
            return _decode_unverified_jwt_payload(token)
        except Exception:
            dev_uid = f"dev-user-{hashlib.sha256(token.encode()).hexdigest()[:12]}"
            return {
                "sub": dev_uid,
                "email": f"{dev_uid}@example.com",
                "name": "Dev User",
            }

    raise ValueError("Clerk authentication is not configured.")


async def fetch_clerk_user_profile(clerk_user_id: str) -> Dict[str, Optional[str]]:
    """
    Fetches user profile details (email, display_name, avatar_url) from Clerk
    Backend API on first login when session JWT claims omit profile fields.
    """
    clerk = get_clerk_client()
    if clerk is None or clerk_user_id.startswith("dev-user-"):
        return {}

    try:
        clerk_user = await clerk.users.get_async(user_id=clerk_user_id)
    except Exception as exc:
        logger.warning("Failed to fetch Clerk user %s: %s", clerk_user_id, exc)
        return {}

    email: Optional[str] = None
    if clerk_user.email_addresses:
        primary_id = clerk_user.primary_email_address_id
        for addr in clerk_user.email_addresses:
            if primary_id and addr.id == primary_id:
                email = addr.email_address
                break
        if email is None:
            email = clerk_user.email_addresses[0].email_address

    name_parts = [p for p in (clerk_user.first_name, clerk_user.last_name) if p]
    display_name = " ".join(name_parts) or clerk_user.username

    return {
        "email": email,
        "display_name": display_name,
        "avatar_url": clerk_user.image_url,
    }


async def fetch_clerk_team_profile(team_id: str) -> Dict[str, Optional[str]]:
    """Fetches team (Clerk Organization) name and slug from Clerk Backend API."""
    clerk = get_clerk_client()
    if clerk is None or team_id.startswith("dev-team-"):
        return {}

    try:
        org = await clerk.organizations.get_async(organization_id=team_id)
    except Exception as exc:
        logger.warning("Failed to fetch Clerk organization %s: %s", team_id, exc)
        return {}

    return {
        "name": org.name,
        "slug": org.slug,
    }


def verify_clerk_webhook(payload: bytes, headers: Mapping[str, str]) -> Dict[str, Any]:
    """
    Verifies a Svix-signed Clerk webhook request and returns the parsed JSON event.
    Raises RuntimeError if signing secret is unconfigured, ValueError on invalid signature.
    """
    secret = settings.CLERK_WEBHOOK_SIGNING_SECRET
    if not secret:
        raise RuntimeError("Clerk webhook signing secret is not configured.")

    svix_headers = {
        k.lower(): v
        for k, v in headers.items()
        if k.lower() in ("svix-id", "svix-timestamp", "svix-signature")
    }
    try:
        Webhook(secret).verify(payload, svix_headers)
    except WebhookVerificationError as exc:
        raise ValueError(f"Invalid webhook signature: {exc}") from exc

    data = json.loads(payload.decode("utf-8"))
    if not isinstance(data, dict):
        raise ValueError("Invalid webhook payload.")
    return data


def _get_github_state_secret() -> bytes:
    secret = settings.GITHUB_STATE_SECRET or settings.GITHUB_WEBHOOK_SECRET
    if secret:
        return secret.encode("utf-8")
    if settings.ENV in ("development", "local", "test"):
        return b"circulex-dev-github-state-secret"
    raise RuntimeError("GITHUB_STATE_SECRET is not configured.")


def create_github_install_state(
    team_id: str,
    user_id: str,
    ttl_seconds: int = 900,
) -> str:
    """Creates an HMAC-signed, expiring state token for GitHub App installation."""
    payload = {
        "team_id": team_id,
        "user_id": user_id,
        "exp": int(time.time()) + ttl_seconds,
    }
    raw = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    payload_b64 = base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")
    sig = hmac.new(
        _get_github_state_secret(), payload_b64.encode("ascii"), hashlib.sha256
    ).hexdigest()
    return f"{payload_b64}.{sig}"


def verify_github_install_state(
    state: str,
    *,
    expected_team_id: str,
    expected_user_id: str,
) -> None:
    """Verifies HMAC signature, expiry, team, and user on GitHub install state."""
    parts = state.split(".", 1)
    if len(parts) != 2:
        raise ValueError("Invalid GitHub install state format.")

    payload_b64, sig = parts
    expected_sig = hmac.new(
        _get_github_state_secret(), payload_b64.encode("ascii"), hashlib.sha256
    ).hexdigest()
    if not hmac.compare_digest(sig, expected_sig):
        raise ValueError("Invalid GitHub install state signature.")

    padded = payload_b64 + "=" * (-len(payload_b64) % 4)
    try:
        data = json.loads(
            base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8")
        )
    except Exception as exc:
        raise ValueError("Malformed GitHub install state.") from exc

    if not isinstance(data, dict):
        raise ValueError("Invalid GitHub install state payload.")
    if int(data.get("exp", 0)) < int(time.time()):
        raise ValueError("GitHub install state has expired.")
    if (
        data.get("team_id") != expected_team_id
        or data.get("user_id") != expected_user_id
    ):
        raise ValueError("GitHub install state does not match team or user.")


def verify_github_webhook(
    payload: bytes, signature_header: Optional[str]
) -> Dict[str, Any]:
    """
    Verifies GitHub's X-Hub-Signature-256 HMAC-SHA256 webhook signature and
    returns the parsed JSON payload.
    """
    secret = settings.GITHUB_WEBHOOK_SECRET
    if not secret:
        raise RuntimeError("GITHUB_WEBHOOK_SECRET is not configured.")

    if not signature_header or not signature_header.startswith("sha256="):
        raise ValueError("Missing or invalid X-Hub-Signature-256 header.")

    expected_sig = (
        "sha256="
        + hmac.new(secret.encode("utf-8"), payload, hashlib.sha256).hexdigest()
    )
    if not hmac.compare_digest(signature_header, expected_sig):
        raise ValueError("Invalid GitHub webhook signature.")

    data = json.loads(payload.decode("utf-8"))
    if not isinstance(data, dict):
        raise ValueError("Invalid GitHub webhook payload.")
    return data


def verify_cleanup_webhook(authorization: Optional[str]) -> None:
    """Verifies a Bearer-authenticated scheduled cleanup webhook request."""
    secret = settings.CLEANUP_WEBHOOK_SECRET
    if not secret:
        raise RuntimeError("Cleanup webhook secret is not configured.")

    if not authorization or not authorization.startswith("Bearer "):
        raise ValueError("Missing or invalid cleanup webhook authorization.")

    token = authorization.removeprefix("Bearer ").strip()
    if not token or not hmac.compare_digest(token, secret):
        raise ValueError("Invalid cleanup webhook authorization.")
