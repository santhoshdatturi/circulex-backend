import base64
import hashlib
import hmac
import ipaddress
import json
import logging
import socket
import time
from typing import Any, Dict, Mapping, Optional
from urllib.parse import urlsplit

import jwt
from clerk_backend_api import Clerk
from clerk_backend_api.security import VerifyTokenOptions, verify_token_async
from clerk_backend_api.security.types import TokenVerificationError
from cryptography.fernet import Fernet, InvalidToken, MultiFernet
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


def _verify_bearer_secret(
    authorization: Optional[str], *, secret: str, missing_msg: str, label: str
) -> None:
    if not secret:
        raise RuntimeError(missing_msg)
    if not authorization or not authorization.startswith("Bearer "):
        raise ValueError(f"Missing or invalid {label} authorization.")
    token = authorization.removeprefix("Bearer ").strip()
    if not token or not hmac.compare_digest(token, secret):
        raise ValueError(f"Invalid {label} authorization.")


def verify_cleanup_webhook(authorization: Optional[str]) -> None:
    """Verifies a Bearer-authenticated scheduled cleanup webhook request."""
    _verify_bearer_secret(
        authorization,
        secret=settings.CLEANUP_WEBHOOK_SECRET,
        missing_msg="Cleanup webhook secret is not configured.",
        label="cleanup webhook",
    )


def verify_pricing_admin(authorization: Optional[str]) -> None:
    """Verifies a Bearer-authenticated ops pricing administration request."""
    _verify_bearer_secret(
        authorization,
        secret=settings.PRICING_ADMIN_SECRET.strip(),
        missing_msg="PRICING_ADMIN_SECRET is not configured.",
        label="pricing admin",
    )


_DEV_ENVS = ("development", "local", "test")
_mcp_dev_key_warned = False


def _get_mcp_fernet() -> MultiFernet:
    """Returns a MultiFernet instance built from MCP_ENCRYPTION_KEYS (comma-separated)."""
    global _mcp_dev_key_warned
    raw_keys = [k.strip() for k in settings.MCP_ENCRYPTION_KEYS.split(",") if k.strip()]
    if not raw_keys:
        if settings.ENV in _DEV_ENVS:
            if not _mcp_dev_key_warned:
                logger.warning(
                    "MCP_ENCRYPTION_KEYS is not set; using derived development fallback key."
                )
                _mcp_dev_key_warned = True
            seed = (
                settings.CLERK_SECRET_KEY or "circulex-dev-mcp-encryption-key"
            ).encode("utf-8")
            derived = base64.urlsafe_b64encode(hashlib.sha256(seed).digest())
            return MultiFernet([Fernet(derived)])
        raise RuntimeError("MCP_ENCRYPTION_KEYS is not configured.")

    try:
        fernets = [Fernet(key.encode("utf-8")) for key in raw_keys]
    except Exception as exc:
        raise RuntimeError(
            "MCP_ENCRYPTION_KEYS contains an invalid Fernet key."
        ) from exc
    return MultiFernet(fernets)


def encrypt_mcp_secret_payload(payload: Mapping[str, Any]) -> str:
    """Encrypts sensitive MCP credentials as a UTF-8 Fernet token."""
    fernet = _get_mcp_fernet()
    raw = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    return fernet.encrypt(raw).decode("ascii")


def decrypt_mcp_secret_payload(ciphertext: str) -> Dict[str, Any]:
    """Decrypts stored MCP credentials back into a dictionary."""
    fernet = _get_mcp_fernet()
    try:
        plaintext = fernet.decrypt(ciphertext.encode("ascii"))
        data = json.loads(plaintext.decode("utf-8"))
    except (InvalidToken, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("Stored MCP credentials could not be decrypted.") from exc
    if not isinstance(data, dict):
        raise ValueError("Invalid encrypted MCP credential payload.")
    return data


def _is_disallowed_ip(ip_str: str, *, allow_localhost: bool) -> bool:
    addr = ipaddress.ip_address(ip_str)
    if addr.is_loopback and allow_localhost:
        return False
    return (
        addr.is_private
        or addr.is_loopback
        or addr.is_link_local
        or addr.is_multicast
        or addr.is_reserved
        or addr.is_unspecified
    )


def _resolve_host_ips(hostname: str, port: int) -> list[str]:
    infos = socket.getaddrinfo(hostname, port, type=socket.SOCK_STREAM)
    return list({str(info[4][0]) for info in infos})


def validate_external_http_url(url: str) -> str:
    """
    Validates an external MCP/OAuth URL against SSRF targets.
    Enforces HTTPS outside development/test localhost, rejects embedded credentials,
    and blocks loopback, RFC1918 private, and cloud metadata IPs.
    """
    normalized = url.strip()
    parsed = urlsplit(normalized)
    if parsed.username or parsed.password or parsed.fragment:
        raise ValueError("URL must not contain credentials or fragments.")

    hostname = (parsed.hostname or "").strip().lower()
    if not hostname:
        raise ValueError("URL must include a valid hostname.")

    is_dev_env = settings.ENV in _DEV_ENVS
    is_local_host = hostname in ("localhost", "127.0.0.1", "::1")

    is_allowed_scheme = parsed.scheme == "https" or (
        parsed.scheme == "http" and is_dev_env and is_local_host
    )
    if not is_allowed_scheme:
        raise ValueError("Only HTTPS endpoints are permitted.")

    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    allow_localhost = is_dev_env and is_local_host

    # Direct IP literal check
    try:
        ipaddress.ip_address(hostname)
    except ValueError:
        pass
    else:
        if _is_disallowed_ip(hostname, allow_localhost=allow_localhost):
            raise ValueError("Endpoint IP address is not allowed.")
        return normalized

    if not allow_localhost and (
        hostname == "localhost" or hostname.endswith((".local", ".internal"))
    ):
        raise ValueError("Internal hostnames are not allowed.")

    # Resolve hostname when reachable; avoid breaking offline unit tests when ENV=test
    try:
        resolved_ips = _resolve_host_ips(hostname, port)
    except OSError as exc:
        if settings.ENV == "test":
            return normalized
        raise ValueError("Endpoint hostname could not be resolved.") from exc

    for ip_str in resolved_ips:
        if _is_disallowed_ip(ip_str, allow_localhost=allow_localhost):
            raise ValueError("Endpoint resolves to a restricted network address.")

    return normalized


def _get_sandbox_jwt_secret() -> str:
    secret = settings.SANDBOX_JWT_SECRET.strip()
    if secret:
        return secret
    if settings.ENV in _DEV_ENVS:
        return "circulex-dev-sandbox-jwt-secret"
    raise RuntimeError("SANDBOX_JWT_SECRET is not configured.")


def create_sandbox_jwt(
    circular_id: str,
    team_id: str,
    *,
    ttl_seconds: int = 16 * 86400,
) -> str:
    """Signs an HS256 JWT authorizing an EC2 sandbox to request scoped GitHub tokens."""
    now = int(time.time())
    payload = {
        "sub": circular_id,
        "team_id": team_id,
        "iss": "circulex-backend",
        "aud": "circulex-sandbox",
        "iat": now,
        "exp": now + ttl_seconds,
    }
    return jwt.encode(payload, _get_sandbox_jwt_secret(), algorithm="HS256")


def verify_sandbox_jwt(token: str, *, expected_circular_id: str) -> str:
    """
    Verifies an EC2 sandbox JWT and returns its bound team_id.
    Raises ValueError if invalid, expired, or issued for another circular.
    """
    try:
        claims = jwt.decode(
            token,
            _get_sandbox_jwt_secret(),
            algorithms=["HS256"],
            audience="circulex-sandbox",
            issuer="circulex-backend",
            options={"require": ["sub", "team_id", "exp", "iat"]},
        )
    except jwt.PyJWTError as exc:
        raise ValueError(f"Invalid sandbox token: {exc}") from exc

    sub = claims.get("sub")
    if not isinstance(sub, str) or sub != expected_circular_id:
        raise ValueError("Sandbox token circular mismatch.")

    raw_team_id = claims.get("team_id")
    if not isinstance(raw_team_id, str):
        raise ValueError("Sandbox token missing team_id.")
    team_id = raw_team_id.strip()
    if not team_id:
        raise ValueError("Sandbox token missing team_id.")
    return team_id


def _get_a2a_jwt_secret() -> str:
    secret = settings.A2A_JWT_SECRET.strip() or settings.SANDBOX_JWT_SECRET.strip()
    if secret:
        return secret
    if settings.ENV in _DEV_ENVS:
        return "circulex-dev-a2a-jwt-secret"
    raise RuntimeError("A2A_JWT_SECRET is not configured.")


def create_a2a_agent_jwt(
    *,
    token_id: str,
    user_id: str,
    team_id: str,
    team_role: str,
    ttl_seconds: int,
) -> str:
    """Signs an HS256 JWT for an external A2A client scoped to the creator's team and role."""
    now = int(time.time())
    payload = {
        "sub": user_id,
        "org_id": team_id,
        "org_role": team_role,
        "jti": token_id,
        "iss": "circulex-backend",
        "aud": "circulex-a2a",
        "iat": now,
        "exp": now + ttl_seconds,
    }
    return jwt.encode(payload, _get_a2a_jwt_secret(), algorithm="HS256")


def is_a2a_agent_jwt(token: str) -> bool:
    """Returns True when an unverified JWT carries the Circulex A2A issuer and audience."""
    try:
        unverified = _decode_unverified_jwt_payload(token)
    except Exception:
        return False
    return (
        unverified.get("iss") == "circulex-backend"
        and unverified.get("aud") == "circulex-a2a"
    )


def verify_a2a_agent_jwt(token: str) -> Dict[str, Any]:
    """Verifies a user-minted A2A Agent JWT and returns its claims."""
    try:
        claims = jwt.decode(
            token,
            _get_a2a_jwt_secret(),
            algorithms=["HS256"],
            audience="circulex-a2a",
            issuer="circulex-backend",
            options={"require": ["sub", "org_id", "org_role", "jti", "exp", "iat"]},
        )
    except jwt.PyJWTError as exc:
        raise ValueError(f"Invalid A2A agent token: {exc}") from exc
    return claims
