import time
from functools import lru_cache
from pathlib import Path
from typing import Any, TypedDict

import httpx
import jwt

from app.core.config import normalize_multiline_secret, settings
from app.core.errors import (
    DependencyUnavailable,
    ExternalServiceFailed,
    GitHubInstallationNotFound,
)

GITHUB_API_BASE = "https://api.github.com"
_GITHUB_HEADERS = {
    "Accept": "application/vnd.github+json",
    "X-GitHub-Api-Version": "2022-11-28",
}


@lru_cache(maxsize=4)
def _read_private_key_cached(resolved_path: str, mtime_ns: int) -> str:
    del mtime_ns
    return Path(resolved_path).read_text(encoding="utf-8").strip()


def _load_github_private_key() -> str:
    inline_key = normalize_multiline_secret(settings.GITHUB_APP_PRIVATE_KEY)
    if inline_key:
        return inline_key

    key_path = settings.resolve_github_private_key_path()
    if key_path is None:
        return ""
    if not key_path.is_file():
        raise DependencyUnavailable(
            "GitHub integration is temporarily unavailable.",
            context={"reason": "github_app_private_key_missing"},
        )
    try:
        resolved = str(key_path.resolve())
        mtime_ns = key_path.stat().st_mtime_ns
        return _read_private_key_cached(resolved, mtime_ns)
    except OSError as exc:
        raise DependencyUnavailable(
            "GitHub integration is temporarily unavailable.",
            context={"reason": "github_app_private_key_unreadable"},
        ) from exc


def create_app_jwt() -> str:
    """Signs a short-lived RS256 JWT authenticating as the Circulex GitHub App."""
    client_id = settings.GITHUB_APP_CLIENT_ID.strip()
    private_key = _load_github_private_key()
    if not client_id or not private_key:
        raise DependencyUnavailable(
            "GitHub integration is temporarily unavailable.",
            context={"reason": "github_app_not_configured"},
        )

    now = int(time.time())
    payload = {
        "iat": now - 60,
        "exp": now + 540,
        "iss": client_id,
    }
    return jwt.encode(payload, private_key, algorithm="RS256")


async def _github_request(
    method: str,
    path: str,
    *,
    token: str,
    scheme: str = "Bearer",
    json_body: dict[str, Any] | None = None,
    allow_404: bool = False,
) -> tuple[int, Any]:
    headers = {**_GITHUB_HEADERS, "Authorization": f"{scheme} {token}"}
    async with httpx.AsyncClient(base_url=GITHUB_API_BASE, timeout=15.0) as client:
        response = await client.request(method, path, headers=headers, json=json_body)

    if response.status_code == 404 and allow_404:
        return 404, None
    if response.status_code >= 400:
        raise ExternalServiceFailed(
            "GitHub service is temporarily unavailable.",
            context={"path": path, "status_code": response.status_code},
        )
    if response.status_code == 204 or not response.content:
        return response.status_code, None
    return response.status_code, response.json()


async def get_installation(github_installation_id: int) -> dict[str, Any]:
    """Fetches authoritative installation metadata from GitHub."""
    app_jwt = create_app_jwt()
    status_code, data = await _github_request(
        "GET",
        f"/app/installations/{github_installation_id}",
        token=app_jwt,
        allow_404=True,
    )
    if status_code == 404 or not isinstance(data, dict):
        raise GitHubInstallationNotFound(str(github_installation_id))

    account = data.get("account") or {}
    return {
        "github_installation_id": int(data["id"]),
        "account_login": str(account.get("login") or ""),
        "account_type": str(account.get("type") or "Organization"),
        "avatar_url": account.get("avatar_url"),
        "repository_selection": str(data.get("repository_selection") or "all"),
        "is_active": data.get("suspended_at") is None,
    }


class ScopedInstallationToken(TypedDict):
    token: str
    expires_at: str


async def create_scoped_installation_access_token(
    github_installation_id: int,
    *,
    repository_ids: list[int] | None = None,
) -> ScopedInstallationToken:
    """
    Exchanges the App JWT for a 1-hour installation access token,
    optionally scoped strictly to the specified GitHub repository IDs.
    """
    app_jwt = create_app_jwt()
    body: dict[str, Any] | None = (
        {"repository_ids": repository_ids} if repository_ids else None
    )
    status_code, data = await _github_request(
        "POST",
        f"/app/installations/{github_installation_id}/access_tokens",
        token=app_jwt,
        json_body=body,
        allow_404=True,
    )
    if status_code == 404 or not isinstance(data, dict) or "token" not in data:
        raise GitHubInstallationNotFound(str(github_installation_id))
    return {
        "token": str(data["token"]),
        "expires_at": str(data.get("expires_at") or ""),
    }


async def create_installation_access_token(github_installation_id: int) -> str:
    """Exchanges the App JWT for a 1-hour installation access token."""
    result = await create_scoped_installation_access_token(github_installation_id)
    return result["token"]


async def list_installation_repositories(
    github_installation_id: int,
) -> list[dict[str, Any]]:
    """Lists all repositories accessible to the given GitHub App installation."""
    inst_token = await create_installation_access_token(github_installation_id)
    repositories: list[dict[str, Any]] = []
    page = 1

    while True:
        _, data = await _github_request(
            "GET",
            f"/installation/repositories?per_page=100&page={page}",
            token=inst_token,
            scheme="token",
        )
        batch = data.get("repositories", []) if isinstance(data, dict) else []
        for repo in batch:
            repositories.append(
                {
                    "github_repo_id": int(repo["id"]),
                    "full_name": str(repo["full_name"]),
                    "default_branch": str(repo.get("default_branch") or "main"),
                    "private": bool(repo.get("private", True)),
                    "html_url": repo.get("html_url"),
                }
            )
        total_count = (
            int(data.get("total_count", len(repositories)))
            if isinstance(data, dict)
            else 0
        )
        if not batch or len(repositories) >= total_count:
            break
        page += 1

    return repositories


async def delete_installation(github_installation_id: int) -> None:
    """Uninstalls the GitHub App from the target GitHub account/organization."""
    app_jwt = create_app_jwt()
    await _github_request(
        "DELETE",
        f"/app/installations/{github_installation_id}",
        token=app_jwt,
        allow_404=True,
    )


async def _fetch_user_installation_ids(oauth_token: str) -> set[int]:
    """Lists GitHub App installation IDs accessible to a GitHub user token."""
    if not oauth_token:
        return set()

    installation_ids: set[int] = set()
    page = 1
    while True:
        _, data = await _github_request(
            "GET",
            f"/user/installations?per_page=100&page={page}",
            token=oauth_token,
            scheme="Bearer",
        )
        batch = data.get("installations", []) if isinstance(data, dict) else []
        for item in batch:
            if "id" in item:
                installation_ids.add(int(item["id"]))
        total_count = (
            int(data.get("total_count", len(installation_ids)))
            if isinstance(data, dict)
            else 0
        )
        if not batch or len(installation_ids) >= total_count:
            break
        page += 1

    return installation_ids


async def exchange_oauth_code_and_list_installation_ids(code: str) -> set[int]:
    """Exchanges a GitHub App OAuth code for a user token and lists accessible installations."""
    client_id = settings.GITHUB_APP_CLIENT_ID.strip()
    client_secret = settings.GITHUB_APP_CLIENT_SECRET.strip()
    if not client_id or not client_secret or not code.strip():
        return set()

    async with httpx.AsyncClient(timeout=15.0) as client:
        response = await client.post(
            "https://github.com/login/oauth/access_token",
            headers={"Accept": "application/json"},
            data={
                "client_id": client_id,
                "client_secret": client_secret,
                "code": code.strip(),
            },
        )

    if response.status_code >= 400:
        return set()

    payload = response.json()
    if not isinstance(payload, dict):
        return set()
    access_token = str(payload.get("access_token") or "")
    if not access_token:
        return set()
    return await _fetch_user_installation_ids(access_token)
