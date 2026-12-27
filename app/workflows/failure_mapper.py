from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

from temporalio.exceptions import (
    ActivityError,
    ApplicationError,
    CancelledError,
    TimeoutType,
)
from temporalio.exceptions import (
    TimeoutError as TemporalTimeoutError,
)

from app.workflows.contracts import (
    PullRequestResult,
    RepoErrorDetail,
    TargetRepositorySpec,
)

_MAX_SAFE_MESSAGE_LEN = 500
_MAX_RAW_ERROR_LEN = 2000

_SAFE_URL_APPLICATION_TYPES = frozenset(
    {
        "ValidationFailed",
        "url_invalid",
        "url_unreachable",
        "url_access_blocked",
        "url_unsupported_format",
        "url_empty_content",
        "url_ingestion_failed",
    }
)

_DEFAULT_MESSAGES: dict[str, str] = {
    "url_invalid": "Invalid or disallowed public URL. Provide an external HTTPS URL.",
    "url_unreachable": "Could not reach or download the circular from the provided URL.",
    "url_access_blocked": (
        "The source website blocked automated access to this URL. "
        "Download the circular manually and upload the file directly."
    ),
    "url_unsupported_format": "Unsupported document format at the provided URL.",
    "url_empty_content": "The provided URL did not contain readable circular text.",
    "url_ingestion_failed": "Could not fetch or process the circular from the provided URL.",
    "sandbox_provision_failed": "Could not provision the analysis sandbox. Please retry.",
    "sandbox_boot_timeout": "The analysis sandbox timed out while starting up. Please retry.",
    "sandbox_unexpected_stop": "The analysis sandbox stopped responding unexpectedly. Please retry.",
    "processing_timeout": "Circular processing exceeded the allowed time limit. Please retry.",
    "pr_feedback_failed": "Could not apply PR review feedback. Post a new review comment to retry.",
    "processing_failed": "Circular processing failed unexpectedly. Please retry.",
}

_ACTIVITY_FAILURE_CODES: dict[str, str] = {
    "ingest_circular_url_and_start_sandbox": "url_ingestion_failed",
    "provision_sandbox_ec2": "sandbox_provision_failed",
    "wait_for_ec2_running": "sandbox_boot_timeout",
    "start_sandbox_ec2": "sandbox_unexpected_stop",
    "apply_pr_feedback": "pr_feedback_failed",
}


def _default_message(code: str, target_repo: str | None = None) -> str:
    if code == "pr_feedback_failed" and target_repo:
        return (
            f"Could not apply PR review feedback on {target_repo}. "
            "Post a new review comment to retry."
        )
    return _DEFAULT_MESSAGES.get(code, _DEFAULT_MESSAGES["processing_failed"])


@dataclass
class MappedFailure:
    error_code: str
    safe_message: str
    raw_detail: str
    repo_errors: list[RepoErrorDetail] = field(default_factory=list)
    opened_prs: list[PullRequestResult] = field(default_factory=list)


def sanitize_user_message(message: str | None, fallback: str) -> str:
    """Normalizes and bounds a user-facing error message without raw newlines or oversize text."""
    cleaned = " ".join((message or "").split()).strip()
    if not cleaned:
        return fallback[:_MAX_SAFE_MESSAGE_LEN]
    return cleaned[:_MAX_SAFE_MESSAGE_LEN]


def _resolve_repo_id(
    repositories: Sequence[TargetRepositorySpec],
    *,
    repository_id: str = "",
    full_name: str = "",
) -> str | None:
    if repository_id:
        for repo in repositories:
            if repo.repository_id == repository_id:
                return repo.repository_id
        return repository_id
    if full_name:
        target = full_name.strip().lower()
        for repo in repositories:
            if repo.full_name.lower() == target:
                return repo.repository_id
    return None


def _extract_application_detail(
    app_err: ApplicationError,
    *,
    repositories: Sequence[TargetRepositorySpec],
    fallback_code: str,
    target_repo: str | None,
) -> MappedFailure | None:
    details = list(app_err.details) if app_err.details else []
    if details and isinstance(details[0], dict):
        payload: dict[str, Any] = details[0]
        code = str(payload.get("error_code") or app_err.type or fallback_code)[:64]
        default_msg = _DEFAULT_MESSAGES.get(code, _DEFAULT_MESSAGES["processing_failed"])
        safe_msg = sanitize_user_message(
            str(payload.get("safe_message") or ""), default_msg
        )

        repo_errors: list[RepoErrorDetail] = []
        raw_repos = payload.get("failed_repos")
        if isinstance(raw_repos, list):
            for entry in raw_repos:
                if not isinstance(entry, dict):
                    continue
                resolved_id = _resolve_repo_id(
                    repositories,
                    repository_id=str(entry.get("repository_id") or ""),
                    full_name=str(entry.get("full_name") or target_repo or ""),
                )
                if not resolved_id:
                    continue
                repo_code = str(entry.get("error_code") or code)[:64]
                repo_msg = sanitize_user_message(
                    str(entry.get("error_message") or ""), safe_msg
                )
                repo_errors.append(
                    RepoErrorDetail(
                        repository_id=resolved_id,
                        error_code=repo_code,
                        error_message=repo_msg,
                    )
                )

        opened_prs: list[PullRequestResult] = []
        raw_prs = payload.get("opened_prs")
        if isinstance(raw_prs, list):
            for pr in raw_prs:
                if not isinstance(pr, dict):
                    continue
                repo_id = str(pr.get("repository_id") or "")
                branch_name = str(pr.get("branch_name") or "")
                pr_url = str(pr.get("pr_url") or "")
                pr_number_raw = pr.get("pr_number")
                if repo_id and pr_url and isinstance(pr_number_raw, int):
                    opened_prs.append(
                        PullRequestResult(
                            repository_id=repo_id,
                            branch_name=branch_name,
                            pr_number=pr_number_raw,
                            pr_url=pr_url,
                        )
                    )

        return MappedFailure(
            error_code=code,
            safe_message=safe_msg,
            raw_detail=(app_err.message or safe_msg)[:_MAX_RAW_ERROR_LEN],
            repo_errors=repo_errors,
            opened_prs=opened_prs,
        )

    if app_err.type == "DependencyUnavailable":
        return MappedFailure(
            error_code="sandbox_provision_failed",
            safe_message=_DEFAULT_MESSAGES["sandbox_provision_failed"],
            raw_detail=(app_err.message or _DEFAULT_MESSAGES["sandbox_provision_failed"])[
                :_MAX_RAW_ERROR_LEN
            ],
        )

    if app_err.type in _SAFE_URL_APPLICATION_TYPES:
        code = "url_invalid" if app_err.type == "ValidationFailed" else str(app_err.type)[:64]
        fallback = _DEFAULT_MESSAGES.get(code, _DEFAULT_MESSAGES["url_ingestion_failed"])
        return MappedFailure(
            error_code=code,
            safe_message=sanitize_user_message(app_err.message, fallback),
            raw_detail=(app_err.message or fallback)[:_MAX_RAW_ERROR_LEN],
        )

    return None


def _attach_target_repo_error(
    mapped: MappedFailure,
    *,
    repositories: Sequence[TargetRepositorySpec],
    target_repo: str | None,
) -> MappedFailure:
    if not target_repo or mapped.repo_errors:
        return mapped
    resolved_id = _resolve_repo_id(repositories, full_name=target_repo)
    if resolved_id:
        mapped.repo_errors.append(
            RepoErrorDetail(
                repository_id=resolved_id,
                error_code=mapped.error_code,
                error_message=mapped.safe_message,
            )
        )
    return mapped


def map_workflow_failure(
    exc: BaseException,
    *,
    repositories: Sequence[TargetRepositorySpec] = (),
    fallback_code: str = "processing_failed",
    target_repo: str | None = None,
) -> MappedFailure:
    """Translates Temporal workflow/activity exceptions into safe user-facing failure metadata."""
    is_activity_err = isinstance(exc, ActivityError)
    activity_name = exc.activity_type if is_activity_err else None
    inner = exc.cause if is_activity_err and exc.cause is not None else exc
    raw_detail = (
        f"{exc}: {exc.cause}" if is_activity_err and exc.cause is not None else str(exc)
    )[:_MAX_RAW_ERROR_LEN]

    mapped: MappedFailure | None = None
    if isinstance(inner, ApplicationError):
        mapped = _extract_application_detail(
            inner,
            repositories=repositories,
            fallback_code=fallback_code,
            target_repo=target_repo,
        )
        if mapped is not None and is_activity_err and raw_detail:
            mapped.raw_detail = raw_detail
    elif isinstance(inner, TemporalTimeoutError):
        if (
            activity_name in ("run_compliance_pipeline", "apply_pr_feedback")
            and inner.type == TimeoutType.SCHEDULE_TO_START
        ):
            code = "sandbox_boot_timeout"
        elif inner.type == TimeoutType.HEARTBEAT:
            code = "sandbox_unexpected_stop"
        else:
            code = "processing_timeout"
        mapped = MappedFailure(
            error_code=code,
            safe_message=_DEFAULT_MESSAGES[code],
            raw_detail=raw_detail,
        )
    elif isinstance(inner, CancelledError):
        mapped = MappedFailure(
            error_code=fallback_code,
            safe_message="Circular processing was cancelled.",
            raw_detail=raw_detail,
        )

    if mapped is None:
        code = (
            _ACTIVITY_FAILURE_CODES.get(activity_name, fallback_code)
            if activity_name
            else fallback_code
        )
        mapped = MappedFailure(
            error_code=code,
            safe_message=_default_message(code, target_repo),
            raw_detail=raw_detail,
        )

    return _attach_target_repo_error(
        mapped, repositories=repositories, target_repo=target_repo
    )
