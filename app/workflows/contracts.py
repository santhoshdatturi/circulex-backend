from collections.abc import Sequence
from dataclasses import dataclass, field
from enum import StrEnum


@dataclass
class TargetRepositorySpec:
    repository_id: str
    github_repo_id: int
    full_name: str
    default_branch: str
    github_installation_id: int


@dataclass
class PullRequestResult:
    repository_id: str
    branch_name: str
    pr_number: int
    pr_url: str


@dataclass
class CircularWorkflowInput:
    circular_id: str
    team_id: str
    s3_object_key: str
    sandbox_task_queue: str
    sandbox_api_jwt: str = ""
    repositories: list[TargetRepositorySpec] = field(default_factory=list)
    circular_title: str = ""
    regulator: str | None = None
    reference_number: str | None = None
    instance_type: str = "t3.medium"
    stop_on_pr_wait: bool = True
    boot_timeout_seconds: int = 300
    pr_review_timeout_days: int = 14
    sandbox_retention_seconds: int = 0


@dataclass
class ProvisionSandboxInput:
    circular_id: str
    team_id: str
    s3_object_key: str
    sandbox_task_queue: str
    instance_type: str
    sandbox_api_jwt: str = ""


@dataclass
class ProvisionSandboxResult:
    instance_id: str
    instance_type: str
    ami_id: str | None
    region: str


@dataclass
class PrReviewFeedbackSignal:
    repository_full_name: str
    pr_number: int
    reviewer: str
    state: str
    body: str


@dataclass
class PrClosedSignal:
    repository_full_name: str
    pr_number: int
    merged: bool


class RepoPrStatus(StrEnum):
    OPEN = "open"
    MERGED = "merged"
    CLOSED = "closed"


@dataclass
class RepoPrState:
    repository_id: str
    repository_full_name: str
    pr_number: int
    pr_url: str
    branch_name: str
    status: RepoPrStatus = RepoPrStatus.OPEN


def derive_circular_status_from_prs(
    statuses: Sequence[str], *, timed_out: bool = False
) -> str:
    """Derives the aggregate circular status from per-repository PR statuses."""
    if timed_out:
        return "timed_out"
    if not statuses:
        return "pr_open"
    if all(s == RepoPrStatus.MERGED for s in statuses):
        return "merged"
    if all(s == RepoPrStatus.CLOSED for s in statuses):
        return "closed"
    if any(s == RepoPrStatus.MERGED for s in statuses):
        return "partially_merged"
    return "pr_open"


@dataclass
class RunCompliancePipelineInput:
    circular_id: str
    s3_object_key: str
    repositories: list[TargetRepositorySpec] = field(default_factory=list)
    circular_title: str = ""
    regulator: str | None = None
    reference_number: str | None = None


@dataclass
class ApplyPrFeedbackInput:
    circular_id: str
    team_id: str
    repository_full_name: str
    pr_number: int
    feedback: str
    branch_name: str = ""


@dataclass
class RepoErrorDetail:
    repository_id: str
    error_code: str
    error_message: str


@dataclass
class UpdateCircularStatusInput:
    circular_id: str
    status: str
    error_code: str | None = None
    error_message: str | None = None
    raw_error: str | None = None
    clear_error: bool = False
    repo_errors: list[RepoErrorDetail] = field(default_factory=list)
    clear_repo_errors: bool = False


@dataclass
class UrlIngestionWorkflowInput:
    circular_id: str
    team_id: str
    user_id: str
    source_url: str
    preserve_title: bool = False
    repository_ids: list[str] = field(default_factory=list)


@dataclass
class RecordCircularPullRequestsInput:
    circular_id: str
    pull_requests: list[PullRequestResult] = field(default_factory=list)
