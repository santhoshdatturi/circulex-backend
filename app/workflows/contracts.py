from dataclasses import dataclass, field


@dataclass
class CircularWorkflowInput:
    circular_id: str
    team_id: str
    s3_object_key: str
    sandbox_task_queue: str
    repository_ids: list[str] = field(default_factory=list)
    instance_type: str = "t3.medium"
    stop_on_pr_wait: bool = True
    boot_timeout_seconds: int = 300


@dataclass
class ProvisionSandboxInput:
    circular_id: str
    team_id: str
    s3_object_key: str
    sandbox_task_queue: str
    instance_type: str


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


@dataclass
class RunCompliancePipelineInput:
    circular_id: str
    s3_object_key: str
    repository_ids: list[str] = field(default_factory=list)


@dataclass
class ApplyPrFeedbackInput:
    circular_id: str
    team_id: str
    repository_full_name: str
    pr_number: int
    feedback: str


@dataclass
class UpdateCircularStatusInput:
    circular_id: str
    status: str
    error_message: str | None = None
