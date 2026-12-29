from datetime import datetime
from enum import StrEnum
from typing import Literal, Optional
from uuid import UUID

from pydantic import BaseModel, Field

from app.models.circular import CircularRepositoryStatus


class ParameterProposalReviewStatus(StrEnum):
    PENDING_SUBMISSION = "pending_submission"
    PENDING_REVIEW = "pending_review"
    APPROVED = "approved"
    REJECTED = "rejected"


class ParameterProposalView(BaseModel):
    proposal_id: str
    clause_id: str = ""
    bank_policy_ref: str = ""
    mcp_source: Optional[str] = None
    policy_id: str
    service_or_table: str = ""
    parameter_key: str
    current_value: str
    proposed_value: str
    unit: str = ""
    rationale: str = ""
    status: ParameterProposalReviewStatus = ParameterProposalReviewStatus.PENDING_SUBMISSION
    submitted_value: Optional[str] = None
    submitted_by_user_id: Optional[str] = None
    submission_note: Optional[str] = None
    submitted_at: Optional[datetime] = None
    reviewed_by_user_id: Optional[str] = None
    review_note: Optional[str] = None
    reviewed_at: Optional[datetime] = None


class ObligationMappingView(BaseModel):
    clause_id: str
    bank_policy_ref: str
    mcp_source: Optional[str] = None
    current_rule_summary: str
    required_change: str


class PullRequestSummary(BaseModel):
    repository_id: UUID
    repository_full_name: str = ""
    branch_name: Optional[str] = None
    pr_number: Optional[int] = None
    pr_url: str
    status: CircularRepositoryStatus


class ComplianceReportRead(BaseModel):
    circular_id: UUID
    report_available: bool = True
    change_scope: str = "code_only"
    summary: str = ""
    impact_analysis: str = ""
    clause_references: list[str] = Field(default_factory=list)
    obligation_mappings: list[ObligationMappingView] = Field(default_factory=list)
    parameter_proposals: list[ParameterProposalView] = Field(default_factory=list)
    pull_requests: list[PullRequestSummary] = Field(default_factory=list)


class MakerSubmitRequest(BaseModel):
    proposed_value: Optional[str] = Field(default=None, max_length=255)
    note: Optional[str] = Field(default=None, max_length=1000)


class CheckerDecisionRequest(BaseModel):
    decision: Literal["approve", "reject"]
    note: Optional[str] = Field(default=None, max_length=1000)
