from datetime import datetime
from enum import StrEnum
from typing import Literal, Optional
from uuid import UUID

from pydantic import BaseModel, Field


class ParameterProposalReviewStatus(StrEnum):
    PENDING_SUBMISSION = "pending_submission"
    PENDING_REVIEW = "pending_review"
    APPROVED = "approved"
    REJECTED = "rejected"
    APPLIED = "applied"


class ParameterProposalView(BaseModel):
    proposal_id: str
    clause_id: str = ""
    bank_policy_ref: str = ""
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
    applied_by_user_id: Optional[str] = None
    applied_at: Optional[datetime] = None


class ObligationMappingView(BaseModel):
    clause_id: str
    bank_policy_ref: str
    mcp_source: Optional[str] = None
    current_rule_summary: str
    required_change: str


class ParameterChangeView(BaseModel):
    repository: str
    file_path: str
    parameter_or_rule: str
    previous_value: str
    new_value: str
    clause_id: str = ""
    explanation: str = ""


class ComplianceReportRead(BaseModel):
    circular_id: UUID
    report_available: bool = True
    change_scope: str = "code_only"
    summary: str = ""
    impact_analysis: str = ""
    change_overview: str = ""
    clause_references: list[str] = Field(default_factory=list)
    obligation_mappings: list[ObligationMappingView] = Field(default_factory=list)
    parameter_proposals: list[ParameterProposalView] = Field(default_factory=list)
    parameter_changes: list[ParameterChangeView] = Field(default_factory=list)


class MakerSubmitRequest(BaseModel):
    proposed_value: Optional[str] = Field(default=None, max_length=255)
    note: Optional[str] = Field(default=None, max_length=1000)


class CheckerDecisionRequest(BaseModel):
    decision: Literal["approve", "reject"]
    note: Optional[str] = Field(default=None, max_length=1000)


class ApplyProposalRequest(BaseModel):
    note: Optional[str] = Field(default=None, max_length=1000)
