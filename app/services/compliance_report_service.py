import asyncio
import json
import logging
from datetime import UTC, datetime
from typing import Any, cast
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload
from sqlmodel import col, select

from app.core.constants import TeamRole
from app.core.errors import (
    CircularNotFound,
    ComplianceReportNotFound,
    ConflictError,
    DependencyUnavailable,
    ErrorCode,
    Forbidden,
    ProposalNotFound,
)
from app.infrastructure.storage import operations as storage_ops
from app.infrastructure.storage.enums import StorageScope
from app.infrastructure.storage.errors import StorageError
from app.models.circular import (
    CircularRepository,
    CircularRepositoryStatus,
    CircularStatus,
    RegulatoryCircular,
)
from app.models.compliance_report import (
    CheckerDecisionRequest,
    ComplianceReportRead,
    MakerSubmitRequest,
    ObligationMappingView,
    ParameterProposalReviewStatus,
    ParameterProposalView,
    PullRequestSummary,
)

logger = logging.getLogger(__name__)


def _report_object_key(team_id: str, circular_id: UUID) -> str:
    return f"{team_id}/{circular_id}/compliance_report.json"


def _implementation_spec_object_key(team_id: str, circular_id: UUID) -> str:
    return f"{team_id}/{circular_id}/implementation_spec.md"


def _reviews_object_key(team_id: str, circular_id: UUID) -> str:
    return f"{team_id}/{circular_id}/parameter_reviews.json"


async def _load_team_circular(
    db: AsyncSession,
    *,
    circular_id: UUID,
    team_id: str,
    with_repositories: bool = False,
) -> RegulatoryCircular:
    stmt = select(RegulatoryCircular).where(
        col(RegulatoryCircular.id) == circular_id,
        col(RegulatoryCircular.team_id) == team_id,
    )
    if with_repositories:
        stmt = stmt.options(
            selectinload(cast(Any, RegulatoryCircular.repositories)).selectinload(
                cast(Any, CircularRepository.repository)
            )
        )
    circular = (await db.execute(stmt)).scalar_one_or_none()
    if circular is None:
        raise CircularNotFound(str(circular_id))
    return circular


async def _download_report_text(key: str) -> str | None:
    try:
        raw = await storage_ops.download(key, StorageScope.REPORT)
    except StorageError as exc:
        raise DependencyUnavailable(
            "Compliance report storage is temporarily unavailable.",
            code=ErrorCode.STORAGE_UNAVAILABLE,
            context={"object_key": key},
        ) from exc
    if raw is None:
        return None
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        logger.warning("Corrupt UTF-8 report artifact at %s: %s", key, exc)
        return None


async def _download_json_object(key: str) -> dict[str, Any] | None:
    text = await _download_report_text(key)
    if text is None:
        return None
    try:
        loaded = json.loads(text)
    except json.JSONDecodeError as exc:
        logger.warning("Corrupt compliance JSON at %s: %s", key, exc)
        return None
    return loaded if isinstance(loaded, dict) else None


async def _save_reviews(
    *,
    team_id: str,
    circular_id: UUID,
    reviews: dict[str, dict[str, Any]],
) -> None:
    key = _reviews_object_key(team_id, circular_id)
    payload = json.dumps(reviews, indent=2).encode("utf-8")
    try:
        await storage_ops.upload(
            payload,
            key,
            StorageScope.REPORT,
            mime_type="application/json",
        )
    except StorageError as exc:
        raise DependencyUnavailable(
            "Compliance report storage is temporarily unavailable.",
            code=ErrorCode.STORAGE_OPERATION_FAILED,
            context={"object_key": key},
        ) from exc


_LEGACY_PROPOSAL_STATUS_MAP: dict[str, ParameterProposalReviewStatus] = {
    "pending_maker": ParameterProposalReviewStatus.PENDING_SUBMISSION,
    "pending_checker": ParameterProposalReviewStatus.PENDING_REVIEW,
    "applied": ParameterProposalReviewStatus.APPROVED,
}


def _resolve_proposal_status(raw_status: Any) -> ParameterProposalReviewStatus:
    """Resolve persisted proposal status, mapping legacy maker/checker values."""
    if not raw_status:
        return ParameterProposalReviewStatus.PENDING_SUBMISSION
    value = str(raw_status)
    if value in _LEGACY_PROPOSAL_STATUS_MAP:
        return _LEGACY_PROPOSAL_STATUS_MAP[value]
    return ParameterProposalReviewStatus(value)


def _merge_proposals(
    report_data: dict[str, Any],
    reviews: dict[str, dict[str, Any]],
) -> list[ParameterProposalView]:
    raw_proposals = report_data.get("parameter_proposals")
    if not isinstance(raw_proposals, list):
        return []

    views: list[ParameterProposalView] = []
    for idx, item in enumerate(raw_proposals, start=1):
        if not isinstance(item, dict):
            continue
        proposal_id = str(
            item.get("proposal_id")
            or f"prop-{idx}-{item.get('policy_id', 'pol')}-{item.get('parameter_key', 'param')}"
        )
        review = reviews.get(proposal_id, {})
        submitted_value = review.get("submitted_value") or review.get("maker_value")
        views.append(
            ParameterProposalView(
                proposal_id=proposal_id,
                clause_id=str(item.get("clause_id") or ""),
                bank_policy_ref=str(item.get("bank_policy_ref") or ""),
                mcp_source=(
                    str(item["mcp_source"]) if item.get("mcp_source") else None
                ),
                policy_id=str(item.get("policy_id") or ""),
                service_or_table=str(item.get("service_or_table") or ""),
                parameter_key=str(item.get("parameter_key") or ""),
                current_value=str(item.get("current_value") or ""),
                proposed_value=str(
                    submitted_value or item.get("proposed_value") or ""
                ),
                unit=str(item.get("unit") or ""),
                rationale=str(item.get("rationale") or ""),
                status=_resolve_proposal_status(review.get("status")),
                submitted_value=submitted_value,
                submitted_by_user_id=(
                    review.get("submitted_by_user_id") or review.get("maker_user_id")
                ),
                submission_note=(
                    review.get("submission_note") or review.get("maker_note")
                ),
                submitted_at=(
                    review.get("submitted_at") or review.get("maker_submitted_at")
                ),
                reviewed_by_user_id=(
                    review.get("reviewed_by_user_id") or review.get("checker_user_id")
                ),
                review_note=(
                    review.get("review_note") or review.get("checker_note")
                ),
                reviewed_at=(
                    review.get("reviewed_at") or review.get("checker_decided_at")
                ),
            )
        )
    return views


def _build_pull_request_summaries(
    circular: RegulatoryCircular,
) -> list[PullRequestSummary]:
    return [
        PullRequestSummary(
            repository_id=link.repository_id,
            repository_full_name=link.repository.full_name if link.repository else "",
            branch_name=link.branch_name,
            pr_number=link.pr_number,
            pr_url=link.pr_url,
            status=link.status,
        )
        for link in circular.repositories
        if link.pr_url
    ]


async def get_compliance_report(
    db: AsyncSession,
    *,
    circular_id: UUID,
    team_id: str,
) -> ComplianceReportRead:
    circular = await _load_team_circular(
        db, circular_id=circular_id, team_id=team_id, with_repositories=True
    )
    pull_requests = _build_pull_request_summaries(circular)
    report_data = await _download_json_object(_report_object_key(team_id, circular_id))
    if report_data is None:
        return ComplianceReportRead(
            circular_id=circular_id,
            report_available=False,
            pull_requests=pull_requests,
        )

    reviews = (
        await _download_json_object(_reviews_object_key(team_id, circular_id))
    ) or {}
    mappings = [
        ObligationMappingView.model_validate(item)
        for item in report_data.get("obligation_mappings", [])
        if isinstance(item, dict)
    ]
    proposals = _merge_proposals(report_data, reviews)
    raw_scope = str(
        report_data.get("change_scope") or ("db_only" if proposals else "code_only")
    )
    resolved_scope = "db_only" if raw_scope == "maker_checker_db" else raw_scope
    return ComplianceReportRead(
        circular_id=circular_id,
        report_available=True,
        change_scope=resolved_scope,
        summary=str(report_data.get("summary") or ""),
        impact_analysis=str(report_data.get("impact_analysis") or ""),
        clause_references=[
            str(c) for c in report_data.get("clause_references", []) if c
        ],
        obligation_mappings=mappings,
        parameter_proposals=proposals,
        pull_requests=pull_requests,
    )


async def get_implementation_spec(
    db: AsyncSession,
    *,
    circular_id: UUID,
    team_id: str,
) -> str | None:
    await _load_team_circular(db, circular_id=circular_id, team_id=team_id)
    return await _download_report_text(
        _implementation_spec_object_key(team_id, circular_id)
    )


async def get_artifact_availability(
    *,
    team_id: str,
    circular_id: UUID,
) -> tuple[bool, bool]:
    """Return `(report_available, implementation_spec_available)` without failing status polls."""

    async def _safe_exists(key: str) -> bool:
        try:
            return await storage_ops.exists(key, StorageScope.REPORT)
        except StorageError:
            logger.debug(
                "Artifact availability check failed for %s",
                key,
                exc_info=True,
            )
            return False

    report_exists, spec_exists = await asyncio.gather(
        _safe_exists(_report_object_key(team_id, circular_id)),
        _safe_exists(_implementation_spec_object_key(team_id, circular_id)),
    )
    return report_exists, spec_exists


async def _load_report_and_proposal(
    *,
    team_id: str,
    circular_id: UUID,
    proposal_id: str,
) -> tuple[dict[str, Any], dict[str, dict[str, Any]], ParameterProposalView]:
    report_data = await _download_json_object(_report_object_key(team_id, circular_id))
    if report_data is None:
        raise ComplianceReportNotFound(str(circular_id))

    reviews = (
        await _download_json_object(_reviews_object_key(team_id, circular_id))
    ) or {}
    proposals = _merge_proposals(report_data, reviews)
    target = next((p for p in proposals if p.proposal_id == proposal_id), None)
    if target is None:
        raise ProposalNotFound(proposal_id, str(circular_id))
    return report_data, reviews, target


async def submit_maker_proposal(
    db: AsyncSession,
    *,
    circular_id: UUID,
    team_id: str,
    proposal_id: str,
    user_id: str,
    payload: MakerSubmitRequest,
) -> ParameterProposalView:
    await _load_team_circular(db, circular_id=circular_id, team_id=team_id)
    report_data, reviews, target = await _load_report_and_proposal(
        team_id=team_id,
        circular_id=circular_id,
        proposal_id=proposal_id,
    )
    if target.status == ParameterProposalReviewStatus.APPROVED:
        raise ConflictError(
            "Approved proposals cannot be re-submitted.",
            context={"proposal_id": proposal_id, "status": str(target.status)},
        )

    cleaned_value = (
        payload.proposed_value.strip()
        if payload.proposed_value is not None and payload.proposed_value.strip()
        else target.proposed_value
    )
    now_iso = datetime.now(UTC).isoformat()
    reviews[proposal_id] = {
        "status": str(ParameterProposalReviewStatus.PENDING_REVIEW),
        "submitted_value": cleaned_value,
        "submitted_by_user_id": user_id,
        "submission_note": payload.note.strip() if payload.note else None,
        "submitted_at": now_iso,
        "reviewed_by_user_id": None,
        "review_note": None,
        "reviewed_at": None,
    }
    await _save_reviews(team_id=team_id, circular_id=circular_id, reviews=reviews)
    merged = _merge_proposals(report_data, reviews)
    return next(p for p in merged if p.proposal_id == proposal_id)


async def decide_checker_proposal(
    db: AsyncSession,
    *,
    circular_id: UUID,
    team_id: str,
    proposal_id: str,
    user_id: str,
    team_role: TeamRole,
    payload: CheckerDecisionRequest,
) -> ParameterProposalView:
    circular = await _load_team_circular(
        db,
        circular_id=circular_id,
        team_id=team_id,
        with_repositories=True,
    )
    report_data, reviews, target = await _load_report_and_proposal(
        team_id=team_id,
        circular_id=circular_id,
        proposal_id=proposal_id,
    )
    if target.status != ParameterProposalReviewStatus.PENDING_REVIEW:
        raise ConflictError(
            "Only proposals pending review can be approved or rejected.",
            context={"proposal_id": proposal_id, "status": str(target.status)},
        )
    if target.submitted_by_user_id == user_id and team_role != TeamRole.ADMIN:
        raise Forbidden(
            "A different team reviewer must verify this parameter change.",
            context={"proposal_id": proposal_id, "user_id": user_id},
        )

    next_status = (
        ParameterProposalReviewStatus.APPROVED
        if payload.decision == "approve"
        else ParameterProposalReviewStatus.REJECTED
    )
    entry = dict(reviews.get(proposal_id, {}))
    entry.update(
        {
            "status": str(next_status),
            "reviewed_by_user_id": user_id,
            "review_note": payload.note.strip() if payload.note else None,
            "reviewed_at": datetime.now(UTC).isoformat(),
        }
    )
    reviews[proposal_id] = entry
    await _save_reviews(team_id=team_id, circular_id=circular_id, reviews=reviews)

    merged = _merge_proposals(report_data, reviews)
    if (
        next_status == ParameterProposalReviewStatus.APPROVED
        and circular.status
        in (
            CircularStatus.AWAITING_REVIEW,
            CircularStatus.PR_OPEN,
            CircularStatus.PARTIALLY_MERGED,
        )
        and all(p.status == ParameterProposalReviewStatus.APPROVED for p in merged)
        and all(
            link.status == CircularRepositoryStatus.MERGED
            for link in circular.repositories
        )
    ):
        circular.status = CircularStatus.MERGED
        circular.updated_at = datetime.now(UTC)
        db.add(circular)
        await db.flush()

    return next(p for p in merged if p.proposal_id == proposal_id)
