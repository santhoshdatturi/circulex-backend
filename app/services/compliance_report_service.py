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
    CircularRepositoryStatus,
    CircularStatus,
    RegulatoryCircular,
)
from app.models.compliance_report import (
    ApplyProposalRequest,
    CheckerDecisionRequest,
    ComplianceReportRead,
    MakerSubmitRequest,
    ObligationMappingView,
    ParameterChangeView,
    ParameterProposalReviewStatus,
    ParameterProposalView,
)

logger = logging.getLogger(__name__)


def _report_object_key(team_id: str, circular_id: UUID) -> str:
    return f"{team_id}/{circular_id}/compliance_report.json"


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
        stmt = stmt.options(selectinload(cast(Any, RegulatoryCircular.repositories)))
    circular = (await db.execute(stmt)).scalar_one_or_none()
    if circular is None:
        raise CircularNotFound(str(circular_id))
    return circular


async def _download_json_object(key: str) -> dict[str, Any] | None:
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
        loaded = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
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
        views.append(
            ParameterProposalView(
                proposal_id=proposal_id,
                clause_id=str(item.get("clause_id") or ""),
                bank_policy_ref=str(item.get("bank_policy_ref") or ""),
                policy_id=str(item.get("policy_id") or ""),
                service_or_table=str(item.get("service_or_table") or ""),
                parameter_key=str(item.get("parameter_key") or ""),
                current_value=str(item.get("current_value") or ""),
                proposed_value=str(
                    review.get("maker_value") or item.get("proposed_value") or ""
                ),
                unit=str(item.get("unit") or ""),
                rationale=str(item.get("rationale") or ""),
                status=ParameterProposalReviewStatus(
                    str(
                        review.get("status")
                        or ParameterProposalReviewStatus.PENDING_MAKER
                    )
                ),
                maker_value=review.get("maker_value"),
                maker_user_id=review.get("maker_user_id"),
                maker_note=review.get("maker_note"),
                maker_submitted_at=review.get("maker_submitted_at"),
                checker_user_id=review.get("checker_user_id"),
                checker_note=review.get("checker_note"),
                checker_decided_at=review.get("checker_decided_at"),
                applied_by_user_id=review.get("applied_by_user_id"),
                applied_at=review.get("applied_at"),
            )
        )
    return views


async def get_compliance_report(
    db: AsyncSession,
    *,
    circular_id: UUID,
    team_id: str,
) -> ComplianceReportRead:
    await _load_team_circular(db, circular_id=circular_id, team_id=team_id)
    report_data = await _download_json_object(_report_object_key(team_id, circular_id))
    if report_data is None:
        return ComplianceReportRead(circular_id=circular_id, report_available=False)

    reviews = (
        await _download_json_object(_reviews_object_key(team_id, circular_id))
    ) or {}
    mappings = [
        ObligationMappingView.model_validate(item)
        for item in report_data.get("obligation_mappings", [])
        if isinstance(item, dict)
    ]
    changes = [
        ParameterChangeView.model_validate(item)
        for item in report_data.get("parameter_changes", [])
        if isinstance(item, dict)
    ]
    proposals = _merge_proposals(report_data, reviews)
    resolved_scope = str(
        report_data.get("change_scope")
        or (
            "code_and_db"
            if proposals and changes
            else "maker_checker_db"
            if proposals
            else "code_only"
        )
    )
    return ComplianceReportRead(
        circular_id=circular_id,
        report_available=True,
        change_scope=resolved_scope,
        summary=str(report_data.get("summary") or ""),
        impact_analysis=str(report_data.get("impact_analysis") or ""),
        change_overview=str(report_data.get("change_overview") or ""),
        clause_references=[
            str(c) for c in report_data.get("clause_references", []) if c
        ],
        obligation_mappings=mappings,
        parameter_proposals=proposals,
        parameter_changes=changes,
    )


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
    if target.status in (
        ParameterProposalReviewStatus.APPROVED,
        ParameterProposalReviewStatus.APPLIED,
    ):
        raise ConflictError(
            "Approved or applied proposals cannot be re-submitted.",
            context={"proposal_id": proposal_id, "status": str(target.status)},
        )

    cleaned_value = (
        payload.proposed_value.strip()
        if payload.proposed_value is not None and payload.proposed_value.strip()
        else target.proposed_value
    )
    now_iso = datetime.now(UTC).isoformat()
    reviews[proposal_id] = {
        "status": str(ParameterProposalReviewStatus.PENDING_CHECKER),
        "maker_value": cleaned_value,
        "maker_user_id": user_id,
        "maker_note": payload.note.strip() if payload.note else None,
        "maker_submitted_at": now_iso,
        "checker_user_id": None,
        "checker_note": None,
        "checker_decided_at": None,
        "applied_by_user_id": None,
        "applied_at": None,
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
    await _load_team_circular(db, circular_id=circular_id, team_id=team_id)
    report_data, reviews, target = await _load_report_and_proposal(
        team_id=team_id,
        circular_id=circular_id,
        proposal_id=proposal_id,
    )
    if target.status != ParameterProposalReviewStatus.PENDING_CHECKER:
        raise ConflictError(
            "Only proposals pending checker verification can be approved or rejected.",
            context={"proposal_id": proposal_id, "status": str(target.status)},
        )
    if target.maker_user_id == user_id and team_role != TeamRole.ADMIN:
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
            "checker_user_id": user_id,
            "checker_note": payload.note.strip() if payload.note else None,
            "checker_decided_at": datetime.now(UTC).isoformat(),
        }
    )
    reviews[proposal_id] = entry
    await _save_reviews(team_id=team_id, circular_id=circular_id, reviews=reviews)
    merged = _merge_proposals(report_data, reviews)
    return next(p for p in merged if p.proposal_id == proposal_id)


async def apply_parameter_proposal(
    db: AsyncSession,
    *,
    circular_id: UUID,
    team_id: str,
    proposal_id: str,
    user_id: str,
    payload: ApplyProposalRequest,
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
    if target.status != ParameterProposalReviewStatus.APPROVED:
        raise ConflictError(
            "Only checker-approved proposals can be marked applied.",
            context={"proposal_id": proposal_id, "status": str(target.status)},
        )

    entry = dict(reviews.get(proposal_id, {}))
    entry.update(
        {
            "status": str(ParameterProposalReviewStatus.APPLIED),
            "applied_by_user_id": user_id,
            "applied_at": datetime.now(UTC).isoformat(),
        }
    )
    if payload.note and payload.note.strip():
        entry["apply_note"] = payload.note.strip()
    reviews[proposal_id] = entry
    await _save_reviews(team_id=team_id, circular_id=circular_id, reviews=reviews)

    merged = _merge_proposals(report_data, reviews)
    all_applied = all(p.status == ParameterProposalReviewStatus.APPLIED for p in merged)
    all_repos_done = all(
        link.status == CircularRepositoryStatus.MERGED for link in circular.repositories
    )
    if (
        all_applied
        and all_repos_done
        and circular.status
        in (
            CircularStatus.AWAITING_REVIEW,
            CircularStatus.PR_OPEN,
            CircularStatus.PARTIALLY_MERGED,
        )
    ):
        circular.status = CircularStatus.MERGED
        circular.updated_at = datetime.now(UTC)
        db.add(circular)
        await db.flush()

    return next(p for p in merged if p.proposal_id == proposal_id)
