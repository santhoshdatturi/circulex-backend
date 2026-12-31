from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, TypeVar
from uuid import UUID

from sqlalchemy import func
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import SQLModel, col, select

from app.core.errors import CircularNotFound
from app.core.pricing import (
    compute_ebs_cost,
    compute_ec2_interval_cost,
    ensure_pricing_fresh,
)
from app.models.circular import RegulatoryCircular
from app.models.sandbox import SandboxInstance, SandboxStatus
from app.models.usage import (
    A2AUsageEvent,
    AiAgentUsageBreakdown,
    AiUsageBreakdown,
    AiUsageEvent,
    CircularBillingSummaryItem,
    CircularUsageResponse,
    Ec2UsageBreakdown,
    SandboxComputeInterval,
    TeamUsageSummaryResponse,
)

ZERO_USD = Decimal("0.000000")
_RowT = TypeVar("_RowT", bound=SQLModel)

_ACTIVE_BILLABLE_SANDBOX_STATUSES = (
    SandboxStatus.PROVISIONING,
    SandboxStatus.RUNNING,
    SandboxStatus.STOPPED,
    SandboxStatus.TERMINATING,
)


@dataclass
class _AiUsageAccumulator:
    calls: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    cached_input_tokens: int = 0
    total_tokens: int = 0
    estimated_cost_usd: Decimal = ZERO_USD
    settled_cost_usd: Decimal = ZERO_USD
    outstanding_cost_usd: Decimal = ZERO_USD

    def add(self, ev: AiUsageEvent | A2AUsageEvent) -> None:
        self.calls += 1
        self.input_tokens += ev.input_tokens
        self.output_tokens += ev.output_tokens
        self.cached_input_tokens += ev.cached_input_tokens
        self.total_tokens += ev.total_tokens
        self.estimated_cost_usd += ev.estimated_cost_usd
        if ev.settled_at is not None:
            self.settled_cost_usd += ev.estimated_cost_usd
        else:
            self.outstanding_cost_usd += ev.estimated_cost_usd


async def fetch_rows(
    db: AsyncSession, model: type[_RowT], *filters: Any
) -> list[_RowT]:
    """Fetches all rows matching `filters` for `model`."""
    return list((await db.execute(select(model).where(*filters))).scalars().all())


def is_unfinalized_ebs_sql() -> Any:
    """SQL predicate for sandboxes whose EBS storage has not yet been finalized."""
    return col(SandboxInstance.terminated_at).is_(None) & (
        col(SandboxInstance.status).in_(_ACTIVE_BILLABLE_SANDBOX_STATUSES)
        | col(SandboxInstance.provisioned_at).is_not(None)
    )


def is_unfinalized_ebs(sandbox: SandboxInstance) -> bool:
    """In-memory predicate matching `is_unfinalized_ebs_sql()`."""
    return sandbox.terminated_at is None and (
        sandbox.status in _ACTIVE_BILLABLE_SANDBOX_STATUSES
        or sandbox.provisioned_at is not None
    )


def _effective_interval_metrics(
    interval: SandboxComputeInterval, *, now: datetime
) -> tuple[int, int, Decimal, Decimal, bool]:
    if interval.ended_at is not None:
        return (
            interval.duration_seconds or 0,
            interval.billable_seconds or 0,
            interval.hourly_rate_usd,
            interval.estimated_cost_usd,
            False,
        )
    duration_s, billable_s, hourly_rate, cost = compute_ec2_interval_cost(
        interval.started_at,
        now,
        instance_type=interval.instance_type,
        region=interval.region,
    )
    return duration_s, billable_s, hourly_rate, cost, True


def _effective_ebs_cost(sandbox: SandboxInstance, *, now: datetime) -> Decimal:
    if sandbox.terminated_at is not None or sandbox.provisioned_at is None:
        return sandbox.ebs_cost_usd
    _, _, live_cost = compute_ebs_cost(
        sandbox.provisioned_at,
        now,
        volume_gb=sandbox.ebs_volume_gb,
        volume_type=sandbox.ebs_volume_type,
        region=sandbox.region,
    )
    return live_cost


def _build_ec2_breakdown(
    sandboxes: list[SandboxInstance],
    intervals: list[SandboxComputeInterval],
    *,
    now: datetime,
) -> tuple[Ec2UsageBreakdown, Decimal, Decimal]:
    total_compute_seconds = 0
    total_billable_seconds = 0
    compute_cost = ZERO_USD
    settled_cost = ZERO_USD
    outstanding_cost = ZERO_USD

    for iv in intervals:
        dur_s, bill_s, _, cost, _ = _effective_interval_metrics(iv, now=now)
        total_compute_seconds += dur_s
        total_billable_seconds += bill_s
        compute_cost += cost
        if iv.settled_at is not None:
            settled_cost += cost
        else:
            outstanding_cost += cost

    ebs_cost = ZERO_USD
    for sb in sandboxes:
        sb_ebs = _effective_ebs_cost(sb, now=now)
        ebs_cost += sb_ebs
        if sb.settled_at is not None:
            settled_cost += sb_ebs
        else:
            outstanding_cost += sb_ebs

    breakdown = Ec2UsageBreakdown(
        total_compute_seconds=total_compute_seconds,
        total_billable_seconds=total_billable_seconds,
        compute_cost_usd=compute_cost,
        ebs_cost_usd=ebs_cost,
        total_ec2_cost_usd=compute_cost + ebs_cost,
    )
    return breakdown, settled_cost, outstanding_cost


def _build_ai_breakdown(
    ai_events: list[AiUsageEvent] | list[A2AUsageEvent],
) -> tuple[AiUsageBreakdown, Decimal, Decimal]:
    acc = _AiUsageAccumulator()
    for ev in ai_events:
        acc.add(ev)

    breakdown = AiUsageBreakdown(
        total_calls=acc.calls,
        total_input_tokens=acc.input_tokens,
        total_output_tokens=acc.output_tokens,
        total_cached_input_tokens=acc.cached_input_tokens,
        total_tokens=acc.total_tokens,
        total_ai_cost_usd=acc.estimated_cost_usd,
    )
    return breakdown, acc.settled_cost_usd, acc.outstanding_cost_usd


def _build_ai_agents_breakdown(
    ai_events: list[AiUsageEvent],
) -> list[AiAgentUsageBreakdown]:
    grouped: dict[str, list[AiUsageEvent]] = defaultdict(list)
    for ev in ai_events:
        grouped[ev.stage].append(ev)

    sorted_stages = sorted(
        grouped.keys(),
        key=lambda stage: (min(ev.created_at for ev in grouped[stage]), stage),
    )
    agents: list[AiAgentUsageBreakdown] = []
    for stage in sorted_stages:
        events = grouped[stage]
        acc = _AiUsageAccumulator()
        models: set[str] = set()
        for ev in events:
            acc.add(ev)
            models.add(ev.model_id)
        agents.append(
            AiAgentUsageBreakdown(
                stage=stage,
                calls=acc.calls,
                input_tokens=acc.input_tokens,
                output_tokens=acc.output_tokens,
                cached_input_tokens=acc.cached_input_tokens,
                total_tokens=acc.total_tokens,
                models_used=sorted(models),
                estimated_cost_usd=acc.estimated_cost_usd,
            )
        )
    return agents


def _build_circular_usage_response(
    *,
    billing_circular_id: UUID,
    circular: RegulatoryCircular | None,
    sandboxes: list[SandboxInstance],
    intervals: list[SandboxComputeInterval],
    ai_events: list[AiUsageEvent],
    now: datetime,
) -> CircularUsageResponse:
    title = (
        circular.title
        if circular is not None
        else (
            next((sb.circular_title for sb in sandboxes if sb.circular_title), None)
            or next((ev.circular_title for ev in ai_events if ev.circular_title), None)
        )
    )
    ec2_breakdown, ec2_settled, ec2_outstanding = _build_ec2_breakdown(
        sandboxes, intervals, now=now
    )
    ai_breakdown, ai_settled, ai_outstanding = _build_ai_breakdown(ai_events)

    return CircularUsageResponse(
        circular_id=billing_circular_id,
        circular_deleted=circular is None,
        circular_title=title,
        ec2=ec2_breakdown,
        ai=ai_breakdown,
        agents=_build_ai_agents_breakdown(ai_events),
        total_cost_usd=ec2_breakdown.total_ec2_cost_usd
        + ai_breakdown.total_ai_cost_usd,
        outstanding_cost_usd=ec2_outstanding + ai_outstanding,
        settled_cost_usd=ec2_settled + ai_settled,
    )


async def get_circular_usage(
    db: AsyncSession,
    *,
    circular_id: UUID,
    team_id: str,
) -> CircularUsageResponse:
    """Returns full EC2 (compute + EBS) and AI bill breakdown for a circular."""
    circular = (
        await db.execute(
            select(RegulatoryCircular).where(
                col(RegulatoryCircular.id) == circular_id,
                col(RegulatoryCircular.team_id) == team_id,
            )
        )
    ).scalar_one_or_none()
    sandboxes = await fetch_rows(
        db,
        SandboxInstance,
        col(SandboxInstance.billing_circular_id) == circular_id,
        col(SandboxInstance.team_id) == team_id,
    )
    intervals = await fetch_rows(
        db,
        SandboxComputeInterval,
        col(SandboxComputeInterval.billing_circular_id) == circular_id,
        col(SandboxComputeInterval.team_id) == team_id,
    )
    ai_events = await fetch_rows(
        db,
        AiUsageEvent,
        col(AiUsageEvent.billing_circular_id) == circular_id,
        col(AiUsageEvent.team_id) == team_id,
    )

    if circular is None and not sandboxes and not intervals and not ai_events:
        raise CircularNotFound(str(circular_id))

    await ensure_pricing_fresh(db)
    return _build_circular_usage_response(
        billing_circular_id=circular_id,
        circular=circular,
        sandboxes=sandboxes,
        intervals=intervals,
        ai_events=ai_events,
        now=datetime.now(UTC),
    )


async def has_outstanding_bills(db: AsyncSession, *, team_id: str) -> bool:
    """
    Returns True if `team_id` has any unsettled EC2 compute intervals, unsettled or
    unfinalized EBS costs, or unsettled circular/A2A AI usage events.
    """
    checks: list[Any] = [
        select(func.count())
        .select_from(SandboxComputeInterval)
        .where(
            col(SandboxComputeInterval.team_id) == team_id,
            col(SandboxComputeInterval.settled_at).is_(None),
            (
                col(SandboxComputeInterval.ended_at).is_(None)
                | (col(SandboxComputeInterval.estimated_cost_usd) > ZERO_USD)
            ),
        ),
        select(func.count())
        .select_from(SandboxInstance)
        .where(
            col(SandboxInstance.team_id) == team_id,
            col(SandboxInstance.settled_at).is_(None),
            (is_unfinalized_ebs_sql() | (col(SandboxInstance.ebs_cost_usd) > ZERO_USD)),
        ),
    ]
    for ai_model in (AiUsageEvent, A2AUsageEvent):
        checks.append(
            select(func.count())
            .select_from(ai_model)
            .where(
                col(ai_model.team_id) == team_id,
                col(ai_model.settled_at).is_(None),
                col(ai_model.estimated_cost_usd) > ZERO_USD,
            )
        )

    for stmt in checks:
        if int((await db.execute(stmt)).scalar_one() or 0) > 0:
            return True
    return False


async def get_team_usage_summary(
    db: AsyncSession, *, team_id: str
) -> TeamUsageSummaryResponse:
    """Returns team-level billing totals and per-circular summaries (including retained deleted circulars)."""
    await ensure_pricing_fresh(db)
    now = datetime.now(UTC)
    circulars = await fetch_rows(
        db, RegulatoryCircular, col(RegulatoryCircular.team_id) == team_id
    )
    sandboxes = await fetch_rows(
        db, SandboxInstance, col(SandboxInstance.team_id) == team_id
    )
    intervals = await fetch_rows(
        db, SandboxComputeInterval, col(SandboxComputeInterval.team_id) == team_id
    )
    ai_events = await fetch_rows(db, AiUsageEvent, col(AiUsageEvent.team_id) == team_id)
    a2a_events = await fetch_rows(
        db, A2AUsageEvent, col(A2AUsageEvent.team_id) == team_id
    )

    circular_by_id = {c.id: c for c in circulars}
    sandboxes_by_circ: dict[UUID, list[SandboxInstance]] = defaultdict(list)
    intervals_by_circ: dict[UUID, list[SandboxComputeInterval]] = defaultdict(list)
    ai_by_circ: dict[UUID, list[AiUsageEvent]] = defaultdict(list)

    all_ids: set[UUID] = set(circular_by_id.keys())
    for sb in sandboxes:
        sandboxes_by_circ[sb.billing_circular_id].append(sb)
        all_ids.add(sb.billing_circular_id)
    for iv in intervals:
        intervals_by_circ[iv.billing_circular_id].append(iv)
        all_ids.add(iv.billing_circular_id)
    for ev in ai_events:
        ai_by_circ[ev.billing_circular_id].append(ev)
        all_ids.add(ev.billing_circular_id)

    items: list[CircularBillingSummaryItem] = []
    team_compute = ZERO_USD
    team_ebs = ZERO_USD
    team_ai = ZERO_USD
    team_tokens = 0
    team_total = ZERO_USD
    team_outstanding = ZERO_USD
    team_settled = ZERO_USD

    for cid in sorted(all_ids, key=str):
        detail = _build_circular_usage_response(
            billing_circular_id=cid,
            circular=circular_by_id.get(cid),
            sandboxes=sandboxes_by_circ.get(cid, []),
            intervals=intervals_by_circ.get(cid, []),
            ai_events=ai_by_circ.get(cid, []),
            now=now,
        )
        team_compute += detail.ec2.compute_cost_usd
        team_ebs += detail.ec2.ebs_cost_usd
        team_ai += detail.ai.total_ai_cost_usd
        team_tokens += detail.ai.total_tokens
        team_total += detail.total_cost_usd
        team_outstanding += detail.outstanding_cost_usd
        team_settled += detail.settled_cost_usd
        items.append(
            CircularBillingSummaryItem(
                circular_id=cid,
                circular_deleted=detail.circular_deleted,
                circular_title=detail.circular_title,
                ec2_compute_cost_usd=detail.ec2.compute_cost_usd,
                ebs_cost_usd=detail.ec2.ebs_cost_usd,
                ai_cost_usd=detail.ai.total_ai_cost_usd,
                total_tokens=detail.ai.total_tokens,
                total_cost_usd=detail.total_cost_usd,
                outstanding_cost_usd=detail.outstanding_cost_usd,
                settled_cost_usd=detail.settled_cost_usd,
            )
        )

    a2a_breakdown, a2a_settled, a2a_outstanding = _build_ai_breakdown(a2a_events)
    team_ai += a2a_breakdown.total_ai_cost_usd
    team_tokens += a2a_breakdown.total_tokens
    team_total += a2a_breakdown.total_ai_cost_usd
    team_settled += a2a_settled
    team_outstanding += a2a_outstanding

    outstanding_flag = (
        team_outstanding > ZERO_USD
        or any(iv.settled_at is None and iv.ended_at is None for iv in intervals)
        or any(sb.settled_at is None and is_unfinalized_ebs(sb) for sb in sandboxes)
    )
    return TeamUsageSummaryResponse(
        team_id=team_id,
        ec2_compute_cost_usd=team_compute,
        ebs_cost_usd=team_ebs,
        ai_cost_usd=team_ai,
        a2a_ai_cost_usd=a2a_breakdown.total_ai_cost_usd,
        total_tokens=team_tokens,
        a2a_tokens=a2a_breakdown.total_tokens,
        total_cost_usd=team_total,
        outstanding_cost_usd=team_outstanding,
        settled_cost_usd=team_settled,
        has_outstanding_bills=outstanding_flag,
        circulars=items,
    )
