from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, TypeVar
from uuid import UUID

from sqlalchemy import delete as sa_delete
from sqlalchemy import func
from sqlalchemy import update as sa_update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import SQLModel, col, select

from app.core.errors import CircularNotFound
from app.core.pricing import (
    compute_ai_event_cost,
    compute_ebs_cost,
    compute_ec2_interval_cost,
    ensure_pricing_fresh,
    get_ebs_hourly_rate,
    get_ec2_hourly_rate,
)
from app.models.circular import RegulatoryCircular
from app.models.sandbox import SandboxInstance, SandboxStatus
from app.models.usage import (
    AiUsageBreakdown,
    AiUsageEvent,
    AiUsageModelSummary,
    AiUsageStageSummary,
    CircularBillingSummaryItem,
    CircularUsageResponse,
    ComputeIntervalRead,
    Ec2UsageBreakdown,
    SandboxAiUsageItem,
    SandboxBillingRead,
    SandboxComputeInterval,
    SettleTeamBillsResponse,
    TeamUsageSummaryResponse,
)

_ZERO = Decimal("0.000000")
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
    estimated_cost_usd: Decimal = _ZERO

    def add(self, ev: AiUsageEvent) -> None:
        self.calls += 1
        self.input_tokens += ev.input_tokens
        self.output_tokens += ev.output_tokens
        self.cached_input_tokens += ev.cached_input_tokens
        self.total_tokens += ev.total_tokens
        self.estimated_cost_usd += ev.estimated_cost_usd


async def _fetch_rows(
    db: AsyncSession, model: type[_RowT], *filters: Any
) -> list[_RowT]:
    return list((await db.execute(select(model).where(*filters))).scalars().all())


def _is_unfinalized_ebs_sql() -> Any:
    """SQL predicate for sandboxes whose EBS storage has not yet been finalized."""
    return col(SandboxInstance.terminated_at).is_(None) & (
        col(SandboxInstance.status).in_(_ACTIVE_BILLABLE_SANDBOX_STATUSES)
        | col(SandboxInstance.provisioned_at).is_not(None)
    )


def _is_unfinalized_ebs(sandbox: SandboxInstance) -> bool:
    return sandbox.terminated_at is None and (
        sandbox.status in _ACTIVE_BILLABLE_SANDBOX_STATUSES
        or sandbox.provisioned_at is not None
    )


async def open_compute_interval(
    db: AsyncSession,
    *,
    sandbox: SandboxInstance,
    started_at: datetime | None = None,
) -> SandboxComputeInterval:
    """
    Opens a new EC2 compute interval for `sandbox` unless an open interval already
    exists (idempotent across Temporal activity retries).
    """
    existing_open = (
        (
            await db.execute(
                select(SandboxComputeInterval)
                .where(
                    col(SandboxComputeInterval.sandbox_id) == sandbox.id,
                    col(SandboxComputeInterval.ended_at).is_(None),
                )
                .order_by(col(SandboxComputeInterval.started_at).desc())
            )
        )
        .scalars()
        .first()
    )
    if existing_open is not None:
        return existing_open

    await ensure_pricing_fresh(db)
    now = started_at or datetime.now(UTC)
    interval = SandboxComputeInterval(
        team_id=sandbox.team_id,
        circular_id=sandbox.circular_id,
        billing_circular_id=sandbox.billing_circular_id,
        circular_title=sandbox.circular_title,
        sandbox_id=sandbox.id,
        ec2_instance_id=sandbox.ec2_instance_id,
        instance_type=sandbox.instance_type,
        region=sandbox.region,
        started_at=now,
        hourly_rate_usd=get_ec2_hourly_rate(sandbox.instance_type, sandbox.region),
        estimated_cost_usd=_ZERO,
        created_at=now,
        updated_at=now,
    )
    db.add(interval)
    await db.flush()
    return interval


async def close_open_compute_intervals(
    db: AsyncSession,
    *,
    sandbox: SandboxInstance,
    ended_at: datetime | None = None,
) -> list[SandboxComputeInterval]:
    """Closes any open EC2 compute intervals for `sandbox` and stamps their cost."""
    open_intervals = await _fetch_rows(
        db,
        SandboxComputeInterval,
        col(SandboxComputeInterval.sandbox_id) == sandbox.id,
        col(SandboxComputeInterval.ended_at).is_(None),
    )
    if not open_intervals:
        return []

    await ensure_pricing_fresh(db)
    now = ended_at or datetime.now(UTC)
    for interval in open_intervals:
        duration_s, billable_s, hourly_rate, cost = compute_ec2_interval_cost(
            interval.started_at,
            now,
            instance_type=interval.instance_type,
            region=interval.region,
        )
        interval.ended_at = now
        interval.duration_seconds = duration_s
        interval.billable_seconds = billable_s
        interval.hourly_rate_usd = hourly_rate
        interval.estimated_cost_usd = cost
        interval.updated_at = now
        db.add(interval)

    await db.flush()
    return open_intervals


async def finalize_sandbox_ebs_cost(
    db: AsyncSession,
    *,
    sandbox: SandboxInstance,
    terminated_at: datetime | None = None,
) -> SandboxInstance:
    """Computes and persists EBS storage cost from `provisioned_at` to `terminated_at`."""
    await ensure_pricing_fresh(db)
    now = terminated_at or datetime.now(UTC)
    sandbox.terminated_at = now
    if sandbox.provisioned_at is not None:
        _, hourly_rate, cost = compute_ebs_cost(
            sandbox.provisioned_at,
            now,
            volume_gb=sandbox.ebs_volume_gb,
            volume_type=sandbox.ebs_volume_type,
            region=sandbox.region,
        )
        sandbox.ebs_hourly_rate_usd = hourly_rate
        sandbox.ebs_cost_usd = cost
    else:
        sandbox.ebs_hourly_rate_usd = get_ebs_hourly_rate(
            volume_gb=sandbox.ebs_volume_gb,
            volume_type=sandbox.ebs_volume_type,
            region=sandbox.region,
        )
        sandbox.ebs_cost_usd = _ZERO
    sandbox.updated_at = now
    db.add(sandbox)
    await db.flush()
    return sandbox


async def ingest_ai_usage_events(
    db: AsyncSession,
    *,
    circular_id: UUID,
    team_id: str,
    events: list[SandboxAiUsageItem],
) -> tuple[int, int]:
    """
    Idempotently records LLM usage events for `circular_id`, computing USD costs
    server-side from the pricing catalog. Returns `(recorded_count, duplicate_count)`.
    """
    if not events:
        return 0, 0

    deduped_items: list[SandboxAiUsageItem] = []
    seen_batch_keys: set[str] = set()
    batch_duplicates = 0
    for item in events:
        if item.idempotency_key in seen_batch_keys:
            batch_duplicates += 1
            continue
        seen_batch_keys.add(item.idempotency_key)
        deduped_items.append(item)

    existing_keys = set(
        (
            await db.execute(
                select(col(AiUsageEvent.idempotency_key)).where(
                    col(AiUsageEvent.idempotency_key).in_(list(seen_batch_keys))
                )
            )
        )
        .scalars()
        .all()
    )

    circular = (
        await db.execute(
            select(RegulatoryCircular).where(
                col(RegulatoryCircular.id) == circular_id,
                col(RegulatoryCircular.team_id) == team_id,
            )
        )
    ).scalar_one_or_none()
    latest_sandbox = (
        (
            await db.execute(
                select(SandboxInstance)
                .where(
                    col(SandboxInstance.billing_circular_id) == circular_id,
                    col(SandboxInstance.team_id) == team_id,
                )
                .order_by(
                    col(SandboxInstance.attempt_number).desc(),
                    col(SandboxInstance.created_at).desc(),
                )
            )
        )
        .scalars()
        .first()
    )
    circular_title = (
        circular.title
        if circular is not None
        else (latest_sandbox.circular_title if latest_sandbox is not None else None)
    )
    linked_circular_id = circular.id if circular is not None else None

    now = datetime.now(UTC)
    await ensure_pricing_fresh(db)

    pending_rows: list[AiUsageEvent] = []
    db_duplicates = 0
    for item in deduped_items:
        if item.idempotency_key in existing_keys:
            db_duplicates += 1
            continue

        in_rate, out_rate, cache_rate, cache_write_rate, est_cost = (
            compute_ai_event_cost(
                model_id=item.model_id,
                input_tokens=item.input_tokens,
                output_tokens=item.output_tokens,
                cached_input_tokens=item.cached_input_tokens,
                cache_write_tokens=item.cache_write_tokens,
                provider=item.provider,
            )
        )
        pending_rows.append(
            AiUsageEvent(
                team_id=team_id,
                circular_id=linked_circular_id,
                billing_circular_id=circular_id,
                circular_title=circular_title,
                idempotency_key=item.idempotency_key,
                pipeline_phase=item.pipeline_phase,
                stage=item.stage,
                model_id=item.model_id,
                provider=item.provider,
                input_tokens=item.input_tokens,
                output_tokens=item.output_tokens,
                cached_input_tokens=item.cached_input_tokens,
                cache_write_tokens=item.cache_write_tokens,
                total_tokens=item.total_tokens,
                input_rate_per_1m_usd=in_rate,
                output_rate_per_1m_usd=out_rate,
                cached_input_rate_per_1m_usd=cache_rate,
                cache_write_rate_per_1m_usd=cache_write_rate,
                estimated_cost_usd=est_cost,
                created_at=now,
            )
        )

    if not pending_rows:
        return 0, batch_duplicates + db_duplicates

    recorded = 0
    try:
        async with db.begin_nested():
            db.add_all(pending_rows)
            await db.flush()
        recorded = len(pending_rows)
    except IntegrityError:
        for row in pending_rows:
            try:
                async with db.begin_nested():
                    db.add(row)
                    await db.flush()
                recorded += 1
            except IntegrityError:
                db_duplicates += 1

    return recorded, batch_duplicates + db_duplicates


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
    intervals_by_sandbox: dict[UUID, list[ComputeIntervalRead]] = defaultdict(list)
    interval_reads: list[ComputeIntervalRead] = []
    total_compute_seconds = 0
    total_billable_seconds = 0
    compute_cost = _ZERO
    settled_cost = _ZERO
    outstanding_cost = _ZERO

    for iv in sorted(intervals, key=lambda row: row.started_at):
        dur_s, bill_s, rate, cost, is_live = _effective_interval_metrics(iv, now=now)
        total_compute_seconds += dur_s
        total_billable_seconds += bill_s
        compute_cost += cost
        if iv.settled_at is not None:
            settled_cost += cost
        else:
            outstanding_cost += cost

        read_iv = ComputeIntervalRead(
            id=iv.id,
            sandbox_id=iv.sandbox_id,
            ec2_instance_id=iv.ec2_instance_id,
            instance_type=iv.instance_type,
            region=iv.region,
            started_at=iv.started_at,
            ended_at=iv.ended_at,
            duration_seconds=dur_s,
            billable_seconds=bill_s,
            hourly_rate_usd=rate,
            estimated_cost_usd=cost,
            is_live=is_live,
            settled_at=iv.settled_at,
        )
        intervals_by_sandbox[iv.sandbox_id].append(read_iv)
        interval_reads.append(read_iv)

    ebs_cost = _ZERO
    sandbox_reads: list[SandboxBillingRead] = []
    for sb in sorted(sandboxes, key=lambda row: (row.attempt_number, row.created_at)):
        sb_ebs = _effective_ebs_cost(sb, now=now)
        ebs_cost += sb_ebs
        if sb.settled_at is not None:
            settled_cost += sb_ebs
        else:
            outstanding_cost += sb_ebs

        sb_intervals = intervals_by_sandbox.get(sb.id, [])
        sandbox_reads.append(
            SandboxBillingRead(
                sandbox_id=sb.id,
                attempt_number=sb.attempt_number,
                ec2_instance_id=sb.ec2_instance_id,
                instance_type=sb.instance_type,
                region=sb.region,
                status=str(sb.status),
                ebs_volume_gb=sb.ebs_volume_gb,
                ebs_volume_type=sb.ebs_volume_type,
                ebs_cost_usd=sb_ebs,
                compute_cost_usd=sum(
                    (i.estimated_cost_usd for i in sb_intervals), start=_ZERO
                ),
                active_seconds=sum(i.duration_seconds for i in sb_intervals),
                billable_seconds=sum(i.billable_seconds for i in sb_intervals),
                provisioned_at=sb.provisioned_at,
                terminated_at=sb.terminated_at,
                settled_at=sb.settled_at,
            )
        )

    breakdown = Ec2UsageBreakdown(
        total_compute_seconds=total_compute_seconds,
        total_billable_seconds=total_billable_seconds,
        compute_cost_usd=compute_cost,
        ebs_cost_usd=ebs_cost,
        total_ec2_cost_usd=compute_cost + ebs_cost,
        sandboxes=sandbox_reads,
        intervals=interval_reads,
    )
    return breakdown, settled_cost, outstanding_cost


def _build_ai_breakdown(
    ai_events: list[AiUsageEvent],
) -> tuple[AiUsageBreakdown, Decimal, Decimal]:
    by_stage_map: dict[tuple[str, str], _AiUsageAccumulator] = defaultdict(
        _AiUsageAccumulator
    )
    by_model_map: dict[str, _AiUsageAccumulator] = defaultdict(_AiUsageAccumulator)
    total_input = 0
    total_output = 0
    total_cached = 0
    total_tokens = 0
    ai_cost = _ZERO
    settled_cost = _ZERO
    outstanding_cost = _ZERO

    for ev in ai_events:
        total_input += ev.input_tokens
        total_output += ev.output_tokens
        total_cached += ev.cached_input_tokens
        total_tokens += ev.total_tokens
        ai_cost += ev.estimated_cost_usd
        if ev.settled_at is not None:
            settled_cost += ev.estimated_cost_usd
        else:
            outstanding_cost += ev.estimated_cost_usd
        by_stage_map[(ev.pipeline_phase, ev.stage)].add(ev)
        by_model_map[ev.model_id].add(ev)

    breakdown = AiUsageBreakdown(
        total_calls=len(ai_events),
        total_input_tokens=total_input,
        total_output_tokens=total_output,
        total_cached_input_tokens=total_cached,
        total_tokens=total_tokens,
        total_ai_cost_usd=ai_cost,
        by_stage=[
            AiUsageStageSummary(
                pipeline_phase=phase,
                stage=stage,
                calls=acc.calls,
                input_tokens=acc.input_tokens,
                output_tokens=acc.output_tokens,
                cached_input_tokens=acc.cached_input_tokens,
                total_tokens=acc.total_tokens,
                estimated_cost_usd=acc.estimated_cost_usd,
            )
            for (phase, stage), acc in sorted(by_stage_map.items())
        ],
        by_model=[
            AiUsageModelSummary(
                model_id=model_id,
                calls=acc.calls,
                input_tokens=acc.input_tokens,
                output_tokens=acc.output_tokens,
                cached_input_tokens=acc.cached_input_tokens,
                total_tokens=acc.total_tokens,
                estimated_cost_usd=acc.estimated_cost_usd,
            )
            for model_id, acc in sorted(by_model_map.items())
        ],
    )
    return breakdown, settled_cost, outstanding_cost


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
    sandboxes = await _fetch_rows(
        db,
        SandboxInstance,
        col(SandboxInstance.billing_circular_id) == circular_id,
        col(SandboxInstance.team_id) == team_id,
    )
    intervals = await _fetch_rows(
        db,
        SandboxComputeInterval,
        col(SandboxComputeInterval.billing_circular_id) == circular_id,
        col(SandboxComputeInterval.team_id) == team_id,
    )
    ai_events = await _fetch_rows(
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
    unfinalized EBS costs, or unsettled AI usage events.
    """
    checks = (
        select(func.count())
        .select_from(SandboxComputeInterval)
        .where(
            col(SandboxComputeInterval.team_id) == team_id,
            col(SandboxComputeInterval.settled_at).is_(None),
            (
                col(SandboxComputeInterval.ended_at).is_(None)
                | (col(SandboxComputeInterval.estimated_cost_usd) > _ZERO)
            ),
        ),
        select(func.count())
        .select_from(SandboxInstance)
        .where(
            col(SandboxInstance.team_id) == team_id,
            col(SandboxInstance.settled_at).is_(None),
            (_is_unfinalized_ebs_sql() | (col(SandboxInstance.ebs_cost_usd) > _ZERO)),
        ),
        select(func.count())
        .select_from(AiUsageEvent)
        .where(
            col(AiUsageEvent.team_id) == team_id,
            col(AiUsageEvent.settled_at).is_(None),
            col(AiUsageEvent.estimated_cost_usd) > _ZERO,
        ),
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
    circulars = await _fetch_rows(
        db, RegulatoryCircular, col(RegulatoryCircular.team_id) == team_id
    )
    sandboxes = await _fetch_rows(
        db, SandboxInstance, col(SandboxInstance.team_id) == team_id
    )
    intervals = await _fetch_rows(
        db, SandboxComputeInterval, col(SandboxComputeInterval.team_id) == team_id
    )
    ai_events = await _fetch_rows(
        db, AiUsageEvent, col(AiUsageEvent.team_id) == team_id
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
    team_compute = _ZERO
    team_ebs = _ZERO
    team_ai = _ZERO
    team_tokens = 0
    team_total = _ZERO
    team_outstanding = _ZERO
    team_settled = _ZERO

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

    outstanding_flag = (
        team_outstanding > _ZERO
        or any(iv.settled_at is None and iv.ended_at is None for iv in intervals)
        or any(sb.settled_at is None and _is_unfinalized_ebs(sb) for sb in sandboxes)
    )
    return TeamUsageSummaryResponse(
        team_id=team_id,
        ec2_compute_cost_usd=team_compute,
        ebs_cost_usd=team_ebs,
        ai_cost_usd=team_ai,
        total_tokens=team_tokens,
        total_cost_usd=team_total,
        outstanding_cost_usd=team_outstanding,
        settled_cost_usd=team_settled,
        has_outstanding_bills=outstanding_flag,
        circulars=items,
    )


async def settle_team_bills(
    db: AsyncSession, *, team_id: str
) -> SettleTeamBillsResponse:
    """
    Marks closed compute intervals, finalized EBS sandbox charges, and AI usage
    events for `team_id` as settled. Active/unfinalized resources remain unsettled.
    """
    now = datetime.now(UTC)
    settled_amount = _ZERO

    intervals = await _fetch_rows(
        db,
        SandboxComputeInterval,
        col(SandboxComputeInterval.team_id) == team_id,
        col(SandboxComputeInterval.settled_at).is_(None),
        col(SandboxComputeInterval.ended_at).is_not(None),
    )
    for iv in intervals:
        iv.settled_at = now
        iv.updated_at = now
        settled_amount += iv.estimated_cost_usd
        db.add(iv)

    sandboxes = await _fetch_rows(
        db,
        SandboxInstance,
        col(SandboxInstance.team_id) == team_id,
        col(SandboxInstance.settled_at).is_(None),
        ~_is_unfinalized_ebs_sql(),
    )
    for sb in sandboxes:
        sb.settled_at = now
        sb.updated_at = now
        settled_amount += sb.ebs_cost_usd
        db.add(sb)

    ai_events = await _fetch_rows(
        db,
        AiUsageEvent,
        col(AiUsageEvent.team_id) == team_id,
        col(AiUsageEvent.settled_at).is_(None),
    )
    for ev in ai_events:
        ev.settled_at = now
        settled_amount += ev.estimated_cost_usd
        db.add(ev)

    await db.flush()
    summary = await get_team_usage_summary(db, team_id=team_id)
    return SettleTeamBillsResponse(
        team_id=team_id,
        settled_intervals=len(intervals),
        settled_sandboxes=len(sandboxes),
        settled_ai_events=len(ai_events),
        settled_amount_usd=settled_amount,
        remaining_outstanding_cost_usd=summary.outstanding_cost_usd,
    )


async def detach_circular_billing_records(
    db: AsyncSession,
    *,
    circular_id: UUID,
    team_id: str,
    circular_title: str,
) -> None:
    """
    Detaches nullable `circular_id` FKs on billing tables before circular deletion
    while preserving `billing_circular_id` and `circular_title`.
    """
    for billing_model in (SandboxInstance, SandboxComputeInterval, AiUsageEvent):
        await db.execute(
            sa_update(billing_model)
            .where(
                col(billing_model.billing_circular_id) == circular_id,
                col(billing_model.team_id) == team_id,
            )
            .values(circular_id=None, circular_title=circular_title)
        )


async def delete_team_billing_records(db: AsyncSession, *, team_id: str) -> None:
    """Deletes all billing rows for `team_id` in FK-safe order."""
    for billing_model in (AiUsageEvent, SandboxComputeInterval, SandboxInstance):
        await db.execute(
            sa_delete(billing_model).where(col(billing_model.team_id) == team_id)
        )
