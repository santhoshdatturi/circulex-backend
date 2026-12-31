from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from typing import TypeVar
from uuid import UUID

from sqlalchemy import delete as sa_delete
from sqlalchemy import update as sa_update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from app.core.pricing import (
    compute_ai_event_cost,
    compute_ebs_cost,
    compute_ec2_interval_cost,
    ensure_pricing_fresh,
    get_ebs_hourly_rate,
    get_ec2_hourly_rate,
)
from app.models.circular import RegulatoryCircular
from app.models.sandbox import SandboxInstance
from app.models.usage import (
    A2AUsageEvent,
    AiUsageEvent,
    SandboxAiUsageItem,
    SandboxComputeInterval,
    SettleTeamBillsResponse,
)
from app.services import auth_service
from app.services.usage_reporting_service import (
    ZERO_USD,
    fetch_rows,
    get_team_usage_summary,
    is_unfinalized_ebs_sql,
)

_AiEventT = TypeVar("_AiEventT", AiUsageEvent, A2AUsageEvent)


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
        estimated_cost_usd=ZERO_USD,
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
    open_intervals = await fetch_rows(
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
        sandbox.ebs_cost_usd = ZERO_USD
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


async def record_a2a_usage_event(
    db: AsyncSession,
    *,
    team_id: str,
    user_id: str,
    task_id: str,
    model_id: str,
    provider: str | None = None,
    input_tokens: int = 0,
    output_tokens: int = 0,
    cached_input_tokens: int = 0,
    total_tokens: int | None = None,
) -> A2AUsageEvent:
    """Records a team-billed LLM usage event for an authenticated A2A routing call."""
    await ensure_pricing_fresh(db)

    safe_in = max(0, int(input_tokens))
    safe_out = max(0, int(output_tokens))
    safe_cached = max(0, min(int(cached_input_tokens), safe_in))
    safe_total = (
        max(0, int(total_tokens)) if total_tokens is not None else safe_in + safe_out
    )

    in_rate, out_rate, cache_rate, _, est_cost = compute_ai_event_cost(
        model_id=model_id,
        input_tokens=safe_in,
        output_tokens=safe_out,
        cached_input_tokens=safe_cached,
        provider=provider,
    )
    now = datetime.now(UTC)

    def _build_event() -> A2AUsageEvent:
        return A2AUsageEvent(
            team_id=team_id,
            user_id=user_id,
            task_id=task_id,
            model_id=model_id[:160],
            provider=provider[:64] if provider else None,
            input_tokens=safe_in,
            output_tokens=safe_out,
            cached_input_tokens=safe_cached,
            total_tokens=safe_total,
            input_rate_per_1m_usd=in_rate,
            output_rate_per_1m_usd=out_rate,
            cached_input_rate_per_1m_usd=cache_rate,
            estimated_cost_usd=est_cost,
            created_at=now,
        )

    event = _build_event()
    try:
        async with db.begin_nested():
            db.add(event)
            await db.flush()
    except IntegrityError:
        await auth_service.ensure_user_and_team_exist(
            db, user_id=user_id, team_id=team_id
        )
        event = _build_event()
        db.add(event)
        await db.flush()

    return event


async def _settle_ai_ledger(
    db: AsyncSession,
    model: type[_AiEventT],
    *,
    team_id: str,
    now: datetime,
) -> tuple[int, Decimal]:
    events = await fetch_rows(
        db,
        model,
        col(model.team_id) == team_id,
        col(model.settled_at).is_(None),
    )
    settled_amount = ZERO_USD
    for ev in events:
        ev.settled_at = now
        settled_amount += ev.estimated_cost_usd
        db.add(ev)
    return len(events), settled_amount


async def settle_team_bills(
    db: AsyncSession, *, team_id: str
) -> SettleTeamBillsResponse:
    """
    Marks closed compute intervals, finalized EBS sandbox charges, circular AI usage,
    and A2A usage events for `team_id` as settled. Active/unfinalized resources remain unsettled.
    """
    now = datetime.now(UTC)
    settled_amount = ZERO_USD

    intervals = await fetch_rows(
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

    sandboxes = await fetch_rows(
        db,
        SandboxInstance,
        col(SandboxInstance.team_id) == team_id,
        col(SandboxInstance.settled_at).is_(None),
        ~is_unfinalized_ebs_sql(),
    )
    for sb in sandboxes:
        sb.settled_at = now
        sb.updated_at = now
        settled_amount += sb.ebs_cost_usd
        db.add(sb)

    settled_circular_ai, circular_ai_amount = await _settle_ai_ledger(
        db, AiUsageEvent, team_id=team_id, now=now
    )
    settled_a2a_ai, a2a_ai_amount = await _settle_ai_ledger(
        db, A2AUsageEvent, team_id=team_id, now=now
    )
    settled_amount += circular_ai_amount + a2a_ai_amount

    await db.flush()
    summary = await get_team_usage_summary(db, team_id=team_id)
    return SettleTeamBillsResponse(
        team_id=team_id,
        settled_intervals=len(intervals),
        settled_sandboxes=len(sandboxes),
        settled_ai_events=settled_circular_ai + settled_a2a_ai,
        settled_a2a_events=settled_a2a_ai,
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
    for billing_model in (
        A2AUsageEvent,
        AiUsageEvent,
        SandboxComputeInterval,
        SandboxInstance,
    ):
        await db.execute(
            sa_delete(billing_model).where(col(billing_model.team_id) == team_id)
        )
