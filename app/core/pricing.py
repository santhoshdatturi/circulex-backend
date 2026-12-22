from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Protocol, TypeVar

from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from app.core.config import settings
from app.models.pricing import AiModelPricingRate, EbsPricingRate, Ec2PricingRate

_USD_QUANT = Decimal("0.000001")
_RATE_QUANT = Decimal("0.000001")
_ONE_MILLION = Decimal(1000000)
_SECONDS_PER_HOUR = Decimal(3600)
_HOURS_PER_MONTH = Decimal(720)


@dataclass(frozen=True)
class Ec2RateEntry:
    hourly_rate_usd: Decimal
    min_billable_seconds: int


@dataclass(frozen=True)
class AiModelRateEntry:
    provider: str
    model_id: str
    input_per_1m_usd: Decimal
    output_per_1m_usd: Decimal
    cached_input_per_1m_usd: Decimal
    cache_write_per_1m_usd: Decimal


@dataclass(frozen=True)
class PricingCatalog:
    """In-memory snapshot of active pricing rows loaded from the `pricing` schema."""

    ec2_rates: dict[tuple[str, str, str, str], Ec2RateEntry]
    ebs_rates: dict[tuple[str, str], Decimal]
    ai_rates: dict[tuple[str, str], AiModelRateEntry]
    loaded_at: float


_catalog: PricingCatalog | None = None
_reload_lock = asyncio.Lock()


def _quantize_usd(value: Decimal) -> Decimal:
    return value.quantize(_USD_QUANT, rounding=ROUND_HALF_UP)


def _quantize_rate(value: Decimal) -> Decimal:
    return value.quantize(_RATE_QUANT, rounding=ROUND_HALF_UP)


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def clear_pricing_catalog() -> None:
    """Clears the in-memory pricing snapshot (primarily for test isolation)."""
    global _catalog
    _catalog = None


def get_pricing_catalog() -> PricingCatalog:
    """Returns the loaded PricingCatalog or raises if startup initialization has not run."""
    if _catalog is None:
        raise RuntimeError(
            "PricingCatalog is not loaded. Call load_pricing_catalog() at startup."
        )
    return _catalog


class _ActiveVersionedRate(Protocol):
    is_active: Any
    created_at: Any


_ModelT = TypeVar("_ModelT", bound=_ActiveVersionedRate)


async def _load_active_rows(
    db: AsyncSession, model: type[_ModelT], table_name: str
) -> list[_ModelT]:
    rows = list(
        (
            await db.execute(
                select(model)
                .where(col(model.is_active).is_(True))
                .order_by(col(model.created_at).desc())
            )
        )
        .scalars()
        .all()
    )
    if not rows:
        raise RuntimeError(
            f"Pricing table 'pricing.{table_name}' has no active rows. "
            "Run 'uv run python -m app.scripts.seed_pricing' before starting."
        )
    return rows


async def load_pricing_catalog(db: AsyncSession) -> PricingCatalog:
    """
    Loads the newest active rows (`is_active=True`) from `pricing.ec2_pricing_rates`,
    `pricing.ebs_pricing_rates`, and `pricing.ai_model_pricing_rates` into memory.
    Fails fast if any of the three tables has zero active rows.
    """
    global _catalog

    ec2_rows = await _load_active_rows(db, Ec2PricingRate, "ec2_pricing_rates")
    ebs_rows = await _load_active_rows(db, EbsPricingRate, "ebs_pricing_rates")
    ai_rows = await _load_active_rows(db, AiModelPricingRate, "ai_model_pricing_rates")

    ec2_map: dict[tuple[str, str, str, str], Ec2RateEntry] = {}
    for row in ec2_rows:
        key = (
            row.region.strip().lower(),
            row.instance_type.strip().lower(),
            row.os_type.strip().lower(),
            row.tenancy.strip().lower(),
        )
        ec2_map.setdefault(
            key,
            Ec2RateEntry(
                hourly_rate_usd=_quantize_rate(row.hourly_rate_usd),
                min_billable_seconds=max(0, int(row.min_billable_seconds)),
            ),
        )

    ebs_map: dict[tuple[str, str], Decimal] = {}
    for row in ebs_rows:
        key = (row.region.strip().lower(), row.volume_type.strip().lower())
        ebs_map.setdefault(key, _quantize_rate(row.gb_month_rate_usd))

    ai_map: dict[tuple[str, str], AiModelRateEntry] = {}
    for row in ai_rows:
        key = (row.provider.strip().lower(), row.model_id.strip().lower())
        ai_map.setdefault(
            key,
            AiModelRateEntry(
                provider=key[0],
                model_id=key[1],
                input_per_1m_usd=_quantize_rate(row.input_per_1m_usd),
                output_per_1m_usd=_quantize_rate(row.output_per_1m_usd),
                cached_input_per_1m_usd=_quantize_rate(row.cached_input_per_1m_usd),
                cache_write_per_1m_usd=_quantize_rate(row.cache_write_per_1m_usd),
            ),
        )

    catalog = PricingCatalog(
        ec2_rates=ec2_map,
        ebs_rates=ebs_map,
        ai_rates=ai_map,
        loaded_at=time.monotonic(),
    )
    _catalog = catalog
    return catalog


async def ensure_pricing_fresh(db: AsyncSession) -> PricingCatalog:
    """
    Ensures the in-memory PricingCatalog is loaded and refreshes it if its TTL has
    expired so separate worker processes observe DB pricing updates without restarts.
    """
    current = _catalog
    ttl = settings.PRICING_CACHE_TTL_SECONDS
    if current is not None and (time.monotonic() - current.loaded_at) < ttl:
        return current

    async with _reload_lock:
        current = _catalog
        if current is not None and (time.monotonic() - current.loaded_at) < ttl:
            return current
        return await load_pricing_catalog(db)


def get_ec2_rate_entry(
    instance_type: str,
    region: str,
    *,
    os_type: str = "linux",
    tenancy: str = "shared",
) -> Ec2RateEntry:
    """Resolves EC2 hourly rate and minimum billable seconds from the loaded catalog."""
    catalog = get_pricing_catalog()
    r = region.strip().lower()
    it = instance_type.strip().lower()
    os_norm = os_type.strip().lower()
    ten_norm = tenancy.strip().lower()

    candidates = (
        (r, it, os_norm, ten_norm),
        ("*", it, os_norm, ten_norm),
        (r, "*", os_norm, ten_norm),
        ("*", "*", os_norm, ten_norm),
        ("*", "*", "*", "*"),
    )
    for key in candidates:
        entry = catalog.ec2_rates.get(key)
        if entry is not None:
            return entry

    raise LookupError(
        f"No active EC2 pricing rate for region={region!r}, instance_type={instance_type!r}."
    )


def get_ec2_hourly_rate(
    instance_type: str,
    region: str,
    *,
    os_type: str = "linux",
    tenancy: str = "shared",
) -> Decimal:
    return get_ec2_rate_entry(
        instance_type, region, os_type=os_type, tenancy=tenancy
    ).hourly_rate_usd


def get_ebs_hourly_rate(
    *,
    volume_gb: int,
    volume_type: str,
    region: str = "*",
) -> Decimal:
    """Resolves hourly EBS cost (USD/hr) for the full attached volume."""
    gb = max(0, volume_gb)
    if gb == 0:
        return Decimal("0.000000")

    catalog = get_pricing_catalog()
    r = region.strip().lower()
    vt = volume_type.strip().lower()

    gb_month: Decimal | None = None
    for key in ((r, vt), ("*", vt), (r, "*"), ("*", "*")):
        gb_month = catalog.ebs_rates.get(key)
        if gb_month is not None:
            break

    if gb_month is None:
        raise LookupError(
            f"No active EBS pricing rate for region={region!r}, volume_type={volume_type!r}."
        )

    hourly = (Decimal(gb) * gb_month) / _HOURS_PER_MONTH
    return _quantize_rate(hourly)


def get_model_rate(model_id: str, *, provider: str | None = None) -> AiModelRateEntry:
    """
    Resolves active token pricing per 1M tokens for `(provider, model_id)` from the
    loaded catalog, supporting `<provider>/<model>` prefixes, longest-prefix matches,
    and `*` wildcard fallback.
    """
    catalog = get_pricing_catalog()
    normalized = model_id.strip().lower()
    if "/" in normalized:
        inferred_provider, bare = normalized.split("/", maxsplit=1)
    else:
        inferred_provider, bare = "", normalized

    prov = (provider or inferred_provider or "*").strip().lower()

    exact_candidates = [
        (prov, normalized),
        (prov, bare),
    ]
    if inferred_provider:
        exact_candidates.extend(
            [
                (inferred_provider, normalized),
                (inferred_provider, bare),
            ]
        )
    exact_candidates.extend(
        [
            ("*", normalized),
            ("*", bare),
        ]
    )
    for key in exact_candidates:
        entry = catalog.ai_rates.get(key)
        if entry is not None:
            return entry

    # Match any provider with the exact bare/normalized model_id when explicit provider
    # was omitted or only identifies a transport adapter (e.g. OpenAI-compatible proxy).
    for (_row_prov, row_model), entry in catalog.ai_rates.items():
        if row_model in (normalized, bare):
            return entry

    # Longest prefix match (excluding pure wildcard "*")
    allowed_providers = {prov, "*"}
    if inferred_provider:
        allowed_providers.add(inferred_provider)
    prefix_matches: list[tuple[int, int, AiModelRateEntry]] = []
    for (row_prov, row_model), entry in catalog.ai_rates.items():
        if row_model == "*":
            continue
        if prov != "*" and row_prov not in allowed_providers:
            continue
        if bare.startswith(row_model) or normalized.startswith(row_model):
            prov_rank = (
                2
                if row_prov == prov
                else (1 if inferred_provider and row_prov == inferred_provider else 0)
            )
            prefix_matches.append((prov_rank, len(row_model), entry))

    if prefix_matches:
        prefix_matches.sort(key=lambda item: (item[0], item[1]), reverse=True)
        return prefix_matches[0][2]

    for key in ((prov, "*"), ("*", "*")):
        entry = catalog.ai_rates.get(key)
        if entry is not None:
            return entry

    raise LookupError(
        f"No active AI pricing rate for provider={prov!r}, model_id={model_id!r}."
    )


def compute_ec2_interval_cost(
    started_at: datetime,
    ended_at: datetime,
    *,
    instance_type: str,
    region: str,
    os_type: str = "linux",
    tenancy: str = "shared",
) -> tuple[int, int, Decimal, Decimal]:
    """
    Computes `(duration_seconds, billable_seconds, hourly_rate_usd, estimated_cost_usd)`
    using the matched DB row's `hourly_rate_usd` and `min_billable_seconds`.
    """
    start_utc = _ensure_utc(started_at)
    end_utc = _ensure_utc(ended_at)
    raw_seconds = int((end_utc - start_utc).total_seconds())
    duration_seconds = max(0, raw_seconds)
    rate_entry = get_ec2_rate_entry(
        instance_type, region, os_type=os_type, tenancy=tenancy
    )
    billable_seconds = max(rate_entry.min_billable_seconds, duration_seconds)
    cost = _quantize_usd(
        (Decimal(billable_seconds) / _SECONDS_PER_HOUR) * rate_entry.hourly_rate_usd
    )
    return duration_seconds, billable_seconds, rate_entry.hourly_rate_usd, cost


def compute_ebs_cost(
    provisioned_at: datetime,
    ended_at: datetime,
    *,
    volume_gb: int,
    volume_type: str,
    region: str = "*",
) -> tuple[int, Decimal, Decimal]:
    """
    Computes `(duration_seconds, ebs_hourly_rate_usd, estimated_cost_usd)` for EBS
    storage from `provisioned_at` until `ended_at`.
    """
    start_utc = _ensure_utc(provisioned_at)
    end_utc = _ensure_utc(ended_at)
    duration_seconds = max(0, int((end_utc - start_utc).total_seconds()))
    hourly_rate = get_ebs_hourly_rate(
        volume_gb=volume_gb, volume_type=volume_type, region=region
    )
    cost = _quantize_usd((Decimal(duration_seconds) / _SECONDS_PER_HOUR) * hourly_rate)
    return duration_seconds, hourly_rate, cost


def compute_ai_event_cost(
    *,
    model_id: str,
    input_tokens: int,
    output_tokens: int,
    cached_input_tokens: int = 0,
    cache_write_tokens: int = 0,
    provider: str | None = None,
) -> tuple[Decimal, Decimal, Decimal, Decimal, Decimal]:
    """
    Computes `(input_rate_per_1m, output_rate_per_1m, cached_rate_per_1m,
    cache_write_rate_per_1m, estimated_cost_usd)`.
    """
    rate = get_model_rate(model_id, provider=provider)
    safe_cached_read = max(0, min(cached_input_tokens, input_tokens))
    remaining_after_read = max(0, input_tokens - safe_cached_read)
    safe_cache_write = max(0, min(cache_write_tokens, remaining_after_read))
    uncached_input = max(0, remaining_after_read - safe_cache_write)
    safe_output = max(0, output_tokens)

    in_rate = rate.input_per_1m_usd
    out_rate = rate.output_per_1m_usd
    cache_read_rate = rate.cached_input_per_1m_usd
    cache_write_rate = rate.cache_write_per_1m_usd

    cost = _quantize_usd(
        (Decimal(uncached_input) / _ONE_MILLION) * in_rate
        + (Decimal(safe_cached_read) / _ONE_MILLION) * cache_read_rate
        + (Decimal(safe_cache_write) / _ONE_MILLION) * cache_write_rate
        + (Decimal(safe_output) / _ONE_MILLION) * out_rate
    )
    return in_rate, out_rate, cache_read_rate, cache_write_rate, cost
