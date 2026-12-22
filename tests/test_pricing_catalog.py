from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from httpx import AsyncClient
from sqlalchemy import delete as sa_delete
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from app.core.config import settings
from app.core.pricing import (
    clear_pricing_catalog,
    compute_ai_event_cost,
    compute_ec2_interval_cost,
    ensure_pricing_fresh,
    get_ebs_hourly_rate,
    get_ec2_rate_entry,
    get_model_rate,
    load_pricing_catalog,
)
from app.models.pricing import AiModelPricingRate, EbsPricingRate, Ec2PricingRate
from app.scripts.seed_pricing import seed_pricing_tables


async def test_startup_fails_fast_when_any_pricing_table_is_empty(
    db_session: AsyncSession,
) -> None:
    clear_pricing_catalog()
    await db_session.execute(sa_delete(Ec2PricingRate))
    await db_session.commit()

    with pytest.raises(RuntimeError, match="ec2_pricing_rates"):
        await load_pricing_catalog(db_session)

    # Re-seed EC2 and clear AI -> fails on AI
    await seed_pricing_tables(db_session)
    await db_session.execute(sa_delete(AiModelPricingRate))
    await db_session.commit()
    with pytest.raises(RuntimeError, match="ai_model_pricing_rates"):
        await load_pricing_catalog(db_session)


async def test_seed_pricing_tables_is_idempotent(
    db_session: AsyncSession,
) -> None:
    # Already seeded by autouse fixture; running again inserts nothing
    second = await seed_pricing_tables(db_session)
    assert second == {"ec2": 0, "ebs": 0, "ai": 0}


async def test_pricing_resolution_across_regions_models_and_wildcards() -> None:
    # Regional EC2 vs wildcard region fallback vs wildcard instance fallback
    ap_south = get_ec2_rate_entry("t3.medium", "ap-south-1")
    assert ap_south.hourly_rate_usd == Decimal("0.044800")
    assert ap_south.min_billable_seconds == 60

    us_west = get_ec2_rate_entry("t3.medium", "us-west-2")
    assert us_west.hourly_rate_usd == Decimal("0.041600")

    unknown_instance = get_ec2_rate_entry("x99.super", "eu-west-1")
    assert unknown_instance.hourly_rate_usd == Decimal("0.050000")

    # Regional EBS vs wildcard region
    ebs_ap = get_ebs_hourly_rate(volume_gb=30, volume_type="gp3", region="ap-south-1")
    ebs_us = get_ebs_hourly_rate(volume_gb=30, volume_type="gp3", region="us-east-1")
    assert ebs_ap > ebs_us

    # AI provider/model resolution + prefix match + cache write billing
    claude = get_model_rate("anthropic/claude-sonnet-4-20250514")
    assert claude.provider == "anthropic"
    assert claude.model_id == "claude-sonnet-4"
    assert claude.cache_write_per_1m_usd == Decimal("3.750000")

    in_rate, out_rate, cache_read_rate, cache_write_rate, cost = compute_ai_event_cost(
        model_id="anthropic/claude-sonnet-4",
        input_tokens=1_000_000,
        output_tokens=100_000,
        cached_input_tokens=200_000,
        cache_write_tokens=100_000,
    )
    assert in_rate == Decimal("3.000000")
    assert out_rate == Decimal("15.000000")
    assert cache_read_rate == Decimal("0.300000")
    assert cache_write_rate == Decimal("3.750000")
    # 700k uncached * 3.00 (2.10) + 200k read * 0.30 (0.06) + 100k write * 3.75 (0.375) + 100k out * 15.00 (1.50) = 4.035
    assert cost == Decimal("4.035000")

    # Unknown model falls back to ("*", "*")
    unknown_ai = get_model_rate("custom-model-v99")
    assert unknown_ai.model_id == "*"

    # Seeded NVIDIA Nemotron model resolves cleanly, even when transport provider="openai"
    nemotron = get_model_rate("nvidia/nemotron-3.5-lightning-30b-a3b")
    assert nemotron.provider == "nvidia"
    assert nemotron.model_id == "nemotron-3.5-lightning-30b-a3b"
    assert nemotron.input_per_1m_usd == Decimal("0.060000")
    assert nemotron.output_per_1m_usd == Decimal("0.160000")

    nemotron_via_openai = get_model_rate(
        "nvidia/nemotron-3.5-lightning-30b-a3b", provider="openai"
    )
    assert nemotron_via_openai.provider == "nvidia"
    assert nemotron_via_openai.input_per_1m_usd == Decimal("0.060000")

    claude_via_openai = get_model_rate(
        "anthropic/claude-sonnet-4-20250514", provider="openai"
    )
    assert claude_via_openai.provider == "anthropic"
    assert claude_via_openai.model_id == "claude-sonnet-4"


async def test_pricing_api_versioning_auth_and_ttl_worker_refresh(
    client: AsyncClient,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    user_headers = {"Authorization": "Bearer mock-token-u1|t1|org:admin"}

    # Authenticated user can read active pricing catalog
    get_resp = await client.get("/v1/pricing", headers=user_headers)
    assert get_resp.status_code == 200
    body = get_resp.json()
    assert len(body["ec2_rates"]) > 0
    assert len(body["ebs_rates"]) > 0
    assert len(body["ai_rates"]) > 0

    # Unconfigured secret returns 503
    monkeypatch.setattr(settings, "PRICING_ADMIN_SECRET", "")
    unconfigured = await client.post(
        "/v1/pricing/ec2",
        headers={"Authorization": "Bearer some-secret"},
        json={
            "region": "ap-south-1",
            "instance_type": "t3.medium",
            "hourly_rate_usd": "0.050000",
        },
    )
    assert unconfigured.status_code == 503

    # Configure secret; wrong secret returns 401
    monkeypatch.setattr(settings, "PRICING_ADMIN_SECRET", "ops-pricing-secret")
    bad_auth = await client.post(
        "/v1/pricing/ec2",
        headers={"Authorization": "Bearer wrong-secret"},
        json={
            "region": "ap-south-1",
            "instance_type": "t3.medium",
            "hourly_rate_usd": "0.050000",
        },
    )
    assert bad_auth.status_code == 401

    ops_headers = {"Authorization": "Bearer ops-pricing-secret"}

    # Publish new EC2 rate version -> deactivates old active row & updates API cache
    ec2_post = await client.post(
        "/v1/pricing/ec2",
        headers=ops_headers,
        json={
            "region": "ap-south-1",
            "instance_type": "t3.medium",
            "os_type": "linux",
            "tenancy": "shared",
            "hourly_rate_usd": "0.055000",
            "min_billable_seconds": 120,
        },
    )
    assert ec2_post.status_code == 201
    assert Decimal(ec2_post.json()["hourly_rate_usd"]) == Decimal("0.055000")
    assert ec2_post.json()["is_active"] is True

    ec2_history = list(
        (
            await db_session.execute(
                select(Ec2PricingRate)
                .where(
                    col(Ec2PricingRate.region) == "ap-south-1",
                    col(Ec2PricingRate.instance_type) == "t3.medium",
                )
                .order_by(col(Ec2PricingRate.created_at).asc())
            )
        )
        .scalars()
        .all()
    )
    assert len(ec2_history) == 2
    assert ec2_history[0].is_active is False
    assert ec2_history[1].is_active is True

    # Immediate lookup uses new rate + new min_billable_seconds
    t0 = datetime.now(UTC) - timedelta(seconds=30)
    _, billable_s, rate, cost = compute_ec2_interval_cost(
        t0,
        t0 + timedelta(seconds=30),
        instance_type="t3.medium",
        region="ap-south-1",
    )
    assert billable_s == 120
    assert rate == Decimal("0.055000")
    assert cost > Decimal(0)

    # Publish new EBS & AI rate versions
    ebs_post = await client.post(
        "/v1/pricing/ebs",
        headers=ops_headers,
        json={
            "region": "ap-south-1",
            "volume_type": "gp3",
            "gb_month_rate_usd": "0.100000",
        },
    )
    assert ebs_post.status_code == 201
    assert Decimal(ebs_post.json()["gb_month_rate_usd"]) == Decimal("0.100000")

    ai_post = await client.post(
        "/v1/pricing/ai",
        headers=ops_headers,
        json={
            "provider": "openai",
            "model_id": "gpt-4.1",
            "input_per_1m_usd": "2.500000",
            "output_per_1m_usd": "10.000000",
            "cached_input_per_1m_usd": "0.625000",
            "cache_write_per_1m_usd": "0.000000",
        },
    )
    assert ai_post.status_code == 201
    assert get_model_rate("gpt-4.1", provider="openai").input_per_1m_usd == Decimal(
        "2.500000"
    )

    # Simulate direct DB update in another process + expired TTL -> ensure_pricing_fresh reloads
    db_session.add(
        EbsPricingRate(
            region="ap-south-1",
            volume_type="gp3",
            gb_month_rate_usd=Decimal("0.144000"),
            is_active=True,
            created_at=datetime.now(UTC) + timedelta(seconds=1),
        )
    )
    await db_session.commit()
    monkeypatch.setattr(settings, "PRICING_CACHE_TTL_SECONDS", 0)
    await ensure_pricing_fresh(db_session)
    # 30 GB * 0.144 / 720 = 0.006000
    assert get_ebs_hourly_rate(
        volume_gb=30, volume_type="gp3", region="ap-south-1"
    ) == Decimal("0.006000")

    reload_resp = await client.post("/v1/pricing/reload", headers=ops_headers)
    assert reload_resp.status_code == 200
    assert reload_resp.json()["ec2_count"] > 0

    # Negative rates are rejected with 422
    neg_ec2 = await client.post(
        "/v1/pricing/ec2",
        headers=ops_headers,
        json={
            "region": "ap-south-1",
            "instance_type": "t3.medium",
            "hourly_rate_usd": "-0.010000",
        },
    )
    assert neg_ec2.status_code == 422

    neg_ai = await client.post(
        "/v1/pricing/ai",
        headers=ops_headers,
        json={
            "provider": "openai",
            "model_id": "gpt-4.1",
            "input_per_1m_usd": "-1.000000",
            "output_per_1m_usd": "10.000000",
        },
    )
    assert neg_ai.status_code == 422
