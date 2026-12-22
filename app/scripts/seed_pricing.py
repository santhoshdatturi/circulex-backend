from __future__ import annotations

import asyncio
import json
from decimal import Decimal
from pathlib import Path

from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from app.infrastructure.database import async_session_factory
from app.models.pricing import AiModelPricingRate, EbsPricingRate, Ec2PricingRate

SEED_FILE_PATH = Path(__file__).with_name("pricing_seed.json")


async def seed_pricing_tables(
    db: AsyncSession, *, seed_path: Path = SEED_FILE_PATH
) -> dict[str, int]:
    """
    Idempotently inserts missing active baseline rates from `pricing_seed.json` into the
    three `pricing.*` tables without overwriting existing active versions.
    """
    raw_json = await asyncio.to_thread(seed_path.read_text, encoding="utf-8")
    data = json.loads(raw_json)
    inserted = {"ec2": 0, "ebs": 0, "ai": 0}

    existing_ec2 = {
        (
            r.region.strip().lower(),
            r.instance_type.strip().lower(),
            r.os_type.strip().lower(),
            r.tenancy.strip().lower(),
        )
        for r in (
            await db.execute(
                select(Ec2PricingRate).where(col(Ec2PricingRate.is_active).is_(True))
            )
        )
        .scalars()
        .all()
    }
    for row in data.get("ec2", []):
        key = (
            str(row["region"]).strip().lower(),
            str(row["instance_type"]).strip().lower(),
            str(row.get("os_type", "linux")).strip().lower(),
            str(row.get("tenancy", "shared")).strip().lower(),
        )
        if key in existing_ec2:
            continue
        db.add(
            Ec2PricingRate(
                region=key[0],
                instance_type=key[1],
                os_type=key[2],
                tenancy=key[3],
                hourly_rate_usd=Decimal(str(row["hourly_rate_usd"])),
                min_billable_seconds=int(row.get("min_billable_seconds", 60)),
            )
        )
        existing_ec2.add(key)
        inserted["ec2"] += 1

    existing_ebs = {
        (r.region.strip().lower(), r.volume_type.strip().lower())
        for r in (
            await db.execute(
                select(EbsPricingRate).where(col(EbsPricingRate.is_active).is_(True))
            )
        )
        .scalars()
        .all()
    }
    for row in data.get("ebs", []):
        key = (
            str(row["region"]).strip().lower(),
            str(row["volume_type"]).strip().lower(),
        )
        if key in existing_ebs:
            continue
        db.add(
            EbsPricingRate(
                region=key[0],
                volume_type=key[1],
                gb_month_rate_usd=Decimal(str(row["gb_month_rate_usd"])),
            )
        )
        existing_ebs.add(key)
        inserted["ebs"] += 1

    existing_ai = {
        (r.provider.strip().lower(), r.model_id.strip().lower())
        for r in (
            await db.execute(
                select(AiModelPricingRate).where(
                    col(AiModelPricingRate.is_active).is_(True)
                )
            )
        )
        .scalars()
        .all()
    }
    for row in data.get("ai", []):
        key = (
            str(row.get("provider", "*")).strip().lower(),
            str(row["model_id"]).strip().lower(),
        )
        if key in existing_ai:
            continue
        db.add(
            AiModelPricingRate(
                provider=key[0],
                model_id=key[1],
                input_per_1m_usd=Decimal(str(row["input_per_1m_usd"])),
                output_per_1m_usd=Decimal(str(row["output_per_1m_usd"])),
                cached_input_per_1m_usd=Decimal(
                    str(row.get("cached_input_per_1m_usd", "0"))
                ),
                cache_write_per_1m_usd=Decimal(
                    str(row.get("cache_write_per_1m_usd", "0"))
                ),
            )
        )
        existing_ai.add(key)
        inserted["ai"] += 1

    await db.flush()
    return inserted


async def _main() -> None:
    async with async_session_factory() as session:
        counts = await seed_pricing_tables(session)
        await session.commit()
    print(f"Seeded pricing catalog: {counts}")


if __name__ == "__main__":
    asyncio.run(_main())
