"""add_pricing_and_usage_billing

Revision ID: c8646a0cc496
Revises: a1b2c3d4e5f6
Create Date: 2026-12-22 19:00:18.661568

"""

from typing import Sequence, Union

import sqlalchemy as sa
import sqlmodel
import sqlmodel.sql.sqltypes
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "c8646a0cc496"
down_revision: Union[str, Sequence[str], None] = "a1b2c3d4e5f6"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        op.execute("CREATE SCHEMA IF NOT EXISTS pricing")

    op.create_table(
        "ai_model_pricing_rates",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column(
            "provider", sqlmodel.sql.sqltypes.AutoString(length=64), nullable=False
        ),
        sa.Column(
            "model_id", sqlmodel.sql.sqltypes.AutoString(length=160), nullable=False
        ),
        sa.Column(
            "input_per_1m_usd", sa.Numeric(precision=12, scale=6), nullable=False
        ),
        sa.Column(
            "output_per_1m_usd", sa.Numeric(precision=12, scale=6), nullable=False
        ),
        sa.Column(
            "cached_input_per_1m_usd", sa.Numeric(precision=12, scale=6), nullable=False
        ),
        sa.Column(
            "cache_write_per_1m_usd", sa.Numeric(precision=12, scale=6), nullable=False
        ),
        sa.Column("is_active", sa.Boolean(), nullable=False),
        sa.Column("created_at", sqlmodel.sql.sqltypes.UTCDateTime(), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        schema="pricing",
    )
    op.create_index(
        op.f("ix_pricing_ai_model_pricing_rates_id"),
        "ai_model_pricing_rates",
        ["id"],
        unique=False,
        schema="pricing",
    )
    op.create_index(
        op.f("ix_pricing_ai_model_pricing_rates_is_active"),
        "ai_model_pricing_rates",
        ["is_active"],
        unique=False,
        schema="pricing",
    )
    op.create_index(
        op.f("ix_pricing_ai_model_pricing_rates_model_id"),
        "ai_model_pricing_rates",
        ["model_id"],
        unique=False,
        schema="pricing",
    )
    op.create_index(
        op.f("ix_pricing_ai_model_pricing_rates_provider"),
        "ai_model_pricing_rates",
        ["provider"],
        unique=False,
        schema="pricing",
    )

    op.create_table(
        "ebs_pricing_rates",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column(
            "region", sqlmodel.sql.sqltypes.AutoString(length=32), nullable=False
        ),
        sa.Column(
            "volume_type", sqlmodel.sql.sqltypes.AutoString(length=16), nullable=False
        ),
        sa.Column(
            "gb_month_rate_usd", sa.Numeric(precision=12, scale=6), nullable=False
        ),
        sa.Column("is_active", sa.Boolean(), nullable=False),
        sa.Column("created_at", sqlmodel.sql.sqltypes.UTCDateTime(), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        schema="pricing",
    )
    op.create_index(
        op.f("ix_pricing_ebs_pricing_rates_id"),
        "ebs_pricing_rates",
        ["id"],
        unique=False,
        schema="pricing",
    )
    op.create_index(
        op.f("ix_pricing_ebs_pricing_rates_is_active"),
        "ebs_pricing_rates",
        ["is_active"],
        unique=False,
        schema="pricing",
    )
    op.create_index(
        op.f("ix_pricing_ebs_pricing_rates_region"),
        "ebs_pricing_rates",
        ["region"],
        unique=False,
        schema="pricing",
    )
    op.create_index(
        op.f("ix_pricing_ebs_pricing_rates_volume_type"),
        "ebs_pricing_rates",
        ["volume_type"],
        unique=False,
        schema="pricing",
    )

    op.create_table(
        "ec2_pricing_rates",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column(
            "region", sqlmodel.sql.sqltypes.AutoString(length=32), nullable=False
        ),
        sa.Column(
            "instance_type", sqlmodel.sql.sqltypes.AutoString(length=40), nullable=False
        ),
        sa.Column(
            "os_type", sqlmodel.sql.sqltypes.AutoString(length=24), nullable=False
        ),
        sa.Column(
            "tenancy", sqlmodel.sql.sqltypes.AutoString(length=24), nullable=False
        ),
        sa.Column("hourly_rate_usd", sa.Numeric(precision=12, scale=6), nullable=False),
        sa.Column("min_billable_seconds", sa.Integer(), nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False),
        sa.Column("created_at", sqlmodel.sql.sqltypes.UTCDateTime(), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        schema="pricing",
    )
    op.create_index(
        op.f("ix_pricing_ec2_pricing_rates_id"),
        "ec2_pricing_rates",
        ["id"],
        unique=False,
        schema="pricing",
    )
    op.create_index(
        op.f("ix_pricing_ec2_pricing_rates_instance_type"),
        "ec2_pricing_rates",
        ["instance_type"],
        unique=False,
        schema="pricing",
    )
    op.create_index(
        op.f("ix_pricing_ec2_pricing_rates_is_active"),
        "ec2_pricing_rates",
        ["is_active"],
        unique=False,
        schema="pricing",
    )
    op.create_index(
        op.f("ix_pricing_ec2_pricing_rates_region"),
        "ec2_pricing_rates",
        ["region"],
        unique=False,
        schema="pricing",
    )

    op.create_table(
        "ai_usage_events",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("team_id", sa.String(), nullable=False),
        sa.Column("circular_id", sa.Uuid(), nullable=True),
        sa.Column("billing_circular_id", sa.Uuid(), nullable=False),
        sa.Column(
            "circular_title",
            sqlmodel.sql.sqltypes.AutoString(length=255),
            nullable=True,
        ),
        sa.Column(
            "idempotency_key",
            sqlmodel.sql.sqltypes.AutoString(length=255),
            nullable=False,
        ),
        sa.Column(
            "pipeline_phase",
            sqlmodel.sql.sqltypes.AutoString(length=40),
            nullable=False,
        ),
        sa.Column("stage", sqlmodel.sql.sqltypes.AutoString(length=64), nullable=False),
        sa.Column(
            "model_id", sqlmodel.sql.sqltypes.AutoString(length=160), nullable=False
        ),
        sa.Column(
            "provider", sqlmodel.sql.sqltypes.AutoString(length=64), nullable=True
        ),
        sa.Column("input_tokens", sa.Integer(), nullable=False),
        sa.Column("output_tokens", sa.Integer(), nullable=False),
        sa.Column("cached_input_tokens", sa.Integer(), nullable=False),
        sa.Column("cache_write_tokens", sa.Integer(), nullable=False),
        sa.Column("total_tokens", sa.Integer(), nullable=False),
        sa.Column(
            "input_rate_per_1m_usd", sa.Numeric(precision=12, scale=6), nullable=False
        ),
        sa.Column(
            "output_rate_per_1m_usd", sa.Numeric(precision=12, scale=6), nullable=False
        ),
        sa.Column(
            "cached_input_rate_per_1m_usd",
            sa.Numeric(precision=12, scale=6),
            nullable=False,
        ),
        sa.Column(
            "cache_write_rate_per_1m_usd",
            sa.Numeric(precision=12, scale=6),
            nullable=False,
        ),
        sa.Column(
            "estimated_cost_usd", sa.Numeric(precision=14, scale=6), nullable=False
        ),
        sa.Column("settled_at", sqlmodel.sql.sqltypes.UTCDateTime(), nullable=True),
        sa.Column("created_at", sqlmodel.sql.sqltypes.UTCDateTime(), nullable=False),
        sa.ForeignKeyConstraint(
            ["circular_id"], ["regulatory_circulars.id"], ondelete="SET NULL"
        ),
        sa.ForeignKeyConstraint(["team_id"], ["teams.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        op.f("ix_ai_usage_events_billing_circular_id"),
        "ai_usage_events",
        ["billing_circular_id"],
        unique=False,
    )
    op.create_index(
        op.f("ix_ai_usage_events_circular_id"),
        "ai_usage_events",
        ["circular_id"],
        unique=False,
    )
    op.create_index(
        op.f("ix_ai_usage_events_id"), "ai_usage_events", ["id"], unique=False
    )
    op.create_index(
        op.f("ix_ai_usage_events_idempotency_key"),
        "ai_usage_events",
        ["idempotency_key"],
        unique=True,
    )
    op.create_index(
        op.f("ix_ai_usage_events_settled_at"),
        "ai_usage_events",
        ["settled_at"],
        unique=False,
    )
    op.create_index(
        op.f("ix_ai_usage_events_team_id"), "ai_usage_events", ["team_id"], unique=False
    )

    op.create_table(
        "sandbox_compute_intervals",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("team_id", sa.String(), nullable=False),
        sa.Column("circular_id", sa.Uuid(), nullable=True),
        sa.Column("billing_circular_id", sa.Uuid(), nullable=False),
        sa.Column(
            "circular_title",
            sqlmodel.sql.sqltypes.AutoString(length=255),
            nullable=True,
        ),
        sa.Column("sandbox_id", sa.Uuid(), nullable=False),
        sa.Column(
            "ec2_instance_id",
            sqlmodel.sql.sqltypes.AutoString(length=64),
            nullable=True,
        ),
        sa.Column(
            "instance_type", sqlmodel.sql.sqltypes.AutoString(length=40), nullable=False
        ),
        sa.Column(
            "region", sqlmodel.sql.sqltypes.AutoString(length=32), nullable=False
        ),
        sa.Column("started_at", sqlmodel.sql.sqltypes.UTCDateTime(), nullable=False),
        sa.Column("ended_at", sqlmodel.sql.sqltypes.UTCDateTime(), nullable=True),
        sa.Column("duration_seconds", sa.Integer(), nullable=True),
        sa.Column("billable_seconds", sa.Integer(), nullable=True),
        sa.Column("hourly_rate_usd", sa.Numeric(precision=12, scale=6), nullable=False),
        sa.Column(
            "estimated_cost_usd", sa.Numeric(precision=14, scale=6), nullable=False
        ),
        sa.Column("settled_at", sqlmodel.sql.sqltypes.UTCDateTime(), nullable=True),
        sa.Column("created_at", sqlmodel.sql.sqltypes.UTCDateTime(), nullable=False),
        sa.Column("updated_at", sqlmodel.sql.sqltypes.UTCDateTime(), nullable=False),
        sa.ForeignKeyConstraint(
            ["circular_id"], ["regulatory_circulars.id"], ondelete="SET NULL"
        ),
        sa.ForeignKeyConstraint(
            ["sandbox_id"], ["sandbox_instances.id"], ondelete="CASCADE"
        ),
        sa.ForeignKeyConstraint(["team_id"], ["teams.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        op.f("ix_sandbox_compute_intervals_billing_circular_id"),
        "sandbox_compute_intervals",
        ["billing_circular_id"],
        unique=False,
    )
    op.create_index(
        op.f("ix_sandbox_compute_intervals_circular_id"),
        "sandbox_compute_intervals",
        ["circular_id"],
        unique=False,
    )
    op.create_index(
        op.f("ix_sandbox_compute_intervals_ec2_instance_id"),
        "sandbox_compute_intervals",
        ["ec2_instance_id"],
        unique=False,
    )
    op.create_index(
        op.f("ix_sandbox_compute_intervals_ended_at"),
        "sandbox_compute_intervals",
        ["ended_at"],
        unique=False,
    )
    op.create_index(
        op.f("ix_sandbox_compute_intervals_id"),
        "sandbox_compute_intervals",
        ["id"],
        unique=False,
    )
    op.create_index(
        op.f("ix_sandbox_compute_intervals_sandbox_id"),
        "sandbox_compute_intervals",
        ["sandbox_id"],
        unique=False,
    )
    op.create_index(
        op.f("ix_sandbox_compute_intervals_settled_at"),
        "sandbox_compute_intervals",
        ["settled_at"],
        unique=False,
    )
    op.create_index(
        op.f("ix_sandbox_compute_intervals_team_id"),
        "sandbox_compute_intervals",
        ["team_id"],
        unique=False,
    )

    op.add_column(
        "sandbox_instances",
        sa.Column("billing_circular_id", sa.Uuid(), nullable=True),
    )
    op.add_column(
        "sandbox_instances",
        sa.Column(
            "circular_title",
            sqlmodel.sql.sqltypes.AutoString(length=255),
            nullable=True,
        ),
    )
    op.add_column(
        "sandbox_instances",
        sa.Column("attempt_number", sa.Integer(), server_default="1", nullable=False),
    )
    op.add_column(
        "sandbox_instances",
        sa.Column("ebs_volume_gb", sa.Integer(), server_default="30", nullable=False),
    )
    op.add_column(
        "sandbox_instances",
        sa.Column(
            "ebs_volume_type",
            sqlmodel.sql.sqltypes.AutoString(length=16),
            server_default="gp3",
            nullable=False,
        ),
    )
    op.add_column(
        "sandbox_instances",
        sa.Column(
            "ebs_hourly_rate_usd",
            sa.Numeric(precision=12, scale=6),
            server_default="0.000000",
            nullable=False,
        ),
    )
    op.add_column(
        "sandbox_instances",
        sa.Column(
            "ebs_cost_usd",
            sa.Numeric(precision=14, scale=6),
            server_default="0.000000",
            nullable=False,
        ),
    )
    op.add_column(
        "sandbox_instances",
        sa.Column("settled_at", sqlmodel.sql.sqltypes.UTCDateTime(), nullable=True),
    )

    # Backfill existing sandbox_instances rows before enforcing NOT NULL
    op.execute(
        "UPDATE sandbox_instances SET billing_circular_id = circular_id "
        "WHERE billing_circular_id IS NULL"
    )
    op.execute(
        "UPDATE sandbox_instances AS s SET circular_title = c.title "
        "FROM regulatory_circulars AS c "
        "WHERE s.circular_id = c.id AND s.circular_title IS NULL"
    )
    op.alter_column(
        "sandbox_instances",
        "billing_circular_id",
        existing_type=sa.UUID(),
        nullable=False,
    )
    for col_name in (
        "attempt_number",
        "ebs_volume_gb",
        "ebs_volume_type",
        "ebs_hourly_rate_usd",
        "ebs_cost_usd",
    ):
        op.alter_column("sandbox_instances", col_name, server_default=None)

    op.alter_column(
        "sandbox_instances", "circular_id", existing_type=sa.UUID(), nullable=True
    )
    op.drop_index(
        op.f("ix_sandbox_instances_circular_id"), table_name="sandbox_instances"
    )
    op.create_index(
        op.f("ix_sandbox_instances_circular_id"),
        "sandbox_instances",
        ["circular_id"],
        unique=False,
    )
    op.create_index(
        op.f("ix_sandbox_instances_billing_circular_id"),
        "sandbox_instances",
        ["billing_circular_id"],
        unique=False,
    )
    op.create_index(
        op.f("ix_sandbox_instances_settled_at"),
        "sandbox_instances",
        ["settled_at"],
        unique=False,
    )
    op.drop_constraint(
        "sandbox_instances_team_id_fkey", "sandbox_instances", type_="foreignkey"
    )
    op.drop_constraint(
        "sandbox_instances_circular_id_fkey", "sandbox_instances", type_="foreignkey"
    )
    op.create_foreign_key(
        "sandbox_instances_team_id_fkey",
        "sandbox_instances",
        "teams",
        ["team_id"],
        ["id"],
        ondelete="CASCADE",
    )
    op.create_foreign_key(
        "sandbox_instances_circular_id_fkey",
        "sandbox_instances",
        "regulatory_circulars",
        ["circular_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.drop_column("sandbox_instances", "stopped_at")


def downgrade() -> None:
    """Downgrade schema."""
    op.add_column(
        "sandbox_instances",
        sa.Column(
            "stopped_at",
            postgresql.TIMESTAMP(timezone=True),
            autoincrement=False,
            nullable=True,
        ),
    )
    op.drop_constraint(
        "sandbox_instances_circular_id_fkey", "sandbox_instances", type_="foreignkey"
    )
    op.drop_constraint(
        "sandbox_instances_team_id_fkey", "sandbox_instances", type_="foreignkey"
    )
    op.create_foreign_key(
        "sandbox_instances_circular_id_fkey",
        "sandbox_instances",
        "regulatory_circulars",
        ["circular_id"],
        ["id"],
    )
    op.create_foreign_key(
        "sandbox_instances_team_id_fkey",
        "sandbox_instances",
        "teams",
        ["team_id"],
        ["id"],
    )
    op.drop_index(
        op.f("ix_sandbox_instances_settled_at"), table_name="sandbox_instances"
    )
    op.drop_index(
        op.f("ix_sandbox_instances_billing_circular_id"), table_name="sandbox_instances"
    )
    op.drop_index(
        op.f("ix_sandbox_instances_circular_id"), table_name="sandbox_instances"
    )
    op.create_index(
        op.f("ix_sandbox_instances_circular_id"),
        "sandbox_instances",
        ["circular_id"],
        unique=True,
    )
    op.alter_column(
        "sandbox_instances", "circular_id", existing_type=sa.UUID(), nullable=False
    )
    op.drop_column("sandbox_instances", "settled_at")
    op.drop_column("sandbox_instances", "ebs_cost_usd")
    op.drop_column("sandbox_instances", "ebs_hourly_rate_usd")
    op.drop_column("sandbox_instances", "ebs_volume_type")
    op.drop_column("sandbox_instances", "ebs_volume_gb")
    op.drop_column("sandbox_instances", "attempt_number")
    op.drop_column("sandbox_instances", "circular_title")
    op.drop_column("sandbox_instances", "billing_circular_id")

    op.drop_index(
        op.f("ix_sandbox_compute_intervals_team_id"),
        table_name="sandbox_compute_intervals",
    )
    op.drop_index(
        op.f("ix_sandbox_compute_intervals_settled_at"),
        table_name="sandbox_compute_intervals",
    )
    op.drop_index(
        op.f("ix_sandbox_compute_intervals_sandbox_id"),
        table_name="sandbox_compute_intervals",
    )
    op.drop_index(
        op.f("ix_sandbox_compute_intervals_id"), table_name="sandbox_compute_intervals"
    )
    op.drop_index(
        op.f("ix_sandbox_compute_intervals_ended_at"),
        table_name="sandbox_compute_intervals",
    )
    op.drop_index(
        op.f("ix_sandbox_compute_intervals_ec2_instance_id"),
        table_name="sandbox_compute_intervals",
    )
    op.drop_index(
        op.f("ix_sandbox_compute_intervals_circular_id"),
        table_name="sandbox_compute_intervals",
    )
    op.drop_index(
        op.f("ix_sandbox_compute_intervals_billing_circular_id"),
        table_name="sandbox_compute_intervals",
    )
    op.drop_table("sandbox_compute_intervals")

    op.drop_index(op.f("ix_ai_usage_events_team_id"), table_name="ai_usage_events")
    op.drop_index(op.f("ix_ai_usage_events_settled_at"), table_name="ai_usage_events")
    op.drop_index(
        op.f("ix_ai_usage_events_idempotency_key"), table_name="ai_usage_events"
    )
    op.drop_index(op.f("ix_ai_usage_events_id"), table_name="ai_usage_events")
    op.drop_index(op.f("ix_ai_usage_events_circular_id"), table_name="ai_usage_events")
    op.drop_index(
        op.f("ix_ai_usage_events_billing_circular_id"), table_name="ai_usage_events"
    )
    op.drop_table("ai_usage_events")

    op.drop_index(
        op.f("ix_pricing_ec2_pricing_rates_region"),
        table_name="ec2_pricing_rates",
        schema="pricing",
    )
    op.drop_index(
        op.f("ix_pricing_ec2_pricing_rates_is_active"),
        table_name="ec2_pricing_rates",
        schema="pricing",
    )
    op.drop_index(
        op.f("ix_pricing_ec2_pricing_rates_instance_type"),
        table_name="ec2_pricing_rates",
        schema="pricing",
    )
    op.drop_index(
        op.f("ix_pricing_ec2_pricing_rates_id"),
        table_name="ec2_pricing_rates",
        schema="pricing",
    )
    op.drop_table("ec2_pricing_rates", schema="pricing")

    op.drop_index(
        op.f("ix_pricing_ebs_pricing_rates_volume_type"),
        table_name="ebs_pricing_rates",
        schema="pricing",
    )
    op.drop_index(
        op.f("ix_pricing_ebs_pricing_rates_region"),
        table_name="ebs_pricing_rates",
        schema="pricing",
    )
    op.drop_index(
        op.f("ix_pricing_ebs_pricing_rates_is_active"),
        table_name="ebs_pricing_rates",
        schema="pricing",
    )
    op.drop_index(
        op.f("ix_pricing_ebs_pricing_rates_id"),
        table_name="ebs_pricing_rates",
        schema="pricing",
    )
    op.drop_table("ebs_pricing_rates", schema="pricing")

    op.drop_index(
        op.f("ix_pricing_ai_model_pricing_rates_provider"),
        table_name="ai_model_pricing_rates",
        schema="pricing",
    )
    op.drop_index(
        op.f("ix_pricing_ai_model_pricing_rates_model_id"),
        table_name="ai_model_pricing_rates",
        schema="pricing",
    )
    op.drop_index(
        op.f("ix_pricing_ai_model_pricing_rates_is_active"),
        table_name="ai_model_pricing_rates",
        schema="pricing",
    )
    op.drop_index(
        op.f("ix_pricing_ai_model_pricing_rates_id"),
        table_name="ai_model_pricing_rates",
        schema="pricing",
    )
    op.drop_table("ai_model_pricing_rates", schema="pricing")
