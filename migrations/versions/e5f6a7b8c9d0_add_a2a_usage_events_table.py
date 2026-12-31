"""add a2a_usage_events table

Revision ID: e5f6a7b8c9d0
Revises: d4e5f6a7b8c9
Create Date: 2026-12-31 13:15:00.000000

"""

from typing import Sequence, Union

import sqlalchemy as sa
import sqlmodel.sql.sqltypes
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "e5f6a7b8c9d0"
down_revision: Union[str, Sequence[str], None] = "d4e5f6a7b8c9"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Create a2a_usage_events table for team-billed A2A router LLM usage."""
    op.create_table(
        "a2a_usage_events",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("team_id", sa.String(), nullable=False),
        sa.Column("user_id", sa.String(), nullable=True),
        sa.Column(
            "task_id", sqlmodel.sql.sqltypes.AutoString(length=64), nullable=False
        ),
        sa.Column(
            "model_id", sqlmodel.sql.sqltypes.AutoString(length=160), nullable=False
        ),
        sa.Column(
            "provider", sqlmodel.sql.sqltypes.AutoString(length=64), nullable=True
        ),
        sa.Column("input_tokens", sa.Integer(), nullable=False),
        sa.Column("output_tokens", sa.Integer(), nullable=False),
        sa.Column("cached_input_tokens", sa.Integer(), nullable=False),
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
            "estimated_cost_usd", sa.Numeric(precision=14, scale=6), nullable=False
        ),
        sa.Column("settled_at", sqlmodel.sql.sqltypes.UTCDateTime(), nullable=True),
        sa.Column("created_at", sqlmodel.sql.sqltypes.UTCDateTime(), nullable=False),
        sa.ForeignKeyConstraint(["team_id"], ["teams.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["user_id"], ["users.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        op.f("ix_a2a_usage_events_id"), "a2a_usage_events", ["id"], unique=False
    )
    op.create_index(
        op.f("ix_a2a_usage_events_settled_at"),
        "a2a_usage_events",
        ["settled_at"],
        unique=False,
    )
    op.create_index(
        op.f("ix_a2a_usage_events_task_id"),
        "a2a_usage_events",
        ["task_id"],
        unique=False,
    )
    op.create_index(
        op.f("ix_a2a_usage_events_team_id"),
        "a2a_usage_events",
        ["team_id"],
        unique=False,
    )
    op.create_index(
        op.f("ix_a2a_usage_events_user_id"),
        "a2a_usage_events",
        ["user_id"],
        unique=False,
    )


def downgrade() -> None:
    """Drop a2a_usage_events table."""
    op.drop_index(op.f("ix_a2a_usage_events_user_id"), table_name="a2a_usage_events")
    op.drop_index(op.f("ix_a2a_usage_events_team_id"), table_name="a2a_usage_events")
    op.drop_index(op.f("ix_a2a_usage_events_task_id"), table_name="a2a_usage_events")
    op.drop_index(op.f("ix_a2a_usage_events_settled_at"), table_name="a2a_usage_events")
    op.drop_index(op.f("ix_a2a_usage_events_id"), table_name="a2a_usage_events")
    op.drop_table("a2a_usage_events")
