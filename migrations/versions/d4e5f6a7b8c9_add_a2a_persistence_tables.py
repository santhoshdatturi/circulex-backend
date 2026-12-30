"""add a2a persistence and context tables

Revision ID: d4e5f6a7b8c9
Revises: c9d1e2f3a4b5
Create Date: 2026-12-30 18:10:00.000000

"""

from typing import Sequence, Union

import sqlalchemy as sa
import sqlmodel.sql.sqltypes
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "d4e5f6a7b8c9"
down_revision: Union[str, Sequence[str], None] = "c9d1e2f3a4b5"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_JSON_VARIANT = sa.JSON().with_variant(
    postgresql.JSONB(astext_type=sa.Text()), "postgresql"
)


def upgrade() -> None:
    """Create A2A SDK task/event tables and multi-turn conversation context table."""
    op.create_table(
        "a2a_tasks",
        sa.Column("id", sa.String(length=36), nullable=False),
        sa.Column("context_id", sa.String(length=128), nullable=False),
        sa.Column("kind", sa.String(length=16), nullable=False),
        sa.Column("owner", sa.String(length=255), nullable=True),
        sa.Column("last_updated", sa.DateTime(), nullable=True),
        sa.Column("status", _JSON_VARIANT, nullable=False),
        sa.Column("artifacts", _JSON_VARIANT, nullable=True),
        sa.Column("history", _JSON_VARIANT, nullable=True),
        sa.Column("protocol_version", sa.String(length=16), nullable=True),
        sa.Column("metadata", _JSON_VARIANT, nullable=True),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(op.f("ix_a2a_tasks_id"), "a2a_tasks", ["id"], unique=False)
    op.create_index(
        op.f("ix_a2a_tasks_context_id"), "a2a_tasks", ["context_id"], unique=False
    )
    op.create_index(
        "idx_a2a_tasks_owner_last_updated",
        "a2a_tasks",
        ["owner", "last_updated"],
        unique=False,
    )

    op.create_table(
        "a2a_task_versions",
        sa.Column("task_id", sa.String(length=36), nullable=False),
        sa.Column("owner", sa.String(length=255), nullable=True),
        sa.Column("version", sa.BigInteger(), nullable=False),
        sa.PrimaryKeyConstraint("task_id"),
    )

    op.create_table(
        "a2a_task_events",
        sa.Column(
            "seq",
            sa.BigInteger().with_variant(sa.Integer(), "sqlite"),
            autoincrement=True,
            nullable=False,
        ),
        sa.Column("task_id", sa.String(length=36), nullable=False),
        sa.Column("owner", sa.String(length=255), nullable=True),
        sa.Column("task_version", sa.BigInteger(), nullable=False),
        sa.Column("event_data", sa.LargeBinary(), nullable=False),
        sa.PrimaryKeyConstraint("seq"),
    )
    op.create_index(
        op.f("ix_a2a_task_events_task_id"),
        "a2a_task_events",
        ["task_id"],
        unique=False,
    )

    op.create_table(
        "a2a_contexts",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("team_id", sqlmodel.sql.sqltypes.AutoString(), nullable=False),
        sa.Column("user_id", sqlmodel.sql.sqltypes.AutoString(), nullable=False),
        sa.Column("context_id", sa.String(length=128), nullable=False),
        sa.Column("active_circular_id", sa.Uuid(), nullable=True),
        sa.Column("active_file_id", sa.Uuid(), nullable=True),
        sa.Column(
            "active_proposal_id",
            sqlmodel.sql.sqltypes.AutoString(length=128),
            nullable=True,
        ),
        sa.Column("active_mcp_server_id", sa.Uuid(), nullable=True),
        sa.Column(
            "pending_skill",
            sqlmodel.sql.sqltypes.AutoString(length=64),
            nullable=True,
        ),
        sa.Column("pending_params", _JSON_VARIANT, nullable=False),
        sa.Column("messages", _JSON_VARIANT, nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["team_id"], ["teams.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["user_id"], ["users.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "team_id", "context_id", name="uq_a2a_contexts_team_context"
        ),
    )
    op.create_index(op.f("ix_a2a_contexts_id"), "a2a_contexts", ["id"], unique=False)
    op.create_index(
        op.f("ix_a2a_contexts_team_id"), "a2a_contexts", ["team_id"], unique=False
    )
    op.create_index(
        op.f("ix_a2a_contexts_user_id"), "a2a_contexts", ["user_id"], unique=False
    )
    op.create_index(
        op.f("ix_a2a_contexts_context_id"),
        "a2a_contexts",
        ["context_id"],
        unique=False,
    )
    op.create_index(
        op.f("ix_a2a_contexts_updated_at"),
        "a2a_contexts",
        ["updated_at"],
        unique=False,
    )


def downgrade() -> None:
    """Drop A2A persistence and context tables."""
    op.drop_index(op.f("ix_a2a_contexts_updated_at"), table_name="a2a_contexts")
    op.drop_index(op.f("ix_a2a_contexts_context_id"), table_name="a2a_contexts")
    op.drop_index(op.f("ix_a2a_contexts_user_id"), table_name="a2a_contexts")
    op.drop_index(op.f("ix_a2a_contexts_team_id"), table_name="a2a_contexts")
    op.drop_index(op.f("ix_a2a_contexts_id"), table_name="a2a_contexts")
    op.drop_table("a2a_contexts")

    op.drop_index(op.f("ix_a2a_task_events_task_id"), table_name="a2a_task_events")
    op.drop_table("a2a_task_events")

    op.drop_table("a2a_task_versions")

    op.drop_index("idx_a2a_tasks_owner_last_updated", table_name="a2a_tasks")
    op.drop_index(op.f("ix_a2a_tasks_context_id"), table_name="a2a_tasks")
    op.drop_index(op.f("ix_a2a_tasks_id"), table_name="a2a_tasks")
    op.drop_table("a2a_tasks")
