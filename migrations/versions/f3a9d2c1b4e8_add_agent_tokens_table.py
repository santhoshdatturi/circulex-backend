"""add agent_tokens table

Revision ID: f3a9d2c1b4e8
Revises: c8646a0cc496
Create Date: 2026-12-23 17:15:00.000000

"""

from typing import Sequence, Union

import sqlalchemy as sa
import sqlmodel.sql.sqltypes
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "f3a9d2c1b4e8"
down_revision: Union[str, Sequence[str], None] = "c8646a0cc496"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        "agent_tokens",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("team_id", sqlmodel.sql.sqltypes.AutoString(), nullable=False),
        sa.Column("created_by_id", sqlmodel.sql.sqltypes.AutoString(), nullable=False),
        sa.Column("name", sqlmodel.sql.sqltypes.AutoString(length=120), nullable=False),
        sa.Column(
            "role",
            sa.Enum(
                "org:admin",
                "org:analyst",
                "org:reviewer",
                "org:member",
                name="ck_agent_tokens_role",
                native_enum=False,
                create_constraint=True,
                length=40,
            ),
            nullable=False,
        ),
        sa.Column(
            "token_preview",
            sqlmodel.sql.sqltypes.AutoString(length=32),
            nullable=False,
        ),
        sa.Column("expires_at", sqlmodel.sql.sqltypes.UTCDateTime(), nullable=False),
        sa.Column("last_used_at", sqlmodel.sql.sqltypes.UTCDateTime(), nullable=True),
        sa.Column("revoked_at", sqlmodel.sql.sqltypes.UTCDateTime(), nullable=True),
        sa.Column("created_at", sqlmodel.sql.sqltypes.UTCDateTime(), nullable=False),
        sa.ForeignKeyConstraint(["created_by_id"], ["users.id"]),
        sa.ForeignKeyConstraint(["team_id"], ["teams.id"]),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(op.f("ix_agent_tokens_id"), "agent_tokens", ["id"], unique=False)
    op.create_index(
        op.f("ix_agent_tokens_created_by_id"),
        "agent_tokens",
        ["created_by_id"],
        unique=False,
    )
    op.create_index(
        op.f("ix_agent_tokens_role"), "agent_tokens", ["role"], unique=False
    )
    op.create_index(
        op.f("ix_agent_tokens_team_id"), "agent_tokens", ["team_id"], unique=False
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_index(op.f("ix_agent_tokens_team_id"), table_name="agent_tokens")
    op.drop_index(op.f("ix_agent_tokens_role"), table_name="agent_tokens")
    op.drop_index(op.f("ix_agent_tokens_created_by_id"), table_name="agent_tokens")
    op.drop_index(op.f("ix_agent_tokens_id"), table_name="agent_tokens")
    op.drop_table("agent_tokens")
