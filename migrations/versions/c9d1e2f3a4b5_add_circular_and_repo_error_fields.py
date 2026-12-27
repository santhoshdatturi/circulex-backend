"""add circular and repository error fields

Revision ID: c9d1e2f3a4b5
Revises: b7e3c9d1a2f4
Create Date: 2026-12-27 15:30:00.000000

"""

from typing import Sequence, Union

import sqlalchemy as sa
import sqlmodel.sql.sqltypes
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "c9d1e2f3a4b5"
down_revision: Union[str, Sequence[str], None] = "b7e3c9d1a2f4"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Add error_code, error_message, and failed_at columns for failure reporting."""
    with op.batch_alter_table("regulatory_circulars") as batch_op:
        batch_op.add_column(
            sa.Column(
                "error_code",
                sqlmodel.sql.sqltypes.AutoString(length=64),
                nullable=True,
            )
        )
        batch_op.add_column(
            sa.Column(
                "error_message",
                sqlmodel.sql.sqltypes.AutoString(length=500),
                nullable=True,
            )
        )
        batch_op.add_column(
            sa.Column(
                "failed_at",
                sa.DateTime(timezone=True),
                nullable=True,
            )
        )

    with op.batch_alter_table("circular_repositories") as batch_op:
        batch_op.add_column(
            sa.Column(
                "error_code",
                sqlmodel.sql.sqltypes.AutoString(length=64),
                nullable=True,
            )
        )
        batch_op.add_column(
            sa.Column(
                "error_message",
                sqlmodel.sql.sqltypes.AutoString(length=500),
                nullable=True,
            )
        )


def downgrade() -> None:
    """Drop circular and repository failure columns."""
    with op.batch_alter_table("circular_repositories") as batch_op:
        batch_op.drop_column("error_message")
        batch_op.drop_column("error_code")

    with op.batch_alter_table("regulatory_circulars") as batch_op:
        batch_op.drop_column("failed_at")
        batch_op.drop_column("error_message")
        batch_op.drop_column("error_code")
