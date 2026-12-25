"""add source_url, nullable file_id, and ingesting status to regulatory_circulars

Revision ID: b7e3c9d1a2f4
Revises: f3a9d2c1b4e8
Create Date: 2026-12-25 21:15:00.000000

"""

from typing import Sequence, Union

import sqlalchemy as sa
import sqlmodel.sql.sqltypes
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "b7e3c9d1a2f4"
down_revision: Union[str, Sequence[str], None] = "f3a9d2c1b4e8"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Add INGESTING status, nullable file_id, and source_url column."""
    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        with op.get_context().autocommit_block():
            op.execute("ALTER TYPE circularstatus ADD VALUE IF NOT EXISTS 'INGESTING'")

    with op.batch_alter_table("regulatory_circulars") as batch_op:
        batch_op.alter_column(
            "file_id",
            existing_type=sa.Uuid(),
            nullable=True,
        )
        batch_op.add_column(
            sa.Column(
                "source_url",
                sqlmodel.sql.sqltypes.AutoString(length=2048),
                nullable=True,
            )
        )


def downgrade() -> None:
    """Remove source_url and restore non-null file_id."""
    with op.batch_alter_table("regulatory_circulars") as batch_op:
        batch_op.drop_column("source_url")
        batch_op.alter_column(
            "file_id",
            existing_type=sa.Uuid(),
            nullable=False,
        )
