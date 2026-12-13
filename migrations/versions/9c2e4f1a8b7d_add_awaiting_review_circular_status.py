"""add awaiting_review to circularstatus enum

Revision ID: 9c2e4f1a8b7d
Revises: 4684810c76ba
Create Date: 2026-12-13 18:26:00.000000

"""

from typing import Sequence, Union

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "9c2e4f1a8b7d"
down_revision: Union[str, Sequence[str], None] = "4684810c76ba"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Add AWAITING_REVIEW to PostgreSQL circularstatus enum."""
    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        with op.get_context().autocommit_block():
            op.execute(
                "ALTER TYPE circularstatus ADD VALUE IF NOT EXISTS 'AWAITING_REVIEW'"
            )


def downgrade() -> None:
    """PostgreSQL does not support dropping individual enum values cleanly."""
