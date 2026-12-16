"""add multi-repo PR statuses to circular enums

Revision ID: a1b2c3d4e5f6
Revises: 9c2e4f1a8b7d
Create Date: 2026-12-16 08:45:00.000000

"""

from typing import Sequence, Union

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "a1b2c3d4e5f6"
down_revision: Union[str, Sequence[str], None] = "9c2e4f1a8b7d"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Add PARTIALLY_MERGED, CLOSED, TIMED_OUT to circularstatus and CLOSED to circularrepositorystatus."""
    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        with op.get_context().autocommit_block():
            for enum_name, value in (
                ("circularstatus", "PARTIALLY_MERGED"),
                ("circularstatus", "CLOSED"),
                ("circularstatus", "TIMED_OUT"),
                ("circularrepositorystatus", "CLOSED"),
            ):
                op.execute(f"ALTER TYPE {enum_name} ADD VALUE IF NOT EXISTS '{value}'")


def downgrade() -> None:
    """PostgreSQL does not support dropping individual enum values cleanly."""
