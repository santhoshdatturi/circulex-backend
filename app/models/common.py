from enum import StrEnum
from typing import Any

import sqlalchemy as sa
from sqlalchemy import Column


def check_enum(
    enum_cls: type[StrEnum],
    *,
    constraint_name: str,
    length: int = 40,
    index: bool = False,
) -> Column[Any]:
    """Creates a SQLAlchemy Column enforcing a StrEnum via a CHECK constraint."""
    return Column(
        sa.Enum(
            enum_cls,
            native_enum=False,
            create_constraint=True,
            values_callable=lambda cls: [member.value for member in cls],
            name=constraint_name,
            length=length,
        ),
        nullable=False,
        index=index,
    )
