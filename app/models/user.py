from datetime import UTC, datetime
from typing import Optional

from pydantic import BaseModel
from sqlmodel import Field, SQLModel


class User(SQLModel, table=True):
    __tablename__ = "users"

    id: str = Field(primary_key=True, index=True)
    email: Optional[str] = Field(default=None, nullable=True, index=True)
    display_name: str = Field(default="User", min_length=1, max_length=120)
    avatar_url: Optional[str] = Field(default=None, nullable=True)
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )


class SessionResponse(BaseModel):
    user: User
    is_new_user: bool = False
