from datetime import UTC, datetime
from typing import Optional

from sqlmodel import Field, SQLModel


class UserBase(SQLModel):
    email: Optional[str] = Field(default=None, nullable=True, index=True)
    display_name: str = Field(default="User", min_length=1, max_length=120)
    avatar_url: Optional[str] = Field(default=None, nullable=True)


class User(UserBase, table=True):
    __tablename__ = "users"

    id: str = Field(primary_key=True, index=True)
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )


class UserRead(UserBase):
    id: str
    created_at: datetime
    updated_at: datetime


class SessionResponse(SQLModel):
    user: UserRead
    is_new_user: bool = False
