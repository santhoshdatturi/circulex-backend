from datetime import UTC, datetime
from typing import TYPE_CHECKING, Annotated, Optional
from uuid import UUID, uuid4

from pydantic import BaseModel, StringConstraints
from pydantic import Field as PydanticField
from sqlmodel import Field, Relationship, SQLModel

from app.core.constants import TeamRole
from app.models.common import check_enum

if TYPE_CHECKING:
    from app.models.team import Team

MIN_AGENT_TOKEN_TTL_SECONDS = 300  # 5 minutes
MAX_AGENT_TOKEN_TTL_SECONDS = 365 * 86400  # 365 days


class AgentToken(SQLModel, table=True):
    """Metadata for user-minted A2A Agent Bearer tokens scoped to the creator's team and role."""

    __tablename__ = "agent_tokens"

    id: UUID = Field(default_factory=uuid4, primary_key=True, index=True)
    team_id: str = Field(foreign_key="teams.id", index=True, nullable=False)
    created_by_id: str = Field(foreign_key="users.id", index=True, nullable=False)
    name: str = Field(min_length=1, max_length=120)
    role: TeamRole = Field(
        sa_column=check_enum(
            TeamRole,
            constraint_name="ck_agent_tokens_role",
            index=True,
        )
    )
    token_preview: str = Field(min_length=4, max_length=32)
    expires_at: datetime = Field(nullable=False)
    last_used_at: Optional[datetime] = Field(default=None, nullable=True)
    revoked_at: Optional[datetime] = Field(default=None, nullable=True)
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )

    team: Optional["Team"] = Relationship(back_populates="agent_tokens")


class AgentTokenCreateRequest(BaseModel):
    name: Annotated[
        str,
        StringConstraints(strip_whitespace=True, min_length=1, max_length=120),
    ]
    expires_in_seconds: int = PydanticField(
        default=30 * 86400,
        ge=MIN_AGENT_TOKEN_TTL_SECONDS,
        le=MAX_AGENT_TOKEN_TTL_SECONDS,
    )
    role: Optional[TeamRole] = None


class AgentTokenCreateResponse(BaseModel):
    token: AgentToken
    access_token: str
