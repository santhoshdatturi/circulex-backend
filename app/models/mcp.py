from datetime import UTC, datetime
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Optional
from uuid import UUID, uuid4

import sqlalchemy as sa
from sqlalchemy import Column, UniqueConstraint
from sqlmodel import Field, Relationship, SQLModel

if TYPE_CHECKING:
    from app.models.team import Team


class McpTransport(StrEnum):
    STREAMABLE_HTTP = "streamable_http"


class McpAuthType(StrEnum):
    NONE = "none"
    BEARER = "bearer"
    API_KEY = "api_key"
    OAUTH_CLIENT_CREDENTIALS = "oauth_client_credentials"


class McpServerStatus(StrEnum):
    UNTESTED = "untested"
    CONNECTED = "connected"
    FAILED = "failed"


def _check_enum(
    enum_cls: type[StrEnum], *, constraint_name: str, length: int = 40
) -> Column:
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
    )


class McpServerBase(SQLModel):
    name: str = Field(min_length=1, max_length=120)
    url: str = Field(min_length=1, max_length=2048)
    transport: McpTransport = Field(default=McpTransport.STREAMABLE_HTTP)
    auth_type: McpAuthType = Field(default=McpAuthType.NONE)
    is_active: bool = Field(default=True)


class McpServer(McpServerBase, table=True):
    """Bank-configured remote MCP endpoint and Fernet-encrypted credentials."""

    __tablename__ = "mcp_servers"
    __table_args__ = (
        UniqueConstraint("team_id", "name", name="uq_mcp_server_team_name"),
    )

    id: UUID = Field(default_factory=uuid4, primary_key=True, index=True)
    team_id: str = Field(foreign_key="teams.id", index=True, nullable=False)
    created_by_id: str = Field(foreign_key="users.id", index=True, nullable=False)

    transport: McpTransport = Field(
        default=McpTransport.STREAMABLE_HTTP,
        sa_column=_check_enum(McpTransport, constraint_name="ck_mcp_servers_transport"),
    )
    auth_type: McpAuthType = Field(
        default=McpAuthType.NONE,
        sa_column=_check_enum(McpAuthType, constraint_name="ck_mcp_servers_auth_type"),
    )
    is_active: bool = Field(default=True, index=True, nullable=False)

    encrypted_auth_config: Optional[str] = Field(
        default=None, sa_column=Column(sa.Text(), nullable=True)
    )
    auth_metadata: dict[str, Any] = Field(
        default_factory=dict, sa_column=Column(sa.JSON(), nullable=False)
    )

    status: McpServerStatus = Field(
        default=McpServerStatus.UNTESTED,
        sa_column=_check_enum(McpServerStatus, constraint_name="ck_mcp_servers_status"),
    )
    last_error_code: Optional[str] = Field(default=None, max_length=80, nullable=True)
    last_tested_at: Optional[datetime] = Field(default=None, nullable=True)
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC), nullable=False
    )

    team: Optional["Team"] = Relationship(back_populates="mcp_servers")


class McpAuthConfigInput(SQLModel):
    """Write-only credential inputs accepted on create/update."""

    token: Optional[str] = Field(default=None, max_length=4096)
    header_name: Optional[str] = Field(default=None, max_length=120)
    api_key: Optional[str] = Field(default=None, max_length=4096)
    token_url: Optional[str] = Field(default=None, max_length=2048)
    client_id: Optional[str] = Field(default=None, max_length=512)
    client_secret: Optional[str] = Field(default=None, max_length=4096)
    scope: Optional[str] = Field(default=None, max_length=512)
    audience: Optional[str] = Field(default=None, max_length=512)


class McpServerCreate(SQLModel):
    name: Optional[str] = Field(default=None, max_length=120)
    url: str = Field(min_length=1, max_length=2048)
    transport: McpTransport = Field(default=McpTransport.STREAMABLE_HTTP)
    auth_type: McpAuthType = Field(default=McpAuthType.NONE)
    auth_config: Optional[McpAuthConfigInput] = None
    is_active: bool = Field(default=True)


class McpServerUpdate(SQLModel):
    name: Optional[str] = Field(default=None, min_length=1, max_length=120)
    url: Optional[str] = Field(default=None, min_length=1, max_length=2048)
    transport: Optional[McpTransport] = None
    auth_type: Optional[McpAuthType] = None
    auth_config: Optional[McpAuthConfigInput] = None
    is_active: Optional[bool] = None


class McpServerRead(McpServerBase):
    id: UUID
    team_id: str
    created_by_id: str
    auth_metadata: dict[str, Any] = Field(default_factory=dict)
    status: McpServerStatus
    last_error_code: Optional[str] = None
    last_tested_at: Optional[datetime] = None
    created_at: datetime
    updated_at: datetime


class McpToolInfo(SQLModel):
    name: str
    description: Optional[str] = None


class McpServerTestResponse(SQLModel):
    server: McpServerRead
    server_name: Optional[str] = None
    server_version: Optional[str] = None
    tools: list[McpToolInfo] = Field(default_factory=list)
