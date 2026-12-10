import urllib.parse
from pathlib import Path
from typing import List, Optional

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

BACKEND_ROOT = Path(__file__).resolve().parents[2]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    ENV: str = "production"
    DEBUG: bool = False
    API_V1_STR: str = "/v1"
    BACKEND_API_URL: str = "http://localhost:8000"  # Reachable backend URL injected into EC2 sandbox.env for on-demand token requests
    CORS_ORIGINS: List[str] = [
        "http://localhost:3000",
        "http://127.0.0.1:3000",
        "http://localhost:5173",
    ]

    # Database (Neon PostgreSQL)
    DATABASE_URL: str = "sqlite+aiosqlite:///./circulex.db"
    DATABASE_URL_UNPOOLED: str = ""

    # Clerk Authentication
    CLERK_SECRET_KEY: str = ""
    CLERK_PUBLISHABLE_KEY: str = ""
    CLERK_JWT_KEY: str = ""
    CLERK_AUTHORIZED_PARTIES: List[str] = []
    CLERK_WEBHOOK_SIGNING_SECRET: str = ""

    # AWS S3 Storage
    AWS_ACCESS_KEY_ID: Optional[str] = None
    AWS_SECRET_ACCESS_KEY: Optional[str] = None
    AWS_REGION: str = "ap-south-1"
    AWS_S3_BUCKET_NAME: str = "circulex"
    AWS_S3_ENDPOINT_URL: Optional[str] = None
    CLEANUP_WEBHOOK_SECRET: str = ""
    STALE_FILE_MAX_AGE_MINUTES: int = 60

    # MCP Connections
    MCP_ENCRYPTION_KEYS: str = ""

    # Circulex GitHub App
    GITHUB_APP_CLIENT_ID: str = ""
    GITHUB_APP_CLIENT_SECRET: str = ""
    GITHUB_APP_SLUG: str = "circulex-app"
    GITHUB_APP_PRIVATE_KEY_PATH: str = ""
    GITHUB_WEBHOOK_SECRET: str = ""
    GITHUB_STATE_SECRET: str = ""

    # EC2 Sandbox Provisioning (used by Control-Plane Worker via AWS EC2 API)
    # Preferred: provide a pre-configured AWS Launch Template ID (holds AMI, Subnet, SG, IAM Profile).
    EC2_LAUNCH_TEMPLATE_ID: str = ""
    # Fallback / override settings when EC2_LAUNCH_TEMPLATE_ID is not set:
    EC2_SANDBOX_AMI_ID: str = (
        ""  # Golden AMI ID built from infra/packer/sandbox.pkr.hcl
    )
    EC2_SANDBOX_INSTANCE_TYPE: str = "c7i-flex.large"  # Primary EC2 size per sandbox
    EC2_SANDBOX_FALLBACK_INSTANCE_TYPES: List[str] = [
        "m7i-flex.large",
        "t8i.small",
        "t3.small",
        "t8i.micro",
        "t3.micro",
    ]  # x86_64 Free Tier fallback sizes tried on InsufficientInstanceCapacity
    EC2_SANDBOX_SUBNET_IDS: List[
        str
    ] = []  # Multi-AZ subnet IDs tried in order on capacity shortages
    EC2_SANDBOX_SECURITY_GROUP_IDS: List[str] = []  # Security groups (0 inbound rules)
    EC2_SANDBOX_INSTANCE_PROFILE_ARN: str = (
        ""  # IAM Role ARN for S3/Secrets access inside EC2
    )
    # Bootstrap & Lifecycle behavior:
    # Optional Git URL for circulex-agent-runtime so UserData pulls latest agent code on boot
    EC2_AGENT_RUNTIME_REPO_URL: str = ""
    # If true, stops EC2 while waiting for GitHub PR review (saves compute cost, adds ~30-60s resume)
    EC2_SANDBOX_STOP_ON_PR_WAIT: bool = True

    # HMAC-SHA256 secret used to sign/verify internal API JWTs issued to EC2 sandboxes
    SANDBOX_JWT_SECRET: str = ""

    # AI Gateway & deterministic model IDs injected into EC2 sandbox.env
    # (AI_GATEWAY_API_KEY itself is read by the runtime from AWS SSM /circulex/sandbox/ai-gateway-api-key)
    AI_GATEWAY_URL: str = ""
    MODEL_REASONING: str = ""
    MODEL_EXTRACTION: str = ""
    MODEL_CODING: str = ""

    # Temporal Durable Execution (Orchestration between Backend, Control-Plane Worker & EC2 Sandbox)
    TEMPORAL_ADDRESS: str = (
        "localhost:7233"  # Temporal Server or Temporal Cloud gRPC endpoint
    )
    TEMPORAL_NAMESPACE: str = "default"  # Temporal namespace
    TEMPORAL_API_KEY: str = ""  # Temporal Cloud API key (leave empty for local dev)
    TEMPORAL_TLS_ENABLED: bool = (
        False  # Automatically enabled if TEMPORAL_API_KEY is set
    )
    TEMPORAL_CONTROL_PLANE_TASK_QUEUE: str = (
        "circulex-control-plane"  # Queue for backend EC2 lifecycle worker
    )
    TEMPORAL_SANDBOX_BOOT_TIMEOUT_SECONDS: int = (
        300  # Max seconds to wait for EC2 boot + worker poll
    )
    TEMPORAL_PR_REVIEW_TIMEOUT_DAYS: int = (
        14  # Max days workflow waits for PR merge/close before terminating EC2
    )

    def resolve_github_private_key_path(self) -> Path | None:
        raw_path = self.GITHUB_APP_PRIVATE_KEY_PATH.strip()
        if not raw_path:
            return None
        key_path = Path(raw_path)
        if not key_path.is_absolute():
            key_path = BACKEND_ROOT / key_path
        return key_path

    @field_validator("DEBUG", mode="before")
    @classmethod
    def parse_debug(cls, v: object) -> bool:
        if isinstance(v, bool):
            return v
        if isinstance(v, str):
            return v.lower() in ("1", "true", "yes", "on", "t")
        return bool(v)

    @field_validator("DATABASE_URL", mode="before")
    @classmethod
    def assemble_db_connection(cls, v: str | None) -> str:
        if not v:
            return "sqlite+aiosqlite:///./circulex.db"
        return cls._normalize_async_db_url(v)

    @field_validator("DATABASE_URL_UNPOOLED", mode="before")
    @classmethod
    def assemble_unpooled_db_connection(cls, v: str | None) -> str:
        if not v:
            return ""
        return cls._normalize_async_db_url(v)

    @staticmethod
    def _normalize_async_db_url(url: str) -> str:
        if url.startswith("postgres://"):
            url = url.replace("postgres://", "postgresql+asyncpg://", 1)
        elif url.startswith("postgresql://") and not url.startswith(
            "postgresql+asyncpg://"
        ):
            url = url.replace("postgresql://", "postgresql+asyncpg://", 1)

        # Normalize asyncpg query parameters: asyncpg does not accept 'sslmode' or 'channel_binding'
        if "postgresql+asyncpg://" in url:
            parsed = urllib.parse.urlsplit(url)
            query = urllib.parse.parse_qs(parsed.query)
            needs_ssl = "sslmode" in query or "ssl" in query
            query.pop("sslmode", None)
            query.pop("channel_binding", None)
            if needs_ssl:
                query["ssl"] = ["require"]
            new_query = urllib.parse.urlencode(query, doseq=True)
            url = urllib.parse.urlunsplit(
                (parsed.scheme, parsed.netloc, parsed.path, new_query, parsed.fragment)
            )

        return url


settings = Settings()


def get_settings() -> Settings:
    """Returns the singleton settings instance."""
    return settings
