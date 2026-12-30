import json
import os
import urllib.parse
from enum import StrEnum
from pathlib import Path
from typing import Any, List, Optional, override

import boto3
from botocore.exceptions import ClientError
from pydantic import Field, field_validator
from pydantic.fields import FieldInfo
from pydantic_settings import (
    BaseSettings,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
)

BACKEND_ROOT = Path(__file__).resolve().parents[2]


def normalize_multiline_secret(value: str) -> str:
    """Normalizes single-line secrets that encode newlines as literal `\\n`."""
    cleaned = value.strip()
    if "\\n" in cleaned and "\n" not in cleaned:
        return cleaned.replace("\\n", "\n")
    return cleaned


def _parse_json_object(raw: str, source: str) -> dict[str, Any]:
    if not raw:
        return {}
    parsed = json.loads(raw)
    if not isinstance(parsed, dict):
        raise ValueError(f"{source} must contain a JSON object.")
    return parsed


def _should_load_aws_config() -> bool:
    """Returns True when AWS Secrets Manager / SSM config loading is enabled."""
    flag = os.environ.get("AWS_CONFIG_ENABLED", "").strip().lower()
    if flag in ("1", "true", "yes", "on"):
        return True
    if flag in ("0", "false", "no", "off"):
        return False
    return os.environ.get(
        "ENV", ""
    ).strip().lower() == "production" and not os.environ.get("PYTEST_CURRENT_TEST")


def load_aws_config(
    *,
    secret_id: str | None = None,
    ssm_param: str | None = None,
    region_name: str | None = None,
    secrets_client: Any | None = None,
    ssm_client: Any | None = None,
) -> dict[str, Any]:
    """Loads non-secret JSON from SSM Parameter Store and secret JSON from Secrets Manager."""
    region = region_name or os.environ.get("AWS_REGION", "ap-south-2")
    resolved_secret = (
        secret_id
        if secret_id is not None
        else os.environ.get("AWS_SECRETS_MANAGER_ID", "circulex/prod/backend")
    ).strip()
    resolved_ssm = (
        ssm_param
        if ssm_param is not None
        else os.environ.get("AWS_SSM_CONFIG_PARAM", "/circulex/prod/backend")
    ).strip()

    merged: dict[str, Any] = {}

    if resolved_ssm:
        ssm = ssm_client or boto3.client("ssm", region_name=region)
        try:
            resp = ssm.get_parameter(Name=resolved_ssm, WithDecryption=True)
            raw_ssm = str(resp.get("Parameter", {}).get("Value", "")).strip()
            merged.update(
                _parse_json_object(raw_ssm, f"SSM parameter {resolved_ssm!r}")
            )
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code == "ParameterNotFound":
                raise RuntimeError(
                    f"SSM config parameter {resolved_ssm!r} was not found in region {region!r}. "
                    "Set AWS_SSM_CONFIG_PARAM='' to disable SSM loading."
                ) from exc
            raise RuntimeError(
                f"Failed to load SSM config parameter {resolved_ssm!r}: {exc}"
            ) from exc

    if resolved_secret:
        sm = secrets_client or boto3.client("secretsmanager", region_name=region)
        try:
            resp = sm.get_secret_value(SecretId=resolved_secret)
        except ClientError as exc:
            raise RuntimeError(
                f"Failed to load Secrets Manager secret {resolved_secret!r}: {exc}"
            ) from exc
        raw_secret = str(resp.get("SecretString", "")).strip()
        merged.update(
            _parse_json_object(
                raw_secret, f"Secrets Manager secret {resolved_secret!r}"
            )
        )

    return merged


class _AwsConfigSettingsSource(PydanticBaseSettingsSource):
    """Pydantic settings source backed by AWS SSM Parameter Store and Secrets Manager."""

    def __init__(self, settings_cls: type[BaseSettings]) -> None:
        super().__init__(settings_cls)
        self._data: dict[str, Any] | None = None

    def _get_data(self) -> dict[str, Any]:
        if self._data is None:
            self._data = load_aws_config()
        return self._data

    @override
    def get_field_value(
        self, field: FieldInfo, field_name: str
    ) -> tuple[Any, str, bool]:
        del field
        data = self._get_data()
        if field_name in data:
            return data[field_name], field_name, False
        return None, field_name, False

    @override
    def __call__(self) -> dict[str, Any]:
        return dict(self._get_data())


class Environment(StrEnum):
    DEVELOPMENT = "development"
    LOCAL = "local"
    TEST = "test"
    STAGING = "staging"
    PRODUCTION = "production"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    ENV: Environment = Environment.DEVELOPMENT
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
    AWS_REGION: str = "ap-south-2"
    AWS_S3_BUCKET_NAME: str = "circulex"
    AWS_S3_ENDPOINT_URL: Optional[str] = None
    CLEANUP_WEBHOOK_SECRET: str = ""
    STALE_FILE_MAX_AGE_MINUTES: int = 60
    A2A_RETENTION_DAYS: int = 30

    # MCP Connections
    MCP_ENCRYPTION_KEYS: str = ""

    # Circulex GitHub App
    GITHUB_APP_CLIENT_ID: str = ""
    GITHUB_APP_CLIENT_SECRET: str = ""
    GITHUB_APP_SLUG: str = "circulex-app"
    # Inline PEM text (used in prod via Secrets Manager) takes precedence over file path
    GITHUB_APP_PRIVATE_KEY: str = ""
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
    # Optional Git URL & read-only deploy key for circulex-agent-runtime pulled on EC2 boot
    EC2_AGENT_RUNTIME_REPO_URL: str = ""
    EC2_AGENT_RUNTIME_DEPLOY_KEY: str = ""
    # If true, stops EC2 while waiting for GitHub PR review (saves compute cost, adds ~30-60s resume)
    EC2_SANDBOX_STOP_ON_PR_WAIT: bool = True

    # HMAC-SHA256 secret used to sign/verify internal API JWTs issued to EC2 sandboxes
    SANDBOX_JWT_SECRET: str = ""
    # Optional dedicated HMAC-SHA256 secret for user-minted A2A Agent JWTs (falls back to SANDBOX_JWT_SECRET)
    A2A_JWT_SECRET: str = ""

    # AI Gateway & deterministic model IDs injected into EC2 sandbox.env
    AI_GATEWAY_URL: str = ""
    AI_GATEWAY_API_KEY: str = ""
    MODEL_REASONING: str = ""
    MODEL_EXTRACTION: str = ""
    MODEL_CODING: str = ""

    # EC2 EBS defaults & database-backed pricing catalog settings
    EC2_SANDBOX_EBS_VOLUME_GB: int = 30
    EC2_SANDBOX_EBS_VOLUME_TYPE: str = "gp3"
    PRICING_ADMIN_SECRET: str = ""
    PRICING_CACHE_TTL_SECONDS: int = Field(default=60, ge=1)

    # AWS production config sources (activated when ENV=production in OS env or AWS_CONFIG_ENABLED=true)
    AWS_SECRETS_MANAGER_ID: str = "circulex/prod/backend"
    AWS_SSM_CONFIG_PARAM: str = "/circulex/prod/backend"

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
    TEMPORAL_SANDBOX_RETENTION_SECONDS: int = 86400  # Seconds to keep EC2 stopped for debugging before terminating (0 = immediate)

    # OpenTelemetry Observability (OTLP http/protobuf traces)
    OTEL_ENABLED: bool = False
    OTEL_EXPORTER_OTLP_ENDPOINT: str = "http://localhost:4318"
    OTEL_EXPORTER_OTLP_HEADERS: str = ""
    OTEL_TRACES_SAMPLE_RATE: float = Field(default=1.0, ge=0.0, le=1.0)
    OTEL_SQL_COMMENTER_ENABLED: bool = True

    @classmethod
    @override
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        sources: list[PydanticBaseSettingsSource] = [
            init_settings,
            env_settings,
            dotenv_settings,
        ]
        if _should_load_aws_config():
            sources.append(_AwsConfigSettingsSource(settings_cls))
        sources.append(file_secret_settings)
        return tuple(sources)

    def validate_production(self) -> None:
        """Fail fast on startup if production is running with dev defaults or missing secrets."""
        if self.ENV != Environment.PRODUCTION:
            return

        errors: list[str] = []
        if not self.DATABASE_URL.strip() or self.DATABASE_URL.startswith("sqlite"):
            errors.append("DATABASE_URL must be a PostgreSQL URL (not SQLite)")
        backend_host = urllib.parse.urlsplit(self.BACKEND_API_URL).hostname or ""
        if not self.BACKEND_API_URL.strip() or backend_host in (
            "localhost",
            "127.0.0.1",
        ):
            errors.append("BACKEND_API_URL must be a reachable non-localhost URL")
        for secret_field in (
            "CLERK_SECRET_KEY",
            "SANDBOX_JWT_SECRET",
            "MCP_ENCRYPTION_KEYS",
        ):
            if not str(getattr(self, secret_field)).strip():
                errors.append(f"{secret_field} must be set")
        if errors:
            raise RuntimeError(f"Invalid production configuration: {'; '.join(errors)}")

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
