import base64
import logging
import shlex
from collections.abc import AsyncGenerator, Iterable
from contextlib import asynccontextmanager
from typing import Any

import aioboto3
from botocore.exceptions import ClientError

from app.core.config import normalize_multiline_secret, settings

logger = logging.getLogger(__name__)
_session: aioboto3.Session | None = None


def get_ec2_session() -> aioboto3.Session:
    """Returns a cached aioboto3 Session configured with AWS credentials."""
    global _session
    if _session is None:
        session_kwargs: dict[str, Any] = {}
        if settings.AWS_ACCESS_KEY_ID:
            session_kwargs["aws_access_key_id"] = settings.AWS_ACCESS_KEY_ID
        if settings.AWS_SECRET_ACCESS_KEY:
            session_kwargs["aws_secret_access_key"] = settings.AWS_SECRET_ACCESS_KEY
        if settings.AWS_REGION:
            session_kwargs["region_name"] = settings.AWS_REGION
        _session = aioboto3.Session(**session_kwargs)
    return _session


@asynccontextmanager
async def get_ec2_client() -> AsyncGenerator[Any, None]:
    """Provides an async AWS EC2 client."""
    session = get_ec2_session()
    async with session.client("ec2", region_name=settings.AWS_REGION) as client:
        yield client


def build_sandbox_user_data(
    *,
    circular_id: str,
    s3_object_key: str,
    temporal_task_queue: str,
    sandbox_api_jwt: str = "",
) -> str:
    """Builds a base64-encoded cloud-init script to bootstrap circulex-agent-runtime."""
    runtime_repo = settings.EC2_AGENT_RUNTIME_REPO_URL.strip()
    lines = [
        "#!/usr/bin/env bash",
        "set -euo pipefail",
        "exec > >(tee /var/log/circulex-bootstrap.log) 2>&1",
        "",
        "mkdir -p /opt/circulex/circulex-agent-runtime /opt/circulex/workspace",
        "chown -R ubuntu:ubuntu /opt/circulex/circulex-agent-runtime /opt/circulex/workspace",
        "",
        "# Confine strands-box-contain-trampoline under a root-owned AppArmor profile",
        "# with `userns`, keeping `kernel.apparmor_restrict_unprivileged_userns=1`.",
        "rm -f /etc/sysctl.d/60-strands-box-userns.conf",
        "if sysctl -n kernel.apparmor_restrict_unprivileged_userns >/dev/null 2>&1; then",
        "  sysctl -w kernel.apparmor_restrict_unprivileged_userns=1 >/dev/null || true",
        "fi",
        "if [ -e /home/ubuntu/.local/bin/box ]; then",
        '  BOX_BIN="$(readlink -f /home/ubuntu/.local/bin/box)"',
        '  BOX_DIR="$(dirname "$BOX_BIN")"',
        "  mkdir -p /opt/strands-box",
        '  if [ "$BOX_DIR" = "/home/ubuntu/.local/bin" ]; then',
        "    for bin in /home/ubuntu/.local/bin/box /home/ubuntu/.local/bin/strands-box*; do",
        '      [ -e "$bin" ] && cp -a "$bin" /opt/strands-box/',
        "    done",
        '  elif [ "$BOX_DIR" != "/opt/strands-box" ]; then',
        '    cp -a "$BOX_DIR"/. /opt/strands-box/',
        "  fi",
        "  chown -R root:root /opt/strands-box",
        "  chmod 755 /opt/strands-box /opt/strands-box/*",
        "  ln -sf /opt/strands-box/box /home/ubuntu/.local/bin/box",
        "  cat <<'APPARMOR' > /etc/apparmor.d/strands-box-contain-trampoline",
        "abi <abi/4.0>,",
        "include <tunables/global>",
        "",
        "profile strands-box-contain-trampoline /opt/strands-box/strands-box-contain-trampoline flags=(unconfined) {",
        "    userns,",
        "    include if exists <local/strands-box-contain-trampoline>",
        "}",
        "APPARMOR",
        "  if command -v apparmor_parser >/dev/null 2>&1 && [ -f /opt/strands-box/strands-box-contain-trampoline ]; then",
        "    apparmor_parser -r -W /etc/apparmor.d/strands-box-contain-trampoline",
        "  fi",
        "fi",
        "",
        "cat <<'EOF' > /opt/circulex/sandbox.env",
        f"CIRCULAR_ID={shlex.quote(circular_id)}",
        f"AWS_REGION={shlex.quote(settings.AWS_REGION)}",
        f"AWS_S3_BUCKET_NAME={shlex.quote(settings.AWS_S3_BUCKET_NAME)}",
        f"CIRCULAR_S3_KEY={shlex.quote(s3_object_key)}",
        f"BACKEND_API_URL={shlex.quote(settings.BACKEND_API_URL.rstrip('/'))}",
        f"SANDBOX_API_JWT={shlex.quote(sandbox_api_jwt)}",
        f"TEMPORAL_ADDRESS={shlex.quote(settings.TEMPORAL_ADDRESS)}",
        f"TEMPORAL_NAMESPACE={shlex.quote(settings.TEMPORAL_NAMESPACE)}",
        f"TEMPORAL_TASK_QUEUE={shlex.quote(temporal_task_queue)}",
        f"TEMPORAL_API_KEY={shlex.quote(settings.TEMPORAL_API_KEY)}",
        f"TEMPORAL_TLS_ENABLED={shlex.quote('true' if (settings.TEMPORAL_TLS_ENABLED or settings.TEMPORAL_API_KEY) else 'false')}",
        f"AI_GATEWAY_URL={shlex.quote(settings.AI_GATEWAY_URL)}",
        f"AI_GATEWAY_API_KEY={shlex.quote(settings.AI_GATEWAY_API_KEY)}",
        f"MODEL_REASONING={shlex.quote(settings.MODEL_REASONING)}",
        f"MODEL_EXTRACTION={shlex.quote(settings.MODEL_EXTRACTION)}",
        f"MODEL_CODING={shlex.quote(settings.MODEL_CODING)}",
        "EOF",
        "chown ubuntu:ubuntu /opt/circulex/sandbox.env && chmod 600 /opt/circulex/sandbox.env",
        "",
        "cd /opt/circulex/circulex-agent-runtime",
    ]
    if runtime_repo:
        deploy_key = normalize_multiline_secret(settings.EC2_AGENT_RUNTIME_DEPLOY_KEY)
        ssh_env = ""
        if deploy_key:
            lines.extend(
                [
                    "mkdir -p /home/ubuntu/.ssh && chmod 700 /home/ubuntu/.ssh",
                    "ssh-keyscan -H github.com >> /home/ubuntu/.ssh/known_hosts 2>/dev/null || true",
                    "cat <<'DEPLOY_KEY' > /home/ubuntu/.ssh/circulex_runtime_deploy_key",
                    deploy_key,
                    "DEPLOY_KEY",
                    "chmod 600 /home/ubuntu/.ssh/circulex_runtime_deploy_key",
                    "chown -R ubuntu:ubuntu /home/ubuntu/.ssh",
                ]
            )
            ssh_env = (
                "GIT_SSH_COMMAND='ssh -i /home/ubuntu/.ssh/circulex_runtime_deploy_key "
                "-o IdentitiesOnly=yes -o UserKnownHostsFile=/home/ubuntu/.ssh/known_hosts "
                "-o StrictHostKeyChecking=accept-new' "
            )
        lines.extend(
            [
                "if [ ! -d .git ]; then",
                f"  sudo -u ubuntu -H env {ssh_env}git clone {shlex.quote(runtime_repo)} .",
                "else",
                f"  sudo -u ubuntu -H env {ssh_env}git pull --ff-only",
                "fi",
            ]
        )
    lines.extend(
        [
            "if [ -f pyproject.toml ]; then",
            "  sudo -u ubuntu -H env PATH=\"/home/ubuntu/.local/bin:$PATH\" bash -lc 'uv sync --frozen || uv sync'",
            "fi",
            "",
            "# Register systemd service so circulex-agent-runtime auto-starts on stop/start resume",
            "cat <<'SERVICE' > /etc/systemd/system/circulex-agent-runtime.service",
            "[Unit]",
            "Description=Circulex Agent Runtime Temporal Worker",
            "After=network-online.target",
            "Wants=network-online.target",
            "",
            "[Service]",
            "User=ubuntu",
            "WorkingDirectory=/opt/circulex/circulex-agent-runtime",
            "EnvironmentFile=/opt/circulex/sandbox.env",
            "Environment=PATH=/home/ubuntu/.local/share/mise/shims:/home/ubuntu/.local/bin:/usr/local/bin:/usr/bin:/bin",
            "ExecStart=/home/ubuntu/.local/bin/uv run circulex-agent-runtime",
            "Restart=always",
            "RestartSec=5",
            "",
            "[Install]",
            "WantedBy=multi-user.target",
            "SERVICE",
            "",
            "systemctl daemon-reload",
            "systemctl enable --now circulex-agent-runtime.service",
        ]
    )
    script = "\n".join(lines) + "\n"
    return base64.b64encode(script.encode("utf-8")).decode("ascii")


def _dedupe_non_empty(values: Iterable[str]) -> list[str]:
    result: list[str] = []
    for value in values:
        normalized = value.strip()
        if normalized and normalized not in result:
            result.append(normalized)
    return result


def _candidate_instance_types(primary_type: str | None) -> list[str]:
    return _dedupe_non_empty(
        (
            primary_type or settings.EC2_SANDBOX_INSTANCE_TYPE,
            settings.EC2_SANDBOX_INSTANCE_TYPE,
            *settings.EC2_SANDBOX_FALLBACK_INSTANCE_TYPES,
        )
    )


def _candidate_subnets() -> list[str | None]:
    subnets = _dedupe_non_empty(settings.EC2_SANDBOX_SUBNET_IDS)
    return list(subnets) if subnets else [None]


async def provision_sandbox_instance(
    *,
    circular_id: str,
    team_id: str,
    s3_object_key: str,
    temporal_task_queue: str,
    instance_type: str | None = None,
    sandbox_api_jwt: str = "",
) -> dict[str, Any]:
    """Launches an isolated EC2 sandbox instance for a regulatory circular."""
    if not settings.EC2_LAUNCH_TEMPLATE_ID and not settings.EC2_SANDBOX_AMI_ID:
        raise ValueError(
            "Either EC2_LAUNCH_TEMPLATE_ID or EC2_SANDBOX_AMI_ID must be configured."
        )

    candidate_types = _candidate_instance_types(instance_type)
    if not candidate_types:
        raise ValueError("No EC2 sandbox instance type configured.")
    candidate_subnets = _candidate_subnets()
    user_data_b64 = build_sandbox_user_data(
        circular_id=circular_id,
        s3_object_key=s3_object_key,
        temporal_task_queue=temporal_task_queue,
        sandbox_api_jwt=sandbox_api_jwt,
    )

    params: dict[str, Any] = {
        "MinCount": 1,
        "MaxCount": 1,
        "UserData": user_data_b64,
        "MetadataOptions": {
            "HttpEndpoint": "enabled",
            "HttpTokens": "required",
            "HttpPutResponseHopLimit": 1,
        },
        "TagSpecifications": [
            {
                "ResourceType": "instance",
                "Tags": [
                    {"Key": "Name", "Value": f"circulex-sandbox-{circular_id[:8]}"},
                    {"Key": "CircularId", "Value": circular_id},
                    {"Key": "TeamId", "Value": team_id},
                    {"Key": "ManagedBy", "Value": "circulex"},
                    {"Key": "AutoCleanup", "Value": "true"},
                ],
            }
        ],
    }

    if settings.EC2_SANDBOX_AMI_ID:
        params["ImageId"] = settings.EC2_SANDBOX_AMI_ID

    if settings.EC2_LAUNCH_TEMPLATE_ID:
        params["LaunchTemplate"] = {
            "LaunchTemplateId": settings.EC2_LAUNCH_TEMPLATE_ID,
            "Version": "$Latest",
        }
    else:
        if settings.EC2_SANDBOX_SECURITY_GROUP_IDS:
            params["SecurityGroupIds"] = settings.EC2_SANDBOX_SECURITY_GROUP_IDS
        if settings.EC2_SANDBOX_INSTANCE_PROFILE_ARN:
            params["IamInstanceProfile"] = {
                "Arn": settings.EC2_SANDBOX_INSTANCE_PROFILE_ARN
            }
        params["BlockDeviceMappings"] = [
            {
                "DeviceName": "/dev/sda1",
                "Ebs": {
                    "VolumeSize": settings.EC2_SANDBOX_EBS_VOLUME_GB,
                    "VolumeType": settings.EC2_SANDBOX_EBS_VOLUME_TYPE,
                    "DeleteOnTermination": True,
                    "Encrypted": True,
                },
            }
        ]

    resp: dict[str, Any] | None = None
    chosen_type = candidate_types[0]
    last_capacity_error: ClientError | None = None

    async with get_ec2_client() as ec2:
        for candidate_type in candidate_types:
            for candidate_subnet in candidate_subnets:
                attempt_params = {**params, "InstanceType": candidate_type}
                if candidate_subnet:
                    attempt_params["SubnetId"] = candidate_subnet
                try:
                    resp = await ec2.run_instances(**attempt_params)
                    chosen_type = candidate_type
                    break
                except ClientError as exc:
                    if (
                        exc.response.get("Error", {}).get("Code")
                        != "InsufficientInstanceCapacity"
                    ):
                        raise
                    last_capacity_error = exc
                    logger.warning(
                        "EC2 capacity unavailable for instance_type=%s subnet_id=%s; trying next fallback",
                        candidate_type,
                        candidate_subnet or "auto",
                    )
            if resp is not None:
                break

    if resp is None:
        raise last_capacity_error or RuntimeError(
            "EC2 RunInstances failed without a response."
        )

    instance = resp["Instances"][0]
    return {
        "instance_id": instance["InstanceId"],
        "instance_type": instance.get("InstanceType", chosen_type),
        "ami_id": instance.get("ImageId", settings.EC2_SANDBOX_AMI_ID or None),
        "region": settings.AWS_REGION,
        "ebs_volume_gb": settings.EC2_SANDBOX_EBS_VOLUME_GB,
        "ebs_volume_type": settings.EC2_SANDBOX_EBS_VOLUME_TYPE,
        "state": instance.get("State", {}).get("Name", "pending"),
    }


async def describe_instance_state(instance_id: str) -> str:
    """Returns the current EC2 instance state name (e.g. pending, running, stopped, terminated)."""
    async with get_ec2_client() as ec2:
        resp = await ec2.describe_instances(InstanceIds=[instance_id])
    reservations = resp.get("Reservations", [])
    if not reservations or not reservations[0].get("Instances"):
        return "terminated"
    return str(reservations[0]["Instances"][0].get("State", {}).get("Name", "unknown"))


async def stop_instance(instance_id: str) -> None:
    """Stops an EC2 sandbox instance while preserving its EBS volume."""
    async with get_ec2_client() as ec2:
        await ec2.stop_instances(InstanceIds=[instance_id])


async def start_instance(instance_id: str) -> None:
    """Starts a previously stopped EC2 sandbox instance."""
    async with get_ec2_client() as ec2:
        await ec2.start_instances(InstanceIds=[instance_id])


async def terminate_instance(instance_id: str) -> None:
    """Terminates an EC2 sandbox instance and cleans up its ephemeral EBS volume."""
    async with get_ec2_client() as ec2:
        await ec2.terminate_instances(InstanceIds=[instance_id])
