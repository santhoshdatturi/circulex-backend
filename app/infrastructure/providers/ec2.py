import base64
import shlex
from contextlib import asynccontextmanager
from typing import Any, AsyncGenerator

import aioboto3

from app.core.config import settings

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
) -> str:
    """Builds a base64-encoded cloud-init script to bootstrap circulex-agent-runtime."""
    runtime_repo = settings.EC2_AGENT_RUNTIME_REPO_URL.strip()
    lines = [
        "#!/usr/bin/env bash",
        "set -euo pipefail",
        "exec > >(tee /var/log/circulex-bootstrap.log) 2>&1",
        "",
        "cat <<'EOF' > /opt/circulex/sandbox.env",
        f"CIRCULAR_ID={shlex.quote(circular_id)}",
        f"AWS_REGION={shlex.quote(settings.AWS_REGION)}",
        f"AWS_S3_BUCKET_NAME={shlex.quote(settings.AWS_S3_BUCKET_NAME)}",
        f"CIRCULAR_S3_KEY={shlex.quote(s3_object_key)}",
        f"TEMPORAL_ADDRESS={shlex.quote(settings.TEMPORAL_ADDRESS)}",
        f"TEMPORAL_NAMESPACE={shlex.quote(settings.TEMPORAL_NAMESPACE)}",
        f"TEMPORAL_TASK_QUEUE={shlex.quote(temporal_task_queue)}",
        "EOF",
        "",
        'export PATH="/home/ubuntu/.local/bin:$PATH"',
        "cd /opt/circulex/circulex-agent-runtime",
    ]
    if runtime_repo:
        lines.extend(
            [
                "mkdir -p /home/ubuntu/.ssh && chmod 700 /home/ubuntu/.ssh",
                "ssh-keyscan -H github.com >> /home/ubuntu/.ssh/known_hosts 2>/dev/null || true",
                f"aws ssm get-parameter --region {shlex.quote(settings.AWS_REGION)} --name /circulex/sandbox/github-deploy-key --with-decryption --query Parameter.Value --output text > /home/ubuntu/.ssh/circulex_runtime_deploy_key",
                "chmod 600 /home/ubuntu/.ssh/circulex_runtime_deploy_key",
                "chown -R ubuntu:ubuntu /home/ubuntu/.ssh",
                "export GIT_SSH_COMMAND='ssh -i /home/ubuntu/.ssh/circulex_runtime_deploy_key -o IdentitiesOnly=yes'",
                "if [ ! -d .git ]; then",
                f"  git clone {shlex.quote(runtime_repo)} .",
                "else",
                "  git pull --ff-only",
                "fi",
            ]
        )
    lines.extend(
        [
            "if [ -f pyproject.toml ]; then",
            "  uv sync --frozen || uv sync",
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
            "Environment=PATH=/home/ubuntu/.local/bin:/usr/local/bin:/usr/bin:/bin",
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


async def provision_sandbox_instance(
    *,
    circular_id: str,
    team_id: str,
    s3_object_key: str,
    temporal_task_queue: str,
    instance_type: str | None = None,
) -> dict[str, Any]:
    """Launches an isolated EC2 sandbox instance for a regulatory circular."""
    if not settings.EC2_LAUNCH_TEMPLATE_ID and not settings.EC2_SANDBOX_AMI_ID:
        raise ValueError(
            "Either EC2_LAUNCH_TEMPLATE_ID or EC2_SANDBOX_AMI_ID must be configured."
        )

    chosen_type = instance_type or settings.EC2_SANDBOX_INSTANCE_TYPE
    user_data_b64 = build_sandbox_user_data(
        circular_id=circular_id,
        s3_object_key=s3_object_key,
        temporal_task_queue=temporal_task_queue,
    )

    params: dict[str, Any] = {
        "MinCount": 1,
        "MaxCount": 1,
        "InstanceType": chosen_type,
        "UserData": user_data_b64,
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
        if settings.EC2_SANDBOX_SUBNET_ID:
            params["SubnetId"] = settings.EC2_SANDBOX_SUBNET_ID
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
                    "VolumeSize": 30,
                    "VolumeType": "gp3",
                    "DeleteOnTermination": True,
                    "Encrypted": True,
                },
            }
        ]

    async with get_ec2_client() as ec2:
        resp = await ec2.run_instances(**params)

    instance = resp["Instances"][0]
    return {
        "instance_id": instance["InstanceId"],
        "instance_type": instance.get("InstanceType", chosen_type),
        "ami_id": instance.get("ImageId", settings.EC2_SANDBOX_AMI_ID or None),
        "region": settings.AWS_REGION,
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
