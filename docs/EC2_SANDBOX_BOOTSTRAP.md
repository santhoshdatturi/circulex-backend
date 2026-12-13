# EC2 Sandbox Provisioning & Bootstrap Reference

This document details how `circulex-backend` provisions isolated EC2 sandboxes and every command executed on the instance during boot (`UserData`), as implemented in [ec2.py](../app/infrastructure/providers/ec2.py) and [sandbox.pkr.hcl](../infra/packer/sandbox.pkr.hcl).

---

## 1. Golden AMI Baseline (`infra/packer/sandbox.pkr.hcl`)

Before any EC2 instance boots, the Golden AMI (`Ubuntu 24.04 LTS`, `x86_64`) already contains:

- **System packages:** `git`, `curl`, `jq`, `ca-certificates`, `build-essential`, `unzip`, AWS CLI v2
- **Runtimes & agents:**
  - `uv` (`/home/ubuntu/.local/bin/uv`) + Python `3.12`
  - `mise` (per-repo language toolchains)
  - `strands-agents/box`
  - `goose` CLI
- **Directories (owned by `ubuntu:ubuntu`):**
  - `/opt/circulex/circulex-agent-runtime` (optionally pre-cloned and `uv sync`ed if baked with `runtime_repo_url`)
  - `/opt/circulex/workspace`

---

## 2. EC2 Launch & Capacity Fallback (`provision_sandbox_instance`)

When Temporal executes `provision_sandbox_ec2`, [`provision_sandbox_instance`](../app/infrastructure/providers/ec2.py#L140) calls `ec2:RunInstances` with:

- **Launch Template (`EC2_LAUNCH_TEMPLATE_ID`):** Preferred source for AMI (`ImageId`), Security Group (`sg-...`), IAM Instance Profile (`CirculexSandboxInstanceProfile`), and encrypted 30 GiB `gp3` root EBS volume (`DeleteOnTermination=true`).
  - The Launch Template should **not** hardcode a `NetworkInterfaces` entry with a single `SubnetId`, so `RunInstances` can span multiple Availability Zones.
- **Fallback parameters (when `EC2_LAUNCH_TEMPLATE_ID` is empty):** Uses `EC2_SANDBOX_AMI_ID`, `EC2_SANDBOX_SECURITY_GROUP_IDS`, `EC2_SANDBOX_INSTANCE_PROFILE_ARN`, and an encrypted 30 GiB `gp3` root volume.
- **Multi-AZ & Free-Tier Fallback Loop:**
  - Candidate instance types: `EC2_SANDBOX_INSTANCE_TYPE` followed by `EC2_SANDBOX_FALLBACK_INSTANCE_TYPES` (currently `x86_64` Free Tier options: `m7i-flex.large`, `t8i.small`, `t3.small`, `t8i.micro`, `t3.micro`).
  - Candidate subnets: `EC2_SANDBOX_SUBNET_IDS` in order (or `[None]` so AWS picks an AZ automatically when empty).
  - Iterates all subnets for the primary instance type first; on `ClientError` with `InsufficientInstanceCapacity`, tries the next subnet/AZ and then the next fallback instance type. Any other AWS error raises immediately.
- **Instance Tags:** `Name=circulex-sandbox-<circular_id[:8]>`, `CircularId`, `TeamId`, `ManagedBy=circulex`, `AutoCleanup=true`.

---

## 3. Cloud-Init Bootstrap Script (`build_sandbox_user_data`)

[`build_sandbox_user_data`](../app/infrastructure/providers/ec2.py#L40) generates a base64-encoded `bash` script executed as `root` on initial instance boot:

### Step 1: Shell safety, logging & AppArmor `userns` profile for `box`
```bash
#!/usr/bin/env bash
set -euo pipefail
exec > >(tee /var/log/circulex-bootstrap.log) 2>&1
```
All bootstrap stdout/stderr is captured in `/var/log/circulex-bootstrap.log`. To keep Ubuntu 24.04's `kernel.apparmor_restrict_unprivileged_userns=1` enabled for sandboxed workloads while allowing `box` to create its namespace (`H0401`), `box` and `strands-box-contain-trampoline` are placed in root-owned `/opt/strands-box/` (with `/home/ubuntu/.local/bin/box` symlinked) and granted `userns,` via `/etc/apparmor.d/strands-box-contain-trampoline`. Additionally, `provision_sandbox_instance` enforces IMDSv2 (`HttpTokens=required`, `HttpPutResponseHopLimit=1`).

### Step 2: Write `/opt/circulex/sandbox.env`
Writes shell-quoted environment variables read by the `systemd` unit:

| Variable | Source (`Settings` / Workflow) | Purpose |
| --- | --- | --- |
| `CIRCULAR_ID` | `CircularWorkflowInput.circular_id` | Target regulatory circular UUID |
| `AWS_REGION` | `settings.AWS_REGION` | AWS region for S3 and SSM access |
| `AWS_S3_BUCKET_NAME` | `settings.AWS_S3_BUCKET_NAME` | S3 bucket holding source circular PDFs and reports |
| `CIRCULAR_S3_KEY` | `CircularWorkflowInput.s3_object_key` | S3 key of the uploaded circular document |
| `BACKEND_API_URL` | `settings.BACKEND_API_URL` | Reachable backend API base URL including version prefix (e.g. `https://<host>/v1`) |
| `SANDBOX_API_JWT` | `create_sandbox_jwt(...)` | Circular- and team-scoped HS256 JWT (`aud=circulex-sandbox`) |
| `TEMPORAL_ADDRESS` | `settings.TEMPORAL_ADDRESS` | Reachable Temporal gRPC endpoint (must **not** be `localhost:7233` for remote EC2) |
| `TEMPORAL_NAMESPACE` | `settings.TEMPORAL_NAMESPACE` | Temporal namespace |
| `TEMPORAL_TASK_QUEUE` | `sandbox-<circular_id>` | Per-circular Temporal activity queue polled by this sandbox |
| `AI_GATEWAY_URL` | `settings.AI_GATEWAY_URL` | OpenAI-compatible AI Gateway base URL |
| `MODEL_REASONING` | `settings.MODEL_REASONING` | Deterministic model ID for `reasoning` tier (`PolicyMapper`, `Supervisor`) |
| `MODEL_EXTRACTION` | `settings.MODEL_EXTRACTION` | Deterministic model ID for `extraction` tier (`CircularInterpreter`) |
| `MODEL_CODING` | `settings.MODEL_CODING` | Deterministic model ID for `coding` tier (`Goose`) |

*(Note: `AI_GATEWAY_API_KEY` is never written to `sandbox.env` or EC2 UserData; `circulex-agent-runtime` reads it from AWS SSM `/circulex/sandbox/ai-gateway-api-key` via `CirculexSandboxRole`.)*

### Step 3: Fetch/update `circulex-agent-runtime` (when `EC2_AGENT_RUNTIME_REPO_URL` is set)
```bash
export PATH="/home/ubuntu/.local/bin:$PATH"
cd /opt/circulex/circulex-agent-runtime

mkdir -p /home/ubuntu/.ssh && chmod 700 /home/ubuntu/.ssh
ssh-keyscan -H github.com >> /home/ubuntu/.ssh/known_hosts 2>/dev/null || true
aws ssm get-parameter --region "$AWS_REGION" \
  --name /circulex/sandbox/github-deploy-key \
  --with-decryption --query Parameter.Value --output text \
  > /home/ubuntu/.ssh/circulex_runtime_deploy_key
chmod 600 /home/ubuntu/.ssh/circulex_runtime_deploy_key
chown -R ubuntu:ubuntu /home/ubuntu/.ssh
export GIT_SSH_COMMAND='ssh -i /home/ubuntu/.ssh/circulex_runtime_deploy_key -o IdentitiesOnly=yes'

if [ ! -d .git ]; then
  git clone "$EC2_AGENT_RUNTIME_REPO_URL" .
else
  git pull --ff-only
fi
```

### Step 4: Sync Python dependencies
```bash
if [ -f pyproject.toml ]; then
  uv sync --frozen || uv sync
fi
```

### Step 5: Register and start `circulex-agent-runtime.service`
Writes `/etc/systemd/system/circulex-agent-runtime.service` and enables it:

- Runs as `User=ubuntu` in `/opt/circulex/circulex-agent-runtime`
- Loads `EnvironmentFile=/opt/circulex/sandbox.env`
- Executes `/home/ubuntu/.local/bin/uv run circulex-agent-runtime`
- Sets `Restart=always`, `RestartSec=5`, and `WantedBy=multi-user.target`
- Runs `systemctl daemon-reload` and `systemctl enable --now circulex-agent-runtime.service`

Because the unit is enabled via `systemd`, stopping (`stop_instances`) and resuming (`start_instances`) the EC2 instance during human PR review automatically restarts `circulex-agent-runtime.service` without re-running `UserData`.

---

## 4. Runtime Flow & Debugging

1. **Temporal Activity Dispatch:** `CircularImplementationWorkflow` schedules `run_compliance_pipeline` on `sandbox-<circular_id>` with `schedule_to_start_timeout=TEMPORAL_SANDBOX_BOOT_TIMEOUT_SECONDS` (default `300s`).
   - If you see `TIMEOUT_TYPE_SCHEDULE_TO_START`, the EC2 instance reached `running` without a worker polling `sandbox-<circular_id>` in time. Check:
     - `TEMPORAL_ADDRESS` in `/opt/circulex/sandbox.env` is reachable from EC2 (not `localhost:7233`)
     - `/var/log/circulex-bootstrap.log` (SSM/git/uv errors)
     - `systemctl status circulex-agent-runtime` and `journalctl -u circulex-agent-runtime -n 100`
2. **GitHub Token Minting:** Instead of storing long-lived GitHub App keys on EC2, the runtime calls `POST {BACKEND_API_URL}/internal/sandboxes/{circular_id}/github-token` with `Authorization: Bearer {SANDBOX_API_JWT}` to obtain 1-hour installation tokens scoped strictly to the circular's target repository IDs.
3. **Failure & Retry:** Failed circulars (`status=failed`) can be restarted via `POST /v1/circulars/{circular_id}/retry`, which resets failed/in-progress `CircularRepository` links and `SandboxInstance`, then re-launches the Temporal workflow.
