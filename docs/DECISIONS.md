# Circulex Business & Architecture Decisions

Canonical record of product, security, and infrastructure decisions governing `circulex-backend`.

## 1. Separation of Control Plane vs. Agent Sandbox
- **Decision:** `circulex-backend` owns all cloud infrastructure provisioning (Packer AMI templates, EC2 Launch Templates, AWS IAM/EC2 lifecycle) and durable orchestration (Temporal workflows/control-plane worker). `circulex-agent-runtime` is strictly an execution package running inside each sandbox.
- **Rationale:** Keeps sandbox environments minimal, auditable, and decoupled from AWS provisioning credentials.

## 2. On-Demand, Isolated Compute Per Regulatory Circular
- **Decision:** Every regulatory circular runs in its own ephemeral EC2 sandbox provisioned on circular creation and terminated upon PR merge/closure.
- **Rationale:** Eliminates idle compute costs while guaranteeing filesystem, process, and network isolation between compliance tasks.
- **Cost Optimization During Human Review:** `EC2_SANDBOX_STOP_ON_PR_WAIT` controls whether Temporal pauses the EC2 (`stop_instances`) while waiting for compliance team PR review and resumes it (`start_instances`) on review feedback. `circulex-agent-runtime` runs as a `systemd` service (`circulex-agent-runtime.service`) so it starts automatically on both initial boot and resume.

## 3. Temporal as a Core, Fail-Fast Dependency
- **Decision:** Temporal is mandatory for the backend. The API connects to Temporal during application startup (`lifespan`) and always initiates `CircularImplementationWorkflow` when a circular is created.
- **Rationale:** Prevents silent orphan records in PostgreSQL. If Temporal is unreachable during circular creation, the request fails (`503 workflow_unavailable`) and rolls back the database transaction. On circular deletion, active workflows are signaled to terminate their EC2 sandbox before cleanup.

## 4. Automated Lifecycle Ownership (No Manual EC2 Controls)
- **Decision:** End users cannot manually start, stop, or terminate EC2 instances. The API exposes only a read-only status endpoint (`GET /v1/circulars/{circular_id}/sandbox`).
- **Rationale:** Ensures EC2 lifecycle state remains strictly synchronized with Temporal workflow state and GitHub PR events.

## 5. Multi-Tenant Storage & Least-Privilege Access
- **Decision:** All teams share one global S3 bucket partitioned by scope (`circulars/`, `reports/`, `users/`). Sandboxes receive only the circular ID and S3 object key, with read-only access to `circulars/*`, read/write access to `reports/*`, and read access to the sandbox SSM parameter prefix. Backend and sandbox IAM identities are strictly separated.
- **Rationale:** Enforces least privilege so sandboxes cannot delete source circulars, access unrelated storage scopes, or modify AWS infrastructure.

## 6. Golden AMI, Multi-AZ Launch & Private Runtime Delivery
- **Decision:** Base tooling (Ubuntu 24.04 LTS, `awscli`, `uv`, `mise`, `strands-agents/box`, `goose`, Python 3.12) is baked into a Golden AMI via Packer (`infra/packer/sandbox.pkr.hcl`), while the EC2 Launch Template (`EC2_LAUNCH_TEMPLATE_ID`) defines security group, IAM profile, and EBS sizing without pinning a single AZ subnet. See [EC2_SANDBOX_BOOTSTRAP.md](./EC2_SANDBOX_BOOTSTRAP.md) for the exact `UserData` commands and `systemd` setup.
- **Multi-AZ & Capacity Fallback:** `provision_sandbox_instance` tries `EC2_SANDBOX_SUBNET_IDS` across Availability Zones and falls back across `EC2_SANDBOX_FALLBACK_INSTANCE_TYPES` (`x86_64` Free Tier sizes) on `InsufficientInstanceCapacity`.
- **Private Repo & Scoped GitHub Access:** `circulex-agent-runtime` is pulled using a read-only `ed25519` GitHub Deploy Key stored in AWS SSM Parameter Store (`/circulex/sandbox/github-deploy-key`, `SecureString`). For target bank repositories, sandboxes receive a circular-scoped `SANDBOX_API_JWT` and exchange it on demand at `POST /v1/internal/sandboxes/{circular_id}/github-token` for 1-hour installation tokens scoped strictly to the circular's repository IDs.
- **Retry on Failure:** Failed circulars (`status=failed`) can be restarted via `POST /v1/circulars/{circular_id}/retry`, which resets failed/in-progress `CircularRepository` and `SandboxInstance` states and restarts the Temporal workflow.
- **Rationale:** Separates immutable OS tooling from AZ/capacity selection, avoids baking secrets into AMIs or exposing broad GitHub tokens to sandboxes, and lets users recover cleanly from transient sandbox failures.

## 7. Data Modeling & Naming Standards
- **Decision:** New database enums use `CHECK` constraints via `check_enum()` (`app/models/common.py`) per `docs/DATABASE_RULES.md`; non-DB API schemas use `pydantic.BaseModel`, and separate `*Read` schemas are defined only when redacting fields, omitting internal columns, or reshaping relationships (for example, `McpServerRead` and `CircularRead`).
- **Naming:** Always use full, unabbreviated canonical names for services, paths, and configuration keys without cutting off words (for example, `circulex-agent-runtime.service`, `/opt/circulex/circulex-agent-runtime`, and `EC2_AGENT_RUNTIME_REPO_URL` rather than shortened variants like `circulex-runtime`).
