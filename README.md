# Circulex Backend

FastAPI backend for the Circulex regulatory compliance platform—handling multi-tenant team authentication, direct-to-S3 circular document storage, regulatory circular tracking, GitHub App repository connections, webhook synchronization, and the Circulex A2A (Agent-to-Agent) compliance endpoint.

## Tech Stack

- **Framework**: Python 3.12+, FastAPI, Pydantic Settings, [`a2a-sdk`](https://github.com/a2aproject/a2a-python)
- **Database**: PostgreSQL (`asyncpg`), SQLModel, Alembic migrations
- **Auth & Webhooks**: Clerk (`clerk-backend-api`, `pyjwt`, `svix`)
- **Object Storage**: AWS S3 / S3-compatible storage (`aioboto3`)
- **HTTP & Tooling**: `httpx`, `uv`, `just`, `ruff`, `ty`, `pytest`

## Prerequisites

- Python `>= 3.12` and [uv](https://docs.astral.sh/uv/)
- PostgreSQL database (e.g., Neon)
- AWS S3 (or S3-compatible bucket) with IAM permissions for `s3:PutObject`, `s3:GetObject`, `s3:DeleteObject` (plus `s3:ListBucket` on the bucket)
- Clerk project (Organizations enabled with roles `org:admin`, `org:analyst`, `org:reviewer`)
- GitHub App (for repository installation discovery and webhooks)

## Setup

1. **Install dependencies**

   ```bash
   uv sync
   ```

2. **Configure environment**

   Copy `.env.example` to `.env`:

   ```bash
   cp .env.example .env
   ```

   Key variables in `.env`:

   | Variable | Purpose |
   | --- | --- |
   | `ENV`, `DEBUG`, `API_V1_STR`, `CORS_ORIGINS` | Runtime mode, router prefix (`/v1` or `/api/v1`), and allowed frontend origins |
   | `DATABASE_URL`, `DATABASE_URL_UNPOOLED` | Async PostgreSQL connection string and direct Alembic migration URL |
   | `CLERK_SECRET_KEY`, `CLERK_PUBLISHABLE_KEY`, `CLERK_JWT_KEY`, `CLERK_WEBHOOK_SIGNING_SECRET` | Clerk JWT verification, backend API lookup, and Svix webhook verification |
   | `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`, `AWS_S3_BUCKET_NAME`, `AWS_S3_ENDPOINT_URL` | S3 bucket credentials and optional custom endpoint |
   | `CLEANUP_WEBHOOK_SECRET`, `STALE_FILE_MAX_AGE_MINUTES` | Bearer secret and TTL (default `60` minutes) for stale draft cleanup |
   | `GITHUB_APP_CLIENT_ID`, `GITHUB_APP_SLUG`, `GITHUB_APP_PRIVATE_KEY_PATH`, `GITHUB_WEBHOOK_SECRET`, `GITHUB_STATE_SECRET` | GitHub App JWT signing (via Client ID + PEM file path), install state HMAC, and webhook verification |
   | `A2A_JWT_SECRET`, `SANDBOX_JWT_SECRET` | HMAC-SHA256 secret for user-minted A2A Agent JWTs (`A2A_JWT_SECRET` falls back to `SANDBOX_JWT_SECRET`) |
   | `AI_GATEWAY_URL`, `AI_GATEWAY_API_KEY`, `MODEL_EXTRACTION`, `MODEL_REASONING` | Optional AI Gateway settings enabling natural-language A2A skill routing (OpenAI-compatible or Gemini) |

   > **Note (S3 CORS):** Because the frontend uploads files directly from the browser using presigned PUT URLs, configure CORS on your S3 bucket to allow `GET`, `PUT`, and `HEAD` from your frontend origin(s) with `AllowedHeaders: ["*"]` and `ExposeHeaders: ["ETag"]`.

### Production AWS Config (`systemd` / OS Environment Contract)

When running on AWS (no `.env` file), `app/core/config.py` loads configuration directly via `boto3` from AWS SSM Parameter Store (non-secret JSON at `AWS_SSM_CONFIG_PARAM`, default `/circulex/prod/backend`) and AWS Secrets Manager (secret JSON at `AWS_SECRETS_MANAGER_ID`, default `circulex/prod/backend`).

Because `pydantic-settings` decides which config sources to attach before `.env` is parsed, **you must set these as OS environment variables** (e.g., in your `systemd` unit files for `circulex-api` and `circulex-worker`):

```ini
[Service]
Environment=ENV=production
Environment=AWS_REGION=ap-south-2
```

- `ENV=production` (or `AWS_CONFIG_ENABLED=true`) activates AWS config loading and `settings.validate_production()` startup checks.
- `AWS_REGION` must match the region of your Secrets Manager secret and SSM parameter (`ap-south-2`).
- Set `AWS_SSM_CONFIG_PARAM=` (empty string) if you intentionally want to disable SSM Parameter Store loading; otherwise a missing parameter fails fast on startup.

3. **Run database migrations**

   ```bash
   uv run alembic upgrade head
   ```

4. **Start the development server**

   ```bash
   just dev
   # or
   uv run fastapi dev
   ```

## Commands (`justfile`)

| Command | Description |
| --- | --- |
| `just dev` | Run FastAPI dev server with auto-reload |
| `just lint` | Run `ruff check .` and `ruff format --check .` |
| `just format` | Format and auto-fix with `ruff` |
| `just typecheck` | Run static type checking with `ty check` |
| `just test` | Run async API test suite with `pytest` |
| `just db-migrate` | Apply Alembic migrations (`alembic upgrade head`) |

## Team Roles (RBAC)

- `org:admin`: Full team control, GitHub App & repository management, circular and file CRUD.
- `org:analyst`: Upload/create/edit/delete circulars and request upload URLs.
- `org:reviewer` / `org:member`: Read-only access to circulars, downloads, and connected repositories.

## API Overview

All application routes are mounted under `settings.API_V1_STR` (plus `/health` and `/` at root):

- **Dev Auth**: `POST /auth/session` *(active in `development` / `local` / `test`)*
- **Files**: `GET /files`, `POST /files/upload-url`, `GET /files/{file_id}/download-url`, `DELETE /files/{file_id}`
- **Circulars**: `GET /circulars`, `POST /circulars`, `GET /circulars/{circular_id}`, `PATCH /circulars/{circular_id}`, `DELETE /circulars/{circular_id}`, `POST /circulars/{circular_id}/retry`, `GET /circulars/{circular_id}/sandbox`, `GET /circulars/{circular_id}/usage`, `GET /circulars/{circular_id}/report`, Maker-Checker parameter proposals
- **Agent Tokens**: `GET /agent-tokens`, `POST /agent-tokens` (mints A2A Bearer JWTs inheriting caller role, or `org:admin`/`org:analyst`/`org:reviewer` when called by an admin), `DELETE /agent-tokens/{token_id}`
- **GitHub App & Repos**: `GET /github/install-url`, `POST /github/installations/callback`, `GET /github/installations`, `GET /github/installations/{installation_id}/available-repositories`, `DELETE /github/installations/{installation_id}`, `POST /github/repositories`, `GET /github/repositories`, `PATCH /github/repositories/{repository_id}`, `DELETE /github/repositories/{repository_id}`
- **A2A Protocol (Root-Mounted)**:
  - `GET /.well-known/agent-card.json` (and legacy `GET /.well-known/agent.json`): Public Agent Card publishing all 9 Circulex skills
  - `POST /a2a` (JSON-RPC 2.0) & `POST /a2a/message:send` (HTTP+JSON REST): Single-endpoint A2A execution supporting structured JSON (`{"skill": "..."}`) and natural-language routing, authenticated via `Authorization: Bearer <agent-token>` (except public `capabilities`)
- **Webhooks**:
  - `POST /webhooks/clerk` (Svix-verified Clerk user/team sync)
  - `POST /webhooks/github` (HMAC-SHA256 GitHub App installation events)
  - `POST /webhooks/files/cleanup` (`Authorization: Bearer <CLEANUP_WEBHOOK_SECRET>`, deletes unconfirmed `is_active = false` upload drafts older than `STALE_FILE_MAX_AGE_MINUTES`)
