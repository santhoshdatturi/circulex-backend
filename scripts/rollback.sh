#!/usr/bin/env bash
set -euo pipefail

# Roll back circulex-backend on the host to the immediate last commit (HEAD~1 by default).
# Can be run directly as ubuntu or as root (e.g. via AWS SSM RunShellScript).

APP_USER="${APP_USER:-ubuntu}"
REPO_DIR="${REPO_DIR:-/opt/circulex/circulex-backend}"
AWS_REGION="${AWS_REGION:-ap-south-2}"
UV_BIN="${UV_BIN:-/home/ubuntu/.local/bin/uv}"
HEALTH_URL="${HEALTH_URL:-http://127.0.0.1:8000/health}"
SERVICES=("circulex-api" "circulex-worker")
TARGET_REF="${TARGET_REF:-HEAD~1}"
SKIP_MIGRATIONS="${SKIP_MIGRATIONS:-false}"
DRY_RUN="${DRY_RUN:-false}"

usage() {
    cat <<EOF
Usage: $(basename "$0") [OPTIONS]

Roll back ${REPO_DIR} to the immediate previous commit (${TARGET_REF}), downgrade any
Alembic migrations introduced after the target commit against DATABASE_URL_UNPOOLED,
re-sync Python dependencies if needed, and restart services.

Options:
  --commit <hash>     Git commit hash (or ref) to roll back to (default: ${TARGET_REF})
  --target <ref>      Alias for --commit
  --skip-migrations   Skip Alembic downgrade checks and execution
  --dry-run           Show current HEAD, target commit, migration diff, and service status without changing state
  -h, --help          Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --commit|--target)
            TARGET_REF="${2:?Missing value for $1}"
            shift 2
            ;;
        --skip-migrations)
            SKIP_MIGRATIONS="true"
            shift
            ;;
        --dry-run)
            DRY_RUN="true"
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "Unknown option: $1" >&2
            usage >&2
            exit 1
            ;;
    esac
done

run_privileged() {
    if [[ "$(id -u)" -eq 0 ]]; then
        "$@"
    else
        sudo "$@"
    fi
}

# Run the entire git + migration + dependency phase in a single app-user shell
# to avoid repeated sudo login and uv/AWS config startup overhead.
run_app_phase() {
    if [[ "$(id -un)" == "$APP_USER" ]]; then
        REPO_DIR="$REPO_DIR" AWS_REGION="$AWS_REGION" UV_BIN="$UV_BIN" \
        TARGET_REF="$TARGET_REF" SKIP_MIGRATIONS="$SKIP_MIGRATIONS" DRY_RUN="$DRY_RUN" \
        bash -s
    else
        sudo -iu "$APP_USER" env \
            REPO_DIR="$REPO_DIR" AWS_REGION="$AWS_REGION" UV_BIN="$UV_BIN" \
            TARGET_REF="$TARGET_REF" SKIP_MIGRATIONS="$SKIP_MIGRATIONS" DRY_RUN="$DRY_RUN" \
            bash -s
    fi
}

run_app_phase <<'APP_PHASE_EOF'
set -euo pipefail
cd "$REPO_DIR"

PYTHON_BIN="${REPO_DIR}/.venv/bin/python"
if [[ ! -x "$PYTHON_BIN" ]]; then
    PYTHON_BIN=""
fi

run_python() {
    if [[ -n "$PYTHON_BIN" ]]; then
        "$PYTHON_BIN" "$@"
    else
        "$UV_BIN" run python "$@"
    fi
}

echo "==> Checking current commit and rollback target in ${REPO_DIR}"
BEFORE_FULL="$(git rev-parse HEAD)"
BEFORE_COMMIT="$(git log -1 --oneline HEAD)"
if ! TARGET_COMMIT="$(git rev-parse --verify "${TARGET_REF}^{commit}" 2>/dev/null)"; then
    echo "==> Commit '${TARGET_REF}' not found locally; fetching origin..."
    git fetch --prune origin
    TARGET_COMMIT="$(git rev-parse --verify "${TARGET_REF}^{commit}")"
fi
TARGET_SUMMARY="$(git log -1 --oneline "$TARGET_COMMIT")"

echo "    Current HEAD:    ${BEFORE_COMMIT}"
echo "    Rollback target: ${TARGET_SUMMARY} (${TARGET_REF})"

if [[ "$BEFORE_FULL" == "$TARGET_COMMIT" ]]; then
    echo "ERROR: Current HEAD is already at ${TARGET_COMMIT}." >&2
    exit 1
fi

ADDED_MIGRATIONS=""
MODIFIED_MIGRATIONS=""
if git merge-base --is-ancestor "$TARGET_COMMIT" HEAD; then
    ADDED_MIGRATIONS="$(git diff --diff-filter=A --name-only "$TARGET_COMMIT" HEAD -- migrations/versions/)"
    MODIFIED_MIGRATIONS="$(git diff --diff-filter=MR --name-only "$TARGET_COMMIT" HEAD -- migrations/versions/)"
else
    echo "WARNING: Target commit ${TARGET_COMMIT} is not an ancestor of HEAD; automatic Alembic migration diff/downgrade will be skipped." >&2
fi
ADDED_MIGRATIONS_CSV="$(printf '%s' "$ADDED_MIGRATIONS" | tr '\n' ',' | sed 's/,$//')"

if [[ "$DRY_RUN" == "true" ]]; then
    echo "==> Dry run: checking migration diff and unpooled DB target without modifying state"
    if [[ -n "$ADDED_MIGRATIONS_CSV" ]]; then
        echo "    Migrations added after target:"
        printf '%s\n' "$ADDED_MIGRATIONS" | sed 's/^/      /'
        ADDED_MIGRATIONS_CSV="$ADDED_MIGRATIONS_CSV" ENV=production AWS_REGION="$AWS_REGION" run_python - <<'PY'
import os
from pathlib import Path
from alembic.config import Config
from alembic.script import ScriptDirectory
from app.core.config import settings

added = {Path(p).resolve() for p in os.environ["ADDED_MIGRATIONS_CSV"].split(",") if p}
sd = ScriptDirectory.from_config(Config("alembic.ini"))
revs = {r.revision: r for r in sd.walk_revisions()}
added_revs = {r.revision for r in revs.values() if Path(r.path).resolve() in added}
targets = {
    d
    for rid in added_revs
    for d in (
        revs[rid].down_revision
        if isinstance(revs[rid].down_revision, tuple)
        else ((revs[rid].down_revision,) if revs[rid].down_revision else ())
    )
    if d and d not in added_revs
}
assert len(targets) <= 1, f"Multiple downgrade targets: {sorted(targets)}"
print("    Planned Alembic downgrade target:", next(iter(targets), "base"))
u = settings.DATABASE_URL_UNPOOLED
assert u, "DATABASE_URL_UNPOOLED is empty"
print("    Unpooled DB target:", u.split("@")[-1])
PY
    else
        echo "    No new Alembic migrations between target and HEAD."
        ENV=production AWS_REGION="$AWS_REGION" run_python -c 'from app.core.config import settings; u = settings.DATABASE_URL_UNPOOLED; assert u, "DATABASE_URL_UNPOOLED is empty"; print("    Unpooled DB target:", u.split("@")[-1])'
    fi
    if [[ -n "$MODIFIED_MIGRATIONS" ]]; then
        echo "    WARNING: Modified/renamed migration files detected:"
        printf '%s\n' "$MODIFIED_MIGRATIONS" | sed 's/^/      /'
    fi
    exit 0
fi

if [[ -n "$MODIFIED_MIGRATIONS" ]]; then
    echo "WARNING: Migration files were modified/renamed between target and HEAD:" >&2
    printf '%s\n' "$MODIFIED_MIGRATIONS" | sed 's/^/  /' >&2
fi

if [[ "$SKIP_MIGRATIONS" != "true" && -n "$ADDED_MIGRATIONS_CSV" ]]; then
    echo "==> Checking current Alembic revision and downgrading if needed"
    ADDED_MIGRATIONS_CSV="$ADDED_MIGRATIONS_CSV" ENV=production AWS_REGION="$AWS_REGION" run_python - <<'PY'
import asyncio
import os
from pathlib import Path
from alembic import command
from alembic.config import Config
from alembic.runtime.migration import MigrationContext
from alembic.script import ScriptDirectory
from sqlalchemy.ext.asyncio import create_async_engine
from app.core.config import settings

added = {Path(p).resolve() for p in os.environ["ADDED_MIGRATIONS_CSV"].split(",") if p}
cfg = Config("alembic.ini")
sd = ScriptDirectory.from_config(cfg)
revs = {r.revision: r for r in sd.walk_revisions()}
added_revs = {r.revision for r in revs.values() if Path(r.path).resolve() in added}
targets = {
    d
    for rid in added_revs
    for d in (
        revs[rid].down_revision
        if isinstance(revs[rid].down_revision, tuple)
        else ((revs[rid].down_revision,) if revs[rid].down_revision else ())
    )
    if d and d not in added_revs
}
assert len(targets) <= 1, f"Multiple downgrade targets: {sorted(targets)}"
downgrade_target = next(iter(targets), "base")

db_url = settings.DATABASE_URL_UNPOOLED
assert db_url, "DATABASE_URL_UNPOOLED is empty"
print(f"    Unpooled DB target: {db_url.split('@')[-1]}")

async def get_heads() -> tuple[str, ...]:
    engine = create_async_engine(db_url)
    try:
        async with engine.connect() as conn:
            return await conn.run_sync(lambda sc: MigrationContext.configure(sc).get_current_heads())
    finally:
        await engine.dispose()

current_heads = set(asyncio.run(get_heads()))
if current_heads & added_revs:
    print(f"==> Downgrading Alembic from {sorted(current_heads)} to {downgrade_target}")
    command.downgrade(cfg, downgrade_target)
else:
    print(f"==> Current DB revision ({sorted(current_heads) or ['none']}) is not among rolled-back migrations; skipping downgrade")
PY
elif [[ "$SKIP_MIGRATIONS" == "true" ]]; then
    echo "==> Skipping database migration rollback (--skip-migrations)"
else
    echo "==> No new migrations added after target commit; skipping Alembic downgrade"
fi

echo "==> Resetting working tree to ${TARGET_COMMIT}"
git reset --hard "$TARGET_COMMIT"

if [[ ! -x "${REPO_DIR}/.venv/bin/python" ]] || ! git diff --quiet "$TARGET_COMMIT" "$BEFORE_FULL" -- uv.lock pyproject.toml; then
    echo "==> Syncing Python dependencies with uv"
    "$UV_BIN" sync --frozen
else
    echo "==> Dependency lockfile unchanged; skipping uv sync"
fi

echo "==> Code rollback complete (${BEFORE_COMMIT} -> ${TARGET_SUMMARY})"
APP_PHASE_EOF

if [[ "$DRY_RUN" == "true" ]]; then
    run_privileged systemctl is-active "${SERVICES[@]}"
    exit 0
fi

echo "==> Restarting systemd services: ${SERVICES[*]}"
run_privileged systemctl restart "${SERVICES[@]}"

echo "==> Service status"
run_privileged systemctl --no-pager --lines=5 status "${SERVICES[@]}"

echo "==> Waiting for health check at ${HEALTH_URL}"
HEALTH_OK="false"
HTTP_CODE=""
for _ in $(seq 1 30); do
    HTTP_CODE="$(curl -s -o /dev/null -w '%{http_code}' "${HEALTH_URL}" || true)"
    if [[ "$HTTP_CODE" == "200" ]]; then
        HEALTH_OK="true"
        break
    fi
    sleep 0.5
done

if [[ "$HEALTH_OK" != "true" ]]; then
    echo "ERROR: Health check failed at ${HEALTH_URL} (last status: ${HTTP_CODE:-none})" >&2
    exit 1
fi

echo "==> Rollback complete, health HTTP 200"
