#!/usr/bin/env bash
set -euo pipefail

# Deploy circulex-backend on the host to the exact remote branch HEAD (force-push safe).
# Can be run directly as ubuntu or as root (e.g. via AWS SSM RunShellScript).

APP_USER="${APP_USER:-ubuntu}"
REPO_DIR="${REPO_DIR:-/opt/circulex/circulex-backend}"
REMOTE="${REMOTE:-origin}"
BRANCH="${BRANCH:-main}"
AWS_REGION="${AWS_REGION:-ap-south-2}"
UV_BIN="${UV_BIN:-/home/ubuntu/.local/bin/uv}"
HEALTH_URL="${HEALTH_URL:-http://127.0.0.1:8000/health}"
SERVICES=("circulex-api" "circulex-worker")
SKIP_MIGRATIONS="${SKIP_MIGRATIONS:-false}"
FORCE_DEPLOY="${FORCE_DEPLOY:-false}"
DRY_RUN="${DRY_RUN:-false}"

usage() {
    cat <<EOF
Usage: $(basename "$0") [OPTIONS]

Deploy ${REPO_DIR} at ${REMOTE}/${BRANCH} HEAD (handles force pushes), run Alembic
database migrations against DATABASE_URL_UNPOOLED, seed baseline pricing rows,
and restart services.

Options:
  --skip-migrations   Skip 'uv run alembic upgrade head'
  --force             Deploy even if the target commit message contains [skip-deploy] or [no-deploy]
  --dry-run           Check current HEAD, remote ref, and unpooled DB target without changing state
  --branch <name>     Git branch to deploy (default: ${BRANCH})
  --remote <name>     Git remote to fetch from (default: ${REMOTE})
  -h, --help          Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --skip-migrations)
            SKIP_MIGRATIONS="true"
            shift
            ;;
        --force)
            FORCE_DEPLOY="true"
            shift
            ;;
        --dry-run)
            DRY_RUN="true"
            shift
            ;;
        --branch)
            BRANCH="${2:?Missing value for --branch}"
            shift 2
            ;;
        --remote)
            REMOTE="${2:?Missing value for --remote}"
            shift 2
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

run_as_app_user() {
    local cmd="$1"
    if [[ "$(id -un)" == "$APP_USER" ]]; then
        bash -lc "$cmd"
    else
        sudo -iu "$APP_USER" bash -lc "$cmd"
    fi
}

run_privileged() {
    if [[ "$(id -u)" -eq 0 ]]; then
        "$@"
    else
        sudo "$@"
    fi
}

echo "==> Checking current commit in ${REPO_DIR}"
BEFORE_COMMIT="$(run_as_app_user "cd '${REPO_DIR}' && git rev-parse --short HEAD")"
echo "    Current HEAD: ${BEFORE_COMMIT}"

if [[ "$DRY_RUN" == "true" ]]; then
    echo "==> Dry run: checking ${REMOTE}/${BRANCH} and unpooled DB config without modifying state"
    run_as_app_user "cd '${REPO_DIR}' && git ls-remote '${REMOTE}' 'refs/heads/${BRANCH}'"
    run_as_app_user "cd '${REPO_DIR}' && ENV=production AWS_REGION='${AWS_REGION}' '${UV_BIN}' run python -c 'import sys; from app.core.config import settings; u = settings.DATABASE_URL_UNPOOLED; assert u, \"DATABASE_URL_UNPOOLED is empty\"; print(\"Unpooled DB target:\", u.split(\"@\")[-1])'"
    exit 0
fi

echo "==> Fetching ${REMOTE}/${BRANCH} (force-push safe)"
run_as_app_user "cd '${REPO_DIR}' && git fetch --prune '${REMOTE}' '+refs/heads/${BRANCH}:refs/remotes/${REMOTE}/${BRANCH}'"

TARGET_MSG="$(run_as_app_user "cd '${REPO_DIR}' && git log -1 --format=%B '${REMOTE}/${BRANCH}'")"
if [[ "$FORCE_DEPLOY" != "true" ]] && [[ "$TARGET_MSG" == *"[skip-deploy]"* || "$TARGET_MSG" == *"[no-deploy]"* ]]; then
    TARGET_SHORT="$(run_as_app_user "cd '${REPO_DIR}' && git log -1 --oneline '${REMOTE}/${BRANCH}'")"
    echo "==> Skipping deploy for ${TARGET_SHORT} (commit message contains [skip-deploy] or [no-deploy]; pass --force to override)"
    exit 0
fi

echo "==> Resetting '${BRANCH}' to ${REMOTE}/${BRANCH}"
run_as_app_user "cd '${REPO_DIR}' && git checkout -B '${BRANCH}' '${REMOTE}/${BRANCH}' && git reset --hard '${REMOTE}/${BRANCH}'"

AFTER_COMMIT="$(run_as_app_user "cd '${REPO_DIR}' && git log -1 --oneline")"
echo "    Deployed HEAD: ${AFTER_COMMIT}"

echo "==> Syncing Python dependencies with uv"
run_as_app_user "cd '${REPO_DIR}' && '${UV_BIN}' sync --frozen"

if [[ "$SKIP_MIGRATIONS" != "true" ]]; then
    echo "==> Verifying DATABASE_URL_UNPOOLED and applying Alembic migrations"
    run_as_app_user "cd '${REPO_DIR}' && ENV=production AWS_REGION='${AWS_REGION}' '${UV_BIN}' run python -c 'from app.core.config import settings; u = settings.DATABASE_URL_UNPOOLED; assert u, \"DATABASE_URL_UNPOOLED is empty\"; print(\"    Unpooled DB target:\", u.split(\"@\")[-1])'"
    run_as_app_user "cd '${REPO_DIR}' && ENV=production AWS_REGION='${AWS_REGION}' '${UV_BIN}' run alembic upgrade head"
else
    echo "==> Skipping database migrations (--skip-migrations)"
fi

echo "==> Seeding missing baseline pricing catalog rows"
run_as_app_user "cd '${REPO_DIR}' && ENV=production AWS_REGION='${AWS_REGION}' '${UV_BIN}' run python -m app.scripts.seed_pricing"

echo "==> Restarting systemd services: ${SERVICES[*]}"
run_privileged systemctl restart "${SERVICES[@]}"

echo "==> Service status"
run_privileged systemctl --no-pager --lines=5 status "${SERVICES[@]}"

echo "==> Waiting for health check at ${HEALTH_URL}"
HEALTH_OK="false"
HTTP_CODE=""
for _ in $(seq 1 15); do
    HTTP_CODE="$(curl -s -o /dev/null -w '%{http_code}' "${HEALTH_URL}" || true)"
    if [[ "$HTTP_CODE" == "200" ]]; then
        HEALTH_OK="true"
        break
    fi
    sleep 1
done

if [[ "$HEALTH_OK" != "true" ]]; then
    echo "ERROR: Health check failed at ${HEALTH_URL} (last status: ${HTTP_CODE:-none})" >&2
    exit 1
fi

echo "==> Deploy complete (${BEFORE_COMMIT} -> ${AFTER_COMMIT}), health HTTP 200"
