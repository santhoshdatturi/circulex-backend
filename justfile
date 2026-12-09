# Set PowerShell as the default shell on Windows (ignored on Linux/macOS)
set windows-shell := ["powershell.exe", "-NoLogo", "-Command"]

# List all available recipes
default:
    @just --list

# -----------------------------------------------------------------------------
# Development & Testing
# -----------------------------------------------------------------------------

# Run local FastAPI dev server with auto-reload (pass --all for all network interfaces)
dev flag="":
    {{ if flag == "--all" { "uv run fastapi dev --host 0.0.0.0" } else { "uv run fastapi dev" } }}

# Run Temporal control-plane worker for EC2 sandbox lifecycle
temporal-worker:
    uv run python -m app.workers.temporal_worker

# Run tests locally via pytest
test:
    uv run pytest

# Run static type checking via ty
typecheck:
    uv run ty check

# Run lint and format checks via ruff
lint:
    uv run ruff check .
    uv run ruff format --check .

# Auto-format and fix lint issues via ruff
format:
    uv run ruff format .
    uv run ruff check --fix .

# -----------------------------------------------------------------------------
# Database Migrations (Alembic)
# -----------------------------------------------------------------------------

# Generate a new migration file by comparing models to live DB
db-makemigrations message="schema_update":
    uv run alembic revision --autogenerate -m "{{message}}"

# Apply all pending migrations to the database
db-migrate:
    uv run alembic upgrade head

# Roll back the latest migration by 1 step
db-rollback:
    uv run alembic downgrade -1

# Show migration history
db-history:
    uv run alembic history

# Show current applied migration in the database
db-current:
    uv run alembic current

# -----------------------------------------------------------------------------
# Cleanup (OS-Aware)
# -----------------------------------------------------------------------------

# Remove temporary files and caches
clean:
    @just _clean-{{ os() }}

[private]
_clean-windows:
    Get-ChildItem -Path . -Include __pycache__,*.pyc,*.pyo,*.egg-info,.pytest_cache,.ruff_cache,.mypy_cache,build,dist -Recurse -Force -ErrorAction SilentlyContinue | Remove-Item -Recurse -Force -ErrorAction SilentlyContinue

[private]
_clean-linux:
    find . -type d \( -name "__pycache__" -o -name "*.egg-info" -o -name ".pytest_cache" -o -name ".ruff_cache" -o -name ".mypy_cache" -o -name "build" -o -name "dist" \) -exec rm -rf {} + 2>/dev/null || true
    find . -type f -name "*.py[co]" -delete 2>/dev/null || true

[private]
_clean-macos:
    find . -type d \( -name "__pycache__" -o -name "*.egg-info" -o -name ".pytest_cache" -o -name ".ruff_cache" -o -name ".mypy_cache" -o -name "build" -o -name "dist" \) -exec rm -rf {} + 2>/dev/null || true
    find . -type f -name "*.py[co]" -delete 2>/dev/null || true
