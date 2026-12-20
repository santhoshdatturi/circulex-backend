# PostgreSQL, SQLModel & Alembic Rules

Mandatory conventions for database models, schemas, queries, sessions, and migrations in `circulex-backend`:

## 1. Models & Schemas
- **Table Models vs. API Schemas:** Database persistence models use `SQLModel` with `table=True` in `app/models/`. Non-database API request/response schemas and DTOs inherit from `pydantic.BaseModel` (using `ConfigDict(from_attributes=True)` when validating from ORM models).
- **Shared `*Base` Mixins:** Only introduce a `*Base(SQLModel)` mixin when its fields are genuinely shared across a `table=True` model and other schemas (e.g., `CircularBase`). Never put database-only arguments (`sa_column`, `index`, `unique`, `foreign_key`) on a shared `*Base` class. Otherwise, define all columns directly on the `table=True` model.
- **Separate `*Read` Schemas Only When Needed:** Return `table=True` models directly from FastAPI routes when the API response exposes the same fields, avoiding 1:1 `*Read` clones and redundant `*.model_validate(...)` calls. Only define a separate `*Read` schema when the response must redact sensitive columns (e.g., `McpServerRead` hiding `encrypted_auth_config`), reshape nested relationships (e.g., `CircularRead`), or omit internal columns (e.g., `CircularRepositoryRead`).
- **Enums via `CHECK` Constraints:** For new enum columns, define Python `StrEnum`s on SQLModel columns via `check_enum()` in `app/models/common.py` (`sa.Enum(..., native_enum=False, create_constraint=True, values_callable=lambda cls: [m.value for m in cls])`) instead of PostgreSQL native `ENUM` types.
- **UTC Timestamps:** Always store timezone-aware UTC datetimes via `datetime.now(UTC)`.
- **Export Registration:** Re-export all `table=True` models from `app/models/__init__.py` so Alembic's `env.py` discovers every table automatically.

## 2. Query Placement, Sessions & Transactions
- **Routes vs. Services:** Straightforward single-table reads, listings, and leaf deletions live directly in API routes (`app/api/rest/`). Complex joins, multi-entity mutations, and constraint-to-domain error handling live in dedicated functions in `app/services/`.
- **AsyncSession Only:** All database access uses `sqlalchemy.ext.asyncio.AsyncSession` via `app.infrastructure.database.get_db_session`. Never mix synchronous `Session` calls.
- **Flush Discipline:** Routes and services call `db.flush()` and `db.refresh(...)` rather than `db.commit()` during request-scoped transactions; `get_db_session` commits on request success and rolls back on exception.
- **Sensitive Column Deferral:** Use `.options(defer(...))` on read/list ORM queries when a `*Read` schema omits sensitive or large columns (for example, `McpServer.encrypted_auth_config` in `list_mcp_servers`), avoiding deferral when downstream code reads that attribute in `AsyncSession`.
- **Optimistic Savepoint Inserts:** For `INSERT` paths with FK fallback creation (such as `ensure_user_and_team_exist`), flush inside `async with db.begin_nested():` and run the fallback only on `IntegrityError` rather than unconditional `SELECT` pre-checks.

## 3. Migrations
- **Important**: Never run any of these commands without permission
- **Alembic Only:** Schema changes are tracked in `migrations/versions/` via `just db-makemigrations` and applied with `just db-migrate` (using `DATABASE_URL_UNPOOLED` when configured, falling back to `DATABASE_URL`).
- **Clean Lifespan:** Never run `SQLModel.metadata.create_all()` in production `app/main.py` lifespan.
