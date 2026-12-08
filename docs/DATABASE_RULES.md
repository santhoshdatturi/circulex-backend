# PostgreSQL, SQLModel & Alembic Rules

Mandatory conventions for database models, schemas, queries, sessions, and migrations in `circulex-backend`:

## 1. Models & Schemas
- **Table Models vs. API Schemas:** Persistence models use `table=True` in `app/models/` and inherit from a shared `*Base(SQLModel)` class. API request/response schemas (`*Create`, `*Update`, `*Read`) inherit from `*Base` or `SQLModel` without `table=True`.
- **Enums via `CHECK` Constraints:** Define Python `StrEnum`s directly on SQLModel columns via `sa.Enum(..., native_enum=False, create_constraint=True, values_callable=lambda cls: [m.value for m in cls])` instead of PostgreSQL native `ENUM` types.
- **UTC Timestamps:** Always store timezone-aware UTC datetimes via `datetime.now(UTC)`.
- **Export Registration:** Re-export all `table=True` models from `app/models/__init__.py` so Alembic's `env.py` discovers every table automatically.

## 2. Query Placement, Sessions & Transactions
- **Routes vs. Services:** Straightforward single-table reads, listings, and leaf deletions live directly in API routes (`app/api/rest/`). Complex joins, multi-entity mutations, and constraint-to-domain error handling live in dedicated functions in `app/services/`.
- **AsyncSession Only:** All database access uses `sqlalchemy.ext.asyncio.AsyncSession` via `app.infrastructure.database.get_db_session`. Never mix synchronous `Session` calls.
- **Flush Discipline:** Routes and services call `db.flush()` and `db.refresh(...)` rather than `db.commit()` during request-scoped transactions; `get_db_session` commits on request success and rolls back on exception.

## 3. Migrations
- **Imporatant**: Never run any of these commands without permission
- **Alembic Only:** Schema changes are tracked in `migrations/versions/` via `just db-makemigrations` and applied with `just db-migrate` (using `DATABASE_URL_UNPOOLED` when configured, falling back to `DATABASE_URL`).
- **Clean Lifespan:** Never run `SQLModel.metadata.create_all()` in production `app/main.py` lifespan.
