# Agent Rules & Guidelines

Mandatory rules for all AI agents working in this repository.

## 1. Git Staging Discipline

- **Never touch the git staging area:** Never stage files (`git add`) or unstage files (`git restore --staged`, `git reset`). Leave staging completely untouched unless explicitly instructed by the user.
- **Never commit automatically.**

## 2. DRY & Architectural Reuse

- **Schema Inheritance:** Never duplicate fields across Pydantic schemas/DTOs. Inherit derived schemas from appropriate base schemas and declare only additional fields. Keep SQLModel table models and API schemas appropriately separated when their responsibilities differ.
- **Model Unpacking:** Prefer `**input_model.model_dump()` over manually mapping individual attributes when constructing compatible models. Use `exclude_unset`, `exclude`, or other appropriate options when necessary.
- **Shared Dependencies:** Never duplicate route dependencies, authentication handlers, or helpers across files. Consolidate them in `app.api.dependencies`, `app.core.security`, or the established equivalent modules.
- **Database Initialization:** Centralize database engine, session factory, and session dependency management in `app.infrastructure.database` or its established equivalent. Never duplicate database connection or session initialization.
- **Template Separation:** Never embed multi-line HTML strings inside Python routes. Place HTML templates in `app/templates/` and render using `Jinja2Templates`.

## 3. Layering & Database Access

- **Routes vs. Services (No Repository Layer):** Keep simple, straightforward single-table reads, listings, updates, and leaf deletions directly in API routers (`app/api/rest/`). Place complex joins, multi-entity workflows, cross-boundary orchestration (e.g., S3 + DB), and business transactions in dedicated functions inside `app/services/`. Do not add a separate repository layer or pass-through services.
- **Relational Hierarchy:** Model parent-child relationships using foreign keys and SQLModel relationships. Include ownership or tenant scope IDs on child records when required for efficient authorization and filtering. Never introduce unnecessary denormalization.
- **Direct Query Filtering:** Apply tenant, ownership, and scope filters directly in database queries. Never fetch records and filter them in Python/application memory.
- **No Redundant Existence Checks:** Avoid pre-flight existence queries before updates or deletions when the mutation result or database constraints can establish the outcome. Use affected row counts or supported `RETURNING` clauses where appropriate.
- **Transaction Integrity:** Group related database mutations into transactions. Ensure rollback on failure. Services must use `db.flush()` / `db.refresh(...)` rather than independent `db.commit()` calls when participating in request-scoped transactions managed by `get_db_session`.
- **Relationship Loading:** Prevent N+1 query problems using appropriate SQLAlchemy loading strategies such as `selectinload` or `joinedload`. Avoid unnecessary eager loading.
- **Database Constraints:** Prefer database-enforced foreign keys, uniqueness, and integrity constraints over application-only checks. Translate expected database constraint violations into appropriate domain errors.

## 4. Conventions, Architecture & Clarity

- **Think End-to-End & Follow Standards:** Design features around how they will be used in the end and how they connect across all parts of the system, keeping user-owned settings separate from dynamic external state. Solve implementation problems using standardized approaches, official packages/SDKs, and established project conventions and rules rather than ad-hoc custom logic.
- **Runtime Boundaries:** Keep control-plane APIs decoupled from isolated agent execution runtimes; never add runtime-to-backend callbacks unless explicitly requested. Any sanctioned internal callback in `app/api/rest/internal_sandboxes.py` must authenticate via a circular- and team-scoped `SANDBOX_API_JWT`, verify the sandbox is still active, and strictly resolve scoped, short-lived runtime credentials or configuration on demand.
- **Architecture & Layering:** Follow established project patterns. API routers handle HTTP concerns and simple straightforward queries; services handle complex joins, business workflows, and external integrations; infrastructure modules wrap DB, storage, and external providers. Never introduce competing architectural styles, unnecessary abstraction layers, or foreign directory structures.
- **Consistency:** Reuse existing naming conventions, error handling, dependency injection, and module organization before introducing new patterns.
- **Clarify When Confused or Contradicted:** If a requirement, file path, or instruction is ambiguous or contradicts established conventions, ask the developer before making assumptions.

## 5. Database, Models & Migrations

When designing, building, or modifying SQLModel table models, Pydantic schemas, queries, relationships, indexes, constraints, migrations, or database sessions, strictly follow `docs/DATABASE_RULES.md`.

- **SQLModel Conventions:** Distinguish persistence models (`table=True`) from API request/response schemas. Avoid exposing internal database fields unintentionally.
- **Session Discipline:** Follow the project's established asynchronous session strategy (`AsyncSession`). Never mix `Session` and `AsyncSession` patterns arbitrarily.
- **Migration Discipline:** Use Alembic for schema migrations. Never use `SQLModel.metadata.create_all()` as a substitute for production migrations.
- **Index Discipline:** Design indexes and unique constraints around actual query patterns and business requirements. Avoid redundant indexes.
- **Query Efficiency:** Avoid unnecessary database round trips, redundant joins, and loading entire entities when only selected fields are required.

## 6. Verification Discipline

- **Run Verification:** After making changes, run `just test`, the project's type checker, `just lint`, and `just format`, or their established equivalents.
- **Zero Diagnostics:** Never declare a task complete while type-checking, linting, or tests fail due to the changes. Resolve introduced issues before completion.
- **Runtime Sanity:** Verify the development server boots and modified endpoints or templates execute without errors when the environment supports runtime verification.
- **Report Limitations:** If verification cannot run because of missing dependencies, services, configuration, or environment restrictions, explicitly report what could not be verified. Never claim checks passed without executing them.

## 7. Dependency Management Discipline

- **Always Use `uv add`:** Never edit dependency declarations in `pyproject.toml` manually. Use `uv add <package>` or `uv add --dev <package>` to manage dependencies and synchronize `uv.lock`.
- **Avoid Unnecessary Dependencies:** Prefer existing project dependencies and standard-library functionality when sufficient.
- **Respect Existing Tooling:** Use the project's established `uv`, `just`, testing, linting, formatting, and type-checking configurations rather than introducing competing tools.

## 8. Error Handling & Security Hygiene

- **Never Expose Internal Infrastructure in HTTP Responses:** Never include server filesystem paths, `.env`/secret names, configuration state (`credentials not configured`, `key file not found`), `str(exc)`, stack traces, SQL errors, or provider/bucket internals in `AppError.safe_message` or any HTTP JSON response.
- **Log Internals Privately via `context`:** Pass debugging details only in `context={...}` so [error_handlers.py](app/api/error_handlers.py) logs them server-side while returning a safe, generic `safe_message` (e.g. `"GitHub integration is temporarily unavailable."`).
- **Use Explicit `ErrorCode` Values:** Add semantic `ErrorCode` entries in `app/core/errors.py` for expected failure cases so clients map localized/user-friendly copy purely by `code` and HTTP status rather than parsing backend strings.
- **Secret & SSRF Hygiene:** Encrypt third-party credentials at rest via `app.core.security`, store only non-secret display metadata in JSON, and validate user-supplied URLs against SSRF before outbound requests.
