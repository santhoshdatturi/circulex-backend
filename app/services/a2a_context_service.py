import json
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import delete as sa_delete
from sqlalchemy import or_, tuple_
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from app.core.config import settings
from app.models.a2a import (
    A2AContext,
    A2ATaskEventRecord,
    A2ATaskRecord,
    A2ATaskVersionRecord,
    team_owner_key,
)
from app.services import auth_service

MAX_CONTEXT_MESSAGES = 20
_MAX_MESSAGE_CHARS = 2000

_CONTEXT_DEFAULT_BINDINGS: tuple[tuple[frozenset[str], str, str], ...] = (
    (
        frozenset(
            {
                "retry-circular",
                "get-compliance-report",
                "get-implementation-spec",
                "get-circular-usage",
                "update-circular",
                "manage-parameter-proposal",
            }
        ),
        "circular_id",
        "active_circular_id",
    ),
    (frozenset({"get-file-download-url"}), "file_id", "active_file_id"),
    (frozenset({"manage-parameter-proposal"}), "proposal_id", "active_proposal_id"),
    (frozenset({"test-mcp-server"}), "server_id", "active_mcp_server_id"),
)


@dataclass(frozen=True, slots=True)
class ConversationContextSnapshot:
    """Read-only snapshot of an A2A conversation's working memory and recent turns."""

    context_id: str
    active_circular_id: str | None = None
    active_file_id: str | None = None
    active_proposal_id: str | None = None
    active_mcp_server_id: str | None = None
    pending_skill: str | None = None
    pending_params: dict[str, Any] = field(default_factory=dict)
    messages: tuple[dict[str, str], ...] = ()

    def active_entities(self) -> dict[str, str]:
        """Returns populated working-memory entity IDs keyed by context attribute."""
        pairs = (
            ("active_circular_id", self.active_circular_id),
            ("active_file_id", self.active_file_id),
            ("active_proposal_id", self.active_proposal_id),
            ("active_mcp_server_id", self.active_mcp_server_id),
        )
        return {key: value for key, value in pairs if value}


def apply_context_defaults(
    skill_id: str,
    params: dict[str, Any],
    context: ConversationContextSnapshot | None,
) -> dict[str, Any]:
    """Backfills omitted entity IDs on a routed skill from active working memory."""
    if context is None:
        return params
    merged = dict(params)
    for scoped_skills, param_key, context_attr in _CONTEXT_DEFAULT_BINDINGS:
        if skill_id not in scoped_skills or merged.get(param_key):
            continue
        default_value = getattr(context, context_attr)
        if default_value:
            merged[param_key] = default_value
    return merged


def _parse_optional_uuid(raw: Any) -> UUID | None:
    if isinstance(raw, UUID):
        return raw
    if isinstance(raw, str) and raw.strip():
        try:
            return UUID(raw.strip())
        except ValueError:
            return None
    return None


def _first_valid_uuid(candidates: list[Any]) -> str | None:
    for candidate in candidates:
        parsed = _parse_optional_uuid(candidate)
        if parsed is not None:
            return str(parsed)
    return None


def _truncate_text(text: str, limit: int = _MAX_MESSAGE_CHARS) -> str:
    cleaned = text.strip()
    if len(cleaned) <= limit:
        return cleaned
    return f"{cleaned[: limit - 3]}..."


def as_dict(value: Any) -> dict[str, Any]:
    """Returns `value` if it is a dict, otherwise an empty dict."""
    return value if isinstance(value, dict) else {}


def extract_context_entities(
    skill_id: str | None,
    params: dict[str, Any] | None,
    result: dict[str, Any] | None,
) -> dict[str, str]:
    """Extracts active domain entity IDs from a skill invocation's params and result."""
    entities: dict[str, str] = {}
    p = params or {}
    r = result or {}

    circular_obj = as_dict(r.get("circular"))
    report_obj = as_dict(r.get("report"))
    usage_obj = as_dict(r.get("usage"))
    circulars_list = r.get("circulars")
    single_circular_id = (
        circulars_list[0].get("id")
        if isinstance(circulars_list, list)
        and len(circulars_list) == 1
        and isinstance(circulars_list[0], dict)
        else None
    )
    circular_id = _first_valid_uuid(
        [
            circular_obj.get("id"),
            report_obj.get("circular_id"),
            usage_obj.get("circular_id"),
            p.get("circular_id"),
            single_circular_id,
        ]
    )
    if circular_id is not None:
        entities["circular_id"] = circular_id

    file_id = _first_valid_uuid(
        [r.get("file_id"), circular_obj.get("file_id"), p.get("file_id")]
    )
    if file_id is not None:
        entities["file_id"] = file_id

    proposal_obj = as_dict(r.get("proposal"))
    proposal_candidate = proposal_obj.get("id") or p.get("proposal_id")
    if isinstance(proposal_candidate, str) and proposal_candidate.strip():
        entities["proposal_id"] = proposal_candidate.strip()

    if not (skill_id == "manage-mcp-servers" and r.get("deleted_server_id")):
        mcp_obj = as_dict(r.get("mcp_server"))
        nested_result = as_dict(r.get("result"))
        nested_server = as_dict(nested_result.get("server"))
        mcp_server_id = _first_valid_uuid(
            [mcp_obj.get("id"), nested_server.get("id"), p.get("server_id")]
        )
        if mcp_server_id is not None:
            entities["mcp_server_id"] = mcp_server_id

    return entities


def to_snapshot(ctx: A2AContext | None) -> ConversationContextSnapshot | None:
    """Converts a persisted A2AContext row into a lightweight immutable snapshot."""
    if ctx is None:
        return None
    normalized_messages: list[dict[str, str]] = []
    for entry in ctx.messages or []:
        if not isinstance(entry, dict):
            continue
        role = entry.get("role")
        content = entry.get("content")
        if (
            role in ("user", "assistant")
            and isinstance(content, str)
            and content.strip()
        ):
            normalized_messages.append({"role": role, "content": content})

    return ConversationContextSnapshot(
        context_id=ctx.context_id,
        active_circular_id=(
            str(ctx.active_circular_id) if ctx.active_circular_id is not None else None
        ),
        active_file_id=(
            str(ctx.active_file_id) if ctx.active_file_id is not None else None
        ),
        active_proposal_id=ctx.active_proposal_id,
        active_mcp_server_id=(
            str(ctx.active_mcp_server_id)
            if ctx.active_mcp_server_id is not None
            else None
        ),
        pending_skill=ctx.pending_skill,
        pending_params=dict(ctx.pending_params or {}),
        messages=tuple(normalized_messages[-MAX_CONTEXT_MESSAGES:]),
    )


async def load_context(
    db: AsyncSession,
    *,
    team_id: str,
    context_id: str,
) -> A2AContext | None:
    """Loads the tenant-scoped A2A conversation context if one exists."""
    cleaned_id = context_id.strip()
    if not cleaned_id:
        return None
    result = await db.execute(
        select(A2AContext).where(
            col(A2AContext.team_id) == team_id,
            col(A2AContext.context_id) == cleaned_id,
        )
    )
    return result.scalar_one_or_none()


async def get_or_create_context(
    db: AsyncSession,
    *,
    team_id: str,
    user_id: str,
    context_id: str,
) -> A2AContext:
    """Gets or creates a tenant-scoped A2AContext row safely under concurrency."""
    existing = await load_context(db, team_id=team_id, context_id=context_id)
    if existing is not None:
        return existing

    await auth_service.ensure_user_and_team_exist(db, user_id=user_id, team_id=team_id)
    now = datetime.now(UTC)
    created = A2AContext(
        team_id=team_id,
        user_id=user_id,
        context_id=context_id.strip(),
        pending_params={},
        messages=[],
        created_at=now,
        updated_at=now,
    )
    try:
        async with db.begin_nested():
            db.add(created)
            await db.flush()
        return created
    except IntegrityError:
        concurrent = await load_context(db, team_id=team_id, context_id=context_id)
        if concurrent is None:
            raise
        return concurrent


async def record_turn(
    db: AsyncSession,
    *,
    team_id: str,
    user_id: str,
    context_id: str,
    user_text: str,
    assistant_text: str,
    skill_id: str | None = None,
    params: dict[str, Any] | None = None,
    result: dict[str, Any] | None = None,
    pending_skill: str | None = None,
    pending_params: dict[str, Any] | None = None,
    clear_pending: bool = False,
) -> A2AContext:
    """Appends a turn to the conversation history and updates active working entities."""
    ctx = await get_or_create_context(
        db, team_id=team_id, user_id=user_id, context_id=context_id
    )
    entities = extract_context_entities(skill_id, params, result)

    if "circular_id" in entities:
        ctx.active_circular_id = _parse_optional_uuid(entities["circular_id"])
    if "file_id" in entities:
        ctx.active_file_id = _parse_optional_uuid(entities["file_id"])
    if "proposal_id" in entities:
        ctx.active_proposal_id = entities["proposal_id"]
    if "mcp_server_id" in entities:
        ctx.active_mcp_server_id = _parse_optional_uuid(entities["mcp_server_id"])

    deleted_server_id = (result or {}).get("deleted_server_id")
    if (
        skill_id == "manage-mcp-servers"
        and deleted_server_id
        and str(ctx.active_mcp_server_id) == str(deleted_server_id)
    ):
        ctx.active_mcp_server_id = None

    if clear_pending:
        ctx.pending_skill = None
        ctx.pending_params = {}
    elif pending_skill is not None:
        ctx.pending_skill = pending_skill
        ctx.pending_params = json.loads(json.dumps(pending_params or {}, default=str))

    now_iso = datetime.now(UTC).isoformat()
    effective_user_text = user_text.strip()
    if not effective_user_text and skill_id:
        effective_user_text = json.dumps(
            {"skill": skill_id, **(params or {})}, default=str
        )

    updated_messages = list(ctx.messages or [])
    if effective_user_text:
        user_entry: dict[str, Any] = {
            "role": "user",
            "content": _truncate_text(effective_user_text),
            "timestamp": now_iso,
        }
        if skill_id:
            user_entry["skill"] = skill_id
        updated_messages.append(user_entry)
    if assistant_text.strip():
        assistant_entry: dict[str, Any] = {
            "role": "assistant",
            "content": _truncate_text(assistant_text),
            "timestamp": now_iso,
        }
        if skill_id:
            assistant_entry["skill"] = skill_id
        if entities:
            assistant_entry["entities"] = entities
        updated_messages.append(assistant_entry)

    ctx.messages = updated_messages[-MAX_CONTEXT_MESSAGES:]
    ctx.updated_at = datetime.now(UTC)
    db.add(ctx)
    await db.flush()
    return ctx


async def list_contexts(
    db: AsyncSession,
    *,
    team_id: str,
    limit: int = 50,
    offset: int = 0,
) -> list[A2AContext]:
    """Lists persisted A2A conversation contexts for a team, newest first."""
    stmt = (
        select(A2AContext)
        .where(col(A2AContext.team_id) == team_id)
        .order_by(col(A2AContext.updated_at).desc())
        .offset(offset)
        .limit(limit)
    )
    return list((await db.execute(stmt)).scalars().all())


async def _delete_tasks_by_ids(
    db: AsyncSession, task_ids: list[str]
) -> tuple[int, int, int]:
    if not task_ids:
        return 0, 0, 0
    counts: list[int] = []
    for model, fk_col, returning_col in (
        (A2ATaskEventRecord, A2ATaskEventRecord.task_id, A2ATaskEventRecord.seq),
        (
            A2ATaskVersionRecord,
            A2ATaskVersionRecord.task_id,
            A2ATaskVersionRecord.task_id,
        ),
        (A2ATaskRecord, A2ATaskRecord.id, A2ATaskRecord.id),
    ):
        deleted = (
            (
                await db.execute(
                    sa_delete(model)
                    .where(col(fk_col).in_(task_ids))
                    .returning(col(returning_col))
                )
            )
            .scalars()
            .all()
        )
        counts.append(len(deleted))
    return counts[2], counts[1], counts[0]


async def delete_context(
    db: AsyncSession,
    *,
    team_id: str,
    context_id: str,
) -> dict[str, int] | None:
    """Deletes a team's A2A conversation context and its persisted A2A tasks."""
    cleaned_id = context_id.strip()
    deleted_ctx_ids = (
        (
            await db.execute(
                sa_delete(A2AContext)
                .where(
                    col(A2AContext.team_id) == team_id,
                    col(A2AContext.context_id) == cleaned_id,
                )
                .returning(col(A2AContext.id))
            )
        )
        .scalars()
        .all()
    )
    owner = team_owner_key(team_id)
    task_ids = list(
        (
            await db.execute(
                select(A2ATaskRecord.id).where(
                    col(A2ATaskRecord.owner) == owner,
                    col(A2ATaskRecord.context_id) == cleaned_id,
                )
            )
        )
        .scalars()
        .all()
    )
    if not deleted_ctx_ids and not task_ids:
        return None

    deleted_tasks, deleted_versions, deleted_events = await _delete_tasks_by_ids(
        db, task_ids
    )
    await db.flush()
    return {
        "deleted_contexts": len(deleted_ctx_ids),
        "deleted_tasks": deleted_tasks,
        "deleted_task_versions": deleted_versions,
        "deleted_task_events": deleted_events,
    }


async def delete_team_a2a_state(db: AsyncSession, *, team_id: str) -> None:
    """Deletes all A2A contexts and persisted tasks owned by a team."""
    await db.execute(sa_delete(A2AContext).where(col(A2AContext.team_id) == team_id))
    owner = team_owner_key(team_id)
    task_ids = list(
        (
            await db.execute(
                select(A2ATaskRecord.id).where(col(A2ATaskRecord.owner) == owner)
            )
        )
        .scalars()
        .all()
    )
    await _delete_tasks_by_ids(db, task_ids)


async def cleanup_stale_a2a_state(
    db: AsyncSession,
    *,
    retention_days: int | None = None,
) -> dict[str, int]:
    """Deletes expired A2A conversation contexts, tasks, versions, and events."""
    days = retention_days if retention_days is not None else settings.A2A_RETENTION_DAYS
    cutoff_utc = datetime.now(UTC) - timedelta(days=days)
    cutoff_naive = cutoff_utc.replace(tzinfo=None)

    deleted_contexts = (
        await db.execute(
            sa_delete(A2AContext)
            .where(col(A2AContext.updated_at) <= cutoff_utc)
            .returning(col(A2AContext.team_id), col(A2AContext.context_id))
        )
    ).all()
    stale_pairs = [(team_owner_key(row[0]), row[1]) for row in deleted_contexts]

    task_filter = col(A2ATaskRecord.last_updated).is_not(None) & (
        col(A2ATaskRecord.last_updated) <= cutoff_naive
    )
    if stale_pairs:
        task_filter = or_(
            task_filter,
            tuple_(col(A2ATaskRecord.owner), col(A2ATaskRecord.context_id)).in_(
                stale_pairs
            ),
        )

    stale_task_ids = list(
        (await db.execute(select(A2ATaskRecord.id).where(task_filter))).scalars().all()
    )
    deleted_tasks, deleted_versions, deleted_events = await _delete_tasks_by_ids(
        db, stale_task_ids
    )
    await db.flush()
    return {
        "retention_days": days,
        "deleted_contexts": len(deleted_contexts),
        "deleted_tasks": deleted_tasks,
        "deleted_task_versions": deleted_versions,
        "deleted_task_events": deleted_events,
    }
