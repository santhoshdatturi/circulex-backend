from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, TypeVar, cast
from uuid import UUID

from pydantic import BaseModel
from pydantic import ValidationError as PydanticValidationError
from sqlalchemy import delete as sa_delete
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import defer
from sqlmodel import col, select

from app.a2a.agent_card import AGENT_NAME, build_circulex_skills
from app.a2a.router import InputRequired
from app.api.dependencies import AuthenticatedCaller
from app.core.constants import TeamRole
from app.core.errors import (
    CircularTargetsRequired,
    Forbidden,
    McpServerNotFound,
    ValidationFailed,
)
from app.models.circular import (
    CircularCreate,
    CircularRead,
    CircularStatus,
    CircularUpdate,
)
from app.models.compliance_report import (
    CheckerDecisionRequest,
    MakerSubmitRequest,
)
from app.models.file import FileUploadRequest, FileUploadResponse, StoredFile
from app.models.github import ConnectedRepository
from app.models.mcp import (
    McpServer,
    McpServerCreate,
    McpServerRead,
    McpServerUpdate,
)
from app.services import (
    circular_service,
    compliance_report_service,
    mcp_service,
    storage_service,
    usage_reporting_service,
)

ADMIN_ROLES = (TeamRole.ADMIN,)
ANALYST_ROLES = (TeamRole.ADMIN, TeamRole.ANALYST)
REVIEWER_ROLES = (TeamRole.ADMIN, TeamRole.REVIEWER)

_ModelT = TypeVar("_ModelT", bound=BaseModel)


@dataclass(frozen=True, slots=True)
class SkillSpec:
    """Registered A2A skill handler and its optional role allowlist."""

    handler: Callable[
        [AsyncSession, AuthenticatedCaller, dict[str, Any]],
        Awaitable[tuple[dict[str, Any], str] | InputRequired],
    ]
    allowed_roles: tuple[TeamRole, ...] | None = None


def require_role(caller: AuthenticatedCaller, allowed: tuple[TeamRole, ...]) -> None:
    """Raises Forbidden if the caller's role is not in `allowed`."""
    if caller.team_role not in allowed:
        raise Forbidden("You do not have permission to perform this action.")


def _validate_model(
    model_cls: type[_ModelT], data: dict[str, Any], *, label: str
) -> _ModelT:
    try:
        return model_cls.model_validate(data)
    except PydanticValidationError as exc:
        raise ValidationFailed(f"Invalid {label} payload: {exc}") from exc


def _parse_int_param(
    raw_value: Any,
    *,
    default: int,
    minimum: int,
    maximum: int | None,
    field_name: str,
) -> int:
    if raw_value is None or (
        isinstance(raw_value, str) and raw_value.strip().lower() in ("", "none", "null")
    ):
        return default
    try:
        parsed = int(raw_value)
    except (TypeError, ValueError) as exc:
        raise ValidationFailed(f"'{field_name}' must be an integer.") from exc
    bounded = max(parsed, minimum)
    return min(bounded, maximum) if maximum is not None else bounded


def _require_uuid(params: dict[str, Any], field_name: str) -> UUID:
    raw_value = params.get(field_name)
    if not isinstance(raw_value, str) or not raw_value.strip():
        raise ValidationFailed(f"'{field_name}' (UUID) is required.")
    try:
        return UUID(raw_value.strip())
    except ValueError as exc:
        raise ValidationFailed(f"'{field_name}' must be a valid UUID.") from exc


async def _list_team_repositories(
    db: AsyncSession, team_id: str
) -> list[ConnectedRepository]:
    return list(
        (
            await db.execute(
                select(ConnectedRepository)
                .where(col(ConnectedRepository.team_id) == team_id)
                .order_by(col(ConnectedRepository.created_at).desc())
            )
        )
        .scalars()
        .all()
    )


def build_capabilities_result() -> tuple[dict[str, Any], str]:
    """Returns the structured payload and summary text for the `capabilities` skill."""
    skills_data = [
        {
            "id": skill.id,
            "name": skill.name,
            "description": skill.description,
            "examples": list(skill.examples),
            "requires_auth": bool(skill.security_requirements),
        }
        for skill in build_circulex_skills()
    ]
    summary_lines = [
        f"{AGENT_NAME} exposes {len(skills_data)} capabilities via one A2A endpoint:",
        *(f"- {item['id']}: {item['name']}" for item in skills_data),
        (
            "Pass JSON (or natural language) in your A2A message; include "
            "'Authorization: Bearer <agent-token>' for team-scoped operations."
        ),
    ]
    return {"agent": AGENT_NAME, "skills": skills_data}, "\n".join(summary_lines)


async def handle_request_upload_url(
    db: AsyncSession,
    caller: AuthenticatedCaller,
    params: dict[str, Any],
) -> tuple[dict[str, Any], str]:
    upload_req = _validate_model(FileUploadRequest, params, label="upload URL")
    stored_file, upload_url = await storage_service.create_upload_url(
        db,
        team_id=caller.team_id,
        user_id=caller.user_id,
        filename=upload_req.filename,
        mime_type=upload_req.mime_type,
        scope=upload_req.scope,
    )
    payload = FileUploadResponse(
        file_id=stored_file.id,
        object_key=stored_file.object_key,
        upload_url=upload_url,
    ).model_dump(mode="json")
    return (
        payload,
        f"Generated upload URL for '{stored_file.filename}' (file_id={stored_file.id}).",
    )


async def handle_list_circulars(
    db: AsyncSession,
    caller: AuthenticatedCaller,
    params: dict[str, Any],
) -> tuple[dict[str, Any], str]:
    if params.get("circular_id"):
        circular_id = _require_uuid(params, "circular_id")
        circular_read = await circular_service.get_circular_read(
            db, circular_id=circular_id, team_id=caller.team_id
        )
        data = circular_read.model_dump(mode="json")
        return (
            {"circular": data},
            f"Circular '{circular_read.title}' ({circular_read.id}) has status '{circular_read.status}'.",
        )

    raw_status = params.get("status")
    circular_status: CircularStatus | None = None
    if isinstance(raw_status, str):
        cleaned_status = raw_status.strip().lower()
        if cleaned_status and cleaned_status not in ("none", "null", "all"):
            try:
                circular_status = CircularStatus(cleaned_status)
            except ValueError as exc:
                raise ValidationFailed(
                    f"Invalid circular status '{raw_status}'."
                ) from exc

    limit = _parse_int_param(
        params.get("limit"),
        default=50,
        minimum=1,
        maximum=100,
        field_name="limit",
    )
    offset = _parse_int_param(
        params.get("offset"),
        default=0,
        minimum=0,
        maximum=None,
        field_name="offset",
    )
    circulars = await circular_service.list_circulars(
        db,
        team_id=caller.team_id,
        status=circular_status,
        limit=limit,
        offset=offset,
    )
    items = [CircularRead.model_validate(c).model_dump(mode="json") for c in circulars]
    return (
        {"circulars": items, "count": len(items)},
        f"Found {len(items)} regulatory circular(s) for team '{caller.team_id}'.",
    )


async def handle_submit_circular(
    db: AsyncSession,
    caller: AuthenticatedCaller,
    params: dict[str, Any],
) -> tuple[dict[str, Any], str] | InputRequired:
    normalized_params = (
        {**params, "source_url": params["url"]}
        if "url" in params and "source_url" not in params
        else params
    )
    create_payload = _validate_model(
        CircularCreate, normalized_params, label="circular submission"
    )
    try:
        circular = await circular_service.create_circular(
            db,
            team_id=caller.team_id,
            user_id=caller.user_id,
            payload=create_payload,
        )
    except CircularTargetsRequired as exc:
        repos = await _list_team_repositories(db, caller.team_id)
        return InputRequired(
            message=exc.safe_message,
            data={
                "missing_fields": ["repository_ids"],
                "available_repositories": [
                    {
                        "id": str(repo.id),
                        "full_name": repo.full_name,
                        "default_branch": repo.default_branch,
                    }
                    for repo in repos
                ],
            },
        )
    data = CircularRead.model_validate(circular).model_dump(mode="json")
    summary = (
        f"Accepted circular '{circular.title}' ({circular.id}); "
        "fetching source URL and queuing compliance processing."
        if circular.status == CircularStatus.INGESTING
        else f"Queued circular '{circular.title}' ({circular.id}) for compliance processing."
    )
    return {"circular": data}, summary


async def handle_retry_circular(
    db: AsyncSession,
    caller: AuthenticatedCaller,
    params: dict[str, Any],
) -> tuple[dict[str, Any], str]:
    circular_id = _require_uuid(params, "circular_id")
    circular = await circular_service.retry_circular(
        db,
        circular_id=circular_id,
        team_id=caller.team_id,
    )
    data = CircularRead.model_validate(circular).model_dump(mode="json")
    return (
        {"circular": data},
        f"Restarted compliance processing for circular '{circular.title}' ({circular.id}).",
    )


async def handle_compliance_report(
    db: AsyncSession,
    caller: AuthenticatedCaller,
    params: dict[str, Any],
) -> tuple[dict[str, Any], str]:
    circular_id = _require_uuid(params, "circular_id")
    report = await compliance_report_service.get_compliance_report(
        db,
        circular_id=circular_id,
        team_id=caller.team_id,
    )
    return (
        {"report": report.model_dump(mode="json")},
        (
            f"Retrieved compliance report for circular {circular_id} "
            f"({len(report.obligation_mappings)} obligation mapping(s), "
            f"{len(report.parameter_proposals)} parameter proposal(s))."
        ),
    )


async def handle_implementation_spec(
    db: AsyncSession,
    caller: AuthenticatedCaller,
    params: dict[str, Any],
) -> tuple[dict[str, Any], str]:
    circular_id = _require_uuid(params, "circular_id")
    content = await compliance_report_service.get_implementation_spec(
        db,
        circular_id=circular_id,
        team_id=caller.team_id,
    )
    summary = (
        content
        if content is not None
        else f"Implementation spec is not available yet for circular {circular_id}."
    )
    return {"implementation_spec": content or ""}, summary


async def handle_manage_proposal(
    db: AsyncSession,
    caller: AuthenticatedCaller,
    params: dict[str, Any],
) -> tuple[dict[str, Any], str]:
    circular_id = _require_uuid(params, "circular_id")
    proposal_id = str(params.get("proposal_id") or "").strip()
    if not proposal_id:
        raise ValidationFailed("'proposal_id' is required.")
    action = str(params.get("action") or "").strip().lower()

    if action == "submit":
        require_role(caller, ANALYST_ROLES)
        req = _validate_model(
            MakerSubmitRequest,
            {
                "proposed_value": params.get("proposed_value"),
                "note": params.get("note"),
            },
            label="maker",
        )
        view = await compliance_report_service.submit_maker_proposal(
            db,
            circular_id=circular_id,
            team_id=caller.team_id,
            proposal_id=proposal_id,
            user_id=caller.user_id,
            payload=req,
        )
    elif action == "decide":
        require_role(caller, REVIEWER_ROLES)
        req = _validate_model(
            CheckerDecisionRequest,
            {"decision": params.get("decision"), "note": params.get("note")},
            label="checker decision",
        )
        view = await compliance_report_service.decide_checker_proposal(
            db,
            circular_id=circular_id,
            team_id=caller.team_id,
            proposal_id=proposal_id,
            user_id=caller.user_id,
            team_role=caller.team_role,
            payload=req,
        )
    else:
        raise ValidationFailed("'action' must be one of 'submit' or 'decide'.")

    return (
        {"proposal": view.model_dump(mode="json")},
        f"Proposal '{proposal_id}' updated to status '{view.status}'.",
    )


async def handle_list_resources(
    db: AsyncSession,
    caller: AuthenticatedCaller,
    _params: dict[str, Any],
) -> tuple[dict[str, Any], str]:
    repos = await _list_team_repositories(db, caller.team_id)
    mcp_servers = list(
        (
            await db.execute(
                select(McpServer)
                .where(col(McpServer.team_id) == caller.team_id)
                .options(defer(cast(Any, McpServer.encrypted_auth_config)))
                .order_by(col(McpServer.created_at).desc())
            )
        )
        .scalars()
        .all()
    )
    files = list(
        (
            await db.execute(
                select(StoredFile)
                .where(col(StoredFile.team_id) == caller.team_id)
                .order_by(col(StoredFile.created_at).desc())
                .limit(50)
            )
        )
        .scalars()
        .all()
    )
    return (
        {
            "repositories": [r.model_dump(mode="json") for r in repos],
            "mcp_servers": [
                McpServerRead.model_validate(s).model_dump(mode="json")
                for s in mcp_servers
            ],
            "files": [f.model_dump(mode="json") for f in files],
        },
        (
            f"Team '{caller.team_id}' has {len(repos)} repository/repositories, "
            f"{len(mcp_servers)} MCP server(s), and {len(files)} file(s)."
        ),
    )


async def handle_circular_usage(
    db: AsyncSession,
    caller: AuthenticatedCaller,
    params: dict[str, Any],
) -> tuple[dict[str, Any], str]:
    circular_id = _require_uuid(params, "circular_id")
    usage = await usage_reporting_service.get_circular_usage(
        db,
        circular_id=circular_id,
        team_id=caller.team_id,
    )
    return (
        {"usage": usage.model_dump(mode="json")},
        (
            f"Circular {circular_id} total cost is ${usage.total_cost_usd} "
            f"(outstanding=${usage.outstanding_cost_usd}, "
            f"settled=${usage.settled_cost_usd})."
        ),
    )


async def handle_team_usage_summary(
    db: AsyncSession,
    caller: AuthenticatedCaller,
    _params: dict[str, Any],
) -> tuple[dict[str, Any], str]:
    summary = await usage_reporting_service.get_team_usage_summary(
        db,
        team_id=caller.team_id,
    )
    return (
        {"summary": summary.model_dump(mode="json")},
        (
            f"Team '{caller.team_id}' usage summary: "
            f"total=${summary.total_cost_usd}, "
            f"outstanding=${summary.outstanding_cost_usd}, "
            f"settled=${summary.settled_cost_usd}."
        ),
    )


async def handle_update_circular(
    db: AsyncSession,
    caller: AuthenticatedCaller,
    params: dict[str, Any],
) -> tuple[dict[str, Any], str]:
    circular_id = _require_uuid(params, "circular_id")
    raw_update = {
        key: params[key]
        for key in (
            "title",
            "regulator",
            "reference_number",
            "notes",
            "repository_ids",
        )
        if key in params
    }
    payload = _validate_model(CircularUpdate, raw_update, label="circular update")
    updated = await circular_service.update_circular(
        db,
        circular_id=circular_id,
        team_id=caller.team_id,
        payload=payload,
    )
    data = CircularRead.model_validate(updated).model_dump(mode="json")
    return (
        {"circular": data},
        f"Updated circular '{updated.title}' ({updated.id}).",
    )


async def handle_file_download_url(
    db: AsyncSession,
    caller: AuthenticatedCaller,
    params: dict[str, Any],
) -> tuple[dict[str, Any], str]:
    file_id = _require_uuid(params, "file_id")
    download_url = await storage_service.generate_download_url(
        db,
        file_id=file_id,
        team_id=caller.team_id,
    )
    return (
        {"file_id": str(file_id), "download_url": download_url},
        f"Generated download URL for file {file_id}.",
    )


async def handle_test_mcp_server(
    db: AsyncSession,
    caller: AuthenticatedCaller,
    params: dict[str, Any],
) -> tuple[dict[str, Any], str]:
    server_id = _require_uuid(params, "server_id")
    result = await mcp_service.test_mcp_server(
        db,
        team_id=caller.team_id,
        server_id=server_id,
    )
    return (
        {"result": result.model_dump(mode="json")},
        f"MCP server {server_id} test status: '{result.server.status}'.",
    )


async def handle_manage_mcp_servers(
    db: AsyncSession,
    caller: AuthenticatedCaller,
    params: dict[str, Any],
) -> tuple[dict[str, Any], str]:
    action = str(params.get("action") or "").strip().lower()
    if action == "test":
        return await handle_test_mcp_server(db, caller, params)

    mcp_fields = ("name", "url", "transport", "auth_type", "auth_config", "is_active")
    if action == "create":
        raw_create = {key: params[key] for key in mcp_fields if key in params}
        payload = _validate_model(
            McpServerCreate, raw_create, label="MCP server create"
        )
        server = await mcp_service.create_mcp_server(
            db,
            team_id=caller.team_id,
            user_id=caller.user_id,
            payload=payload,
        )
        data = McpServerRead.model_validate(server).model_dump(mode="json")
        return (
            {"mcp_server": data},
            f"Created MCP server '{server.name or server.url}' ({server.id}).",
        )

    if action == "update":
        server_id = _require_uuid(params, "server_id")
        raw_update = {key: params[key] for key in mcp_fields if key in params}
        payload = _validate_model(
            McpServerUpdate, raw_update, label="MCP server update"
        )
        server = await mcp_service.update_mcp_server(
            db,
            team_id=caller.team_id,
            server_id=server_id,
            payload=payload,
        )
        data = McpServerRead.model_validate(server).model_dump(mode="json")
        return (
            {"mcp_server": data},
            f"Updated MCP server '{server.name or server.url}' ({server.id}).",
        )

    if action == "delete":
        server_id = _require_uuid(params, "server_id")
        stmt = (
            sa_delete(McpServer)
            .where(
                col(McpServer.id) == server_id,
                col(McpServer.team_id) == caller.team_id,
            )
            .returning(col(McpServer.id))
        )
        deleted_id = (await db.execute(stmt)).scalar_one_or_none()
        if deleted_id is None:
            raise McpServerNotFound(str(server_id))
        return (
            {"deleted_server_id": str(server_id)},
            f"Deleted MCP server {server_id}.",
        )

    raise ValidationFailed(
        "'action' must be one of 'create', 'update', 'delete', or 'test'."
    )


SKILL_REGISTRY: dict[str, SkillSpec] = {
    "request-upload-url": SkillSpec(handle_request_upload_url, ANALYST_ROLES),
    "list-circulars": SkillSpec(handle_list_circulars),
    "submit-circular": SkillSpec(handle_submit_circular, ANALYST_ROLES),
    "retry-circular": SkillSpec(handle_retry_circular, ANALYST_ROLES),
    "get-compliance-report": SkillSpec(handle_compliance_report),
    "get-implementation-spec": SkillSpec(handle_implementation_spec),
    "manage-parameter-proposal": SkillSpec(handle_manage_proposal),
    "list-connected-resources": SkillSpec(handle_list_resources),
    "get-circular-usage": SkillSpec(handle_circular_usage),
    "get-team-usage-summary": SkillSpec(handle_team_usage_summary),
    "update-circular": SkillSpec(handle_update_circular, ANALYST_ROLES),
    "get-file-download-url": SkillSpec(handle_file_download_url),
    "test-mcp-server": SkillSpec(handle_test_mcp_server, ADMIN_ROLES),
    "manage-mcp-servers": SkillSpec(handle_manage_mcp_servers, ADMIN_ROLES),
}
