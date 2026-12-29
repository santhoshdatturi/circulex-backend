import json
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, TypeVar, cast, override
from uuid import UUID

from a2a.server.agent_execution import AgentExecutor, RequestContext
from a2a.server.events import EventQueue
from a2a.server.tasks import TaskUpdater
from a2a.types import Part, Task, TaskState, TaskStatus
from fastapi import FastAPI
from google.protobuf.json_format import MessageToDict
from google.protobuf.struct_pb2 import Struct, Value
from google.protobuf.timestamp_pb2 import Timestamp
from pydantic import BaseModel
from pydantic import ValidationError as PydanticValidationError
from sqlalchemy import delete as sa_delete
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import defer
from sqlmodel import col, select

from app.a2a.agent_card import AGENT_NAME, build_circulex_skills
from app.a2a.router import (
    InputRequired,
    SkillMatch,
    SkillRouteResult,
    normalize_skill_id,
    route_natural_language_request,
)
from app.api.dependencies import (
    AuthenticatedCaller,
    authenticate_authorization_header,
)
from app.core.constants import TeamRole
from app.core.errors import (
    AppError,
    AuthenticationError,
    CircularTargetsRequired,
    Forbidden,
    McpServerNotFound,
    ValidationFailed,
)
from app.infrastructure.database import get_db_session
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
    usage_service,
)

logger = logging.getLogger(__name__)

_ADMIN_ROLES = (TeamRole.ADMIN,)
_ANALYST_ROLES = (TeamRole.ADMIN, TeamRole.ANALYST)
_REVIEWER_ROLES = (TeamRole.ADMIN, TeamRole.REVIEWER)

_ModelT = TypeVar("_ModelT", bound=BaseModel)


def _struct_part(payload: dict[str, Any]) -> Part:
    """Encodes a JSON-serializable dictionary into an A2A protobuf Data Part."""
    serializable = json.loads(json.dumps(payload, default=str))
    struct = Struct()
    struct.update(serializable)
    return Part(data=Value(struct_value=struct))


def _extract_request_payload(context: RequestContext) -> tuple[dict[str, Any], str]:
    """Extracts structured JSON/DataPart parameters and plain text from the request."""
    merged: dict[str, Any] = {}
    text_chunks: list[str] = []

    if context.message is not None:
        for part in context.message.parts:
            part_dict = MessageToDict(part, preserving_proto_field_name=True)
            data_value = part_dict.get("data")
            if isinstance(data_value, dict):
                merged.update(data_value)
            text_value = part_dict.get("text")
            if isinstance(text_value, str) and text_value.strip():
                stripped = text_value.strip()
                text_chunks.append(stripped)
                if not merged and stripped.startswith("{"):
                    try:
                        parsed = json.loads(stripped)
                        if isinstance(parsed, dict):
                            merged.update(parsed)
                    except json.JSONDecodeError:
                        pass

    return merged, "\n".join(text_chunks).strip()


async def _resolve_skill_and_params(
    payload: dict[str, Any], raw_text: str
) -> SkillRouteResult:
    """
    Uses explicit JSON `skill` as a deterministic fast path, or delegates
    natural-language prompts to the lightweight LLM tool-calling router.
    """
    explicit_skill = payload.get("skill")
    clean_payload = {k: v for k, v in payload.items() if k != "skill"}
    if isinstance(explicit_skill, str) and explicit_skill.strip():
        return SkillMatch(
            skill_id=normalize_skill_id(explicit_skill),
            params=clean_payload,
        )

    routing_text = raw_text or (json.dumps(clean_payload) if clean_payload else "")
    route_result = await route_natural_language_request(routing_text)
    if isinstance(route_result, SkillMatch):
        return SkillMatch(
            skill_id=route_result.skill_id,
            params={**route_result.params, **clean_payload},
        )
    return route_result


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


def _require_role(caller: AuthenticatedCaller, allowed: tuple[TeamRole, ...]) -> None:
    if caller.team_role not in allowed:
        raise Forbidden("You do not have permission to perform this action.")


def _extract_authorization_header(context: RequestContext) -> str | None:
    call_context = context.call_context
    if call_context is None:
        return None
    headers = call_context.state.get("headers")
    if not isinstance(headers, dict):
        return None
    for key, value in headers.items():
        if str(key).lower() == "authorization" and isinstance(value, str):
            return value
    return None


@dataclass(frozen=True, slots=True)
class _SkillSpec:
    handler: Callable[
        [AsyncSession, AuthenticatedCaller, dict[str, Any]],
        Awaitable[tuple[dict[str, Any], str] | InputRequired],
    ]
    allowed_roles: tuple[TeamRole, ...] | None = None


async def _send_input_required(updater: TaskUpdater, prompt: InputRequired) -> None:
    await updater.requires_input(
        updater.new_agent_message(
            [
                _struct_part(
                    {
                        "status": "input_required",
                        "message": prompt.message,
                        **prompt.data,
                    }
                )
            ]
        )
    )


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


class CirculexAgentExecutor(AgentExecutor):
    """
    Single A2A entry-point agent publishing all Circulex platform capabilities
    and delegating execution to Circulex's existing services and Temporal workflows.
    """

    def __init__(self, app: FastAPI | None = None) -> None:
        self._app = app
        self._skills: dict[str, _SkillSpec] = {
            "request-upload-url": _SkillSpec(
                self._handle_request_upload_url, _ANALYST_ROLES
            ),
            "list-circulars": _SkillSpec(self._handle_list_circulars),
            "submit-circular": _SkillSpec(self._handle_submit_circular, _ANALYST_ROLES),
            "retry-circular": _SkillSpec(self._handle_retry_circular, _ANALYST_ROLES),
            "get-compliance-report": _SkillSpec(self._handle_compliance_report),
            "get-implementation-spec": _SkillSpec(self._handle_implementation_spec),
            "manage-parameter-proposal": _SkillSpec(self._handle_manage_proposal),
            "list-connected-resources": _SkillSpec(self._handle_list_resources),
            "get-circular-usage": _SkillSpec(self._handle_circular_usage),
            "get-team-usage-summary": _SkillSpec(self._handle_team_usage_summary),
            "update-circular": _SkillSpec(self._handle_update_circular, _ANALYST_ROLES),
            "get-file-download-url": _SkillSpec(self._handle_file_download_url),
            "test-mcp-server": _SkillSpec(self._handle_test_mcp_server, _ADMIN_ROLES),
            "manage-mcp-servers": _SkillSpec(
                self._handle_manage_mcp_servers, _ADMIN_ROLES
            ),
        }

    @asynccontextmanager
    async def _db_session(self) -> AsyncGenerator[AsyncSession, None]:
        provider = (
            self._app.dependency_overrides.get(get_db_session, get_db_session)
            if self._app is not None
            else get_db_session
        )
        async with asynccontextmanager(provider)() as session:
            yield session

    @override
    async def execute(
        self,
        context: RequestContext,
        event_queue: EventQueue,
    ) -> None:
        task_id = context.task_id or ""
        context_id = context.context_id or ""
        if context.current_task is None:
            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            await event_queue.enqueue_event(
                Task(
                    id=task_id,
                    context_id=context_id,
                    status=TaskStatus(
                        state=TaskState.TASK_STATE_SUBMITTED,
                        timestamp=timestamp,
                    ),
                    history=[context.message] if context.message is not None else [],
                )
            )
        updater = TaskUpdater(event_queue, task_id, context_id)
        await updater.start_work()

        payload, raw_text = _extract_request_payload(context)
        skill_id = "unknown"

        try:
            route = await _resolve_skill_and_params(payload, raw_text)
            if isinstance(route, InputRequired):
                await _send_input_required(updater, route)
                return

            skill_id = route.skill_id
            if skill_id == "capabilities":
                result, summary = self._handle_capabilities()
            else:
                spec = self._skills.get(skill_id)
                if spec is None:
                    raise ValidationFailed(
                        f"Unknown skill '{skill_id}'. Send 'capabilities' to list supported skills."
                    )
                async with self._db_session() as db:
                    caller = await authenticate_authorization_header(
                        _extract_authorization_header(context),
                        db=db,
                    )
                    if spec.allowed_roles is not None:
                        _require_role(caller, spec.allowed_roles)
                    outcome = await spec.handler(db, caller, route.params)
                if isinstance(outcome, InputRequired):
                    await _send_input_required(updater, outcome)
                    return
                result, summary = outcome
        except AuthenticationError as exc:
            auth_payload = {
                "error": {
                    "code": str(exc.code),
                    "message": (
                        f"{exc.safe_message} Provide a Circulex Agent Bearer token "
                        "in the 'Authorization: Bearer <token>' header."
                    ),
                },
                "auth_scheme": "bearer",
            }
            await updater.requires_auth(
                updater.new_agent_message([_struct_part(auth_payload)])
            )
            return
        except AppError as exc:
            error_payload = {
                "error": {
                    "code": str(exc.code),
                    "message": exc.safe_message,
                }
            }
            await updater.failed(
                updater.new_agent_message([_struct_part(error_payload)])
            )
            return
        except Exception:
            logger.exception("Unhandled error in Circulex A2A skill '%s'", skill_id)
            error_payload = {
                "error": {
                    "code": "internal_error",
                    "message": "Internal error while executing Circulex A2A skill.",
                }
            }
            await updater.failed(
                updater.new_agent_message([_struct_part(error_payload)])
            )
            return

        await updater.add_artifact(
            [_struct_part(result), Part(text=summary)],
            name=f"{skill_id}-result",
        )
        await updater.complete(
            updater.new_agent_message([_struct_part({**result, "message": summary})])
        )

    @override
    async def cancel(
        self,
        context: RequestContext,
        event_queue: EventQueue,
    ) -> None:
        updater = TaskUpdater(
            event_queue,
            context.task_id or "",
            context.context_id or "",
        )
        await updater.cancel(
            updater.new_agent_message(
                [
                    _struct_part(
                        {
                            "status": "cancelled",
                            "message": "Task cancelled by caller.",
                        }
                    )
                ]
            )
        )

    def _handle_capabilities(self) -> tuple[dict[str, Any], str]:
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

    async def _handle_request_upload_url(
        self,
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

    async def _handle_list_circulars(
        self,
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
        items = [
            CircularRead.model_validate(c).model_dump(mode="json") for c in circulars
        ]
        return (
            {"circulars": items, "count": len(items)},
            f"Found {len(items)} regulatory circular(s) for team '{caller.team_id}'.",
        )

    async def _handle_submit_circular(
        self,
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

    async def _handle_retry_circular(
        self,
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

    async def _handle_compliance_report(
        self,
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

    async def _handle_implementation_spec(
        self,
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
        return (
            {"implementation_spec": content or ""},
            summary,
        )

    async def _handle_manage_proposal(
        self,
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
            _require_role(caller, _ANALYST_ROLES)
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
            _require_role(caller, _REVIEWER_ROLES)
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

    async def _handle_list_resources(
        self,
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

    async def _handle_circular_usage(
        self,
        db: AsyncSession,
        caller: AuthenticatedCaller,
        params: dict[str, Any],
    ) -> tuple[dict[str, Any], str]:
        circular_id = _require_uuid(params, "circular_id")
        usage = await usage_service.get_circular_usage(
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

    async def _handle_team_usage_summary(
        self,
        db: AsyncSession,
        caller: AuthenticatedCaller,
        _params: dict[str, Any],
    ) -> tuple[dict[str, Any], str]:
        summary = await usage_service.get_team_usage_summary(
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

    async def _handle_update_circular(
        self,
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

    async def _handle_file_download_url(
        self,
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

    async def _handle_test_mcp_server(
        self,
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

    async def _handle_manage_mcp_servers(
        self,
        db: AsyncSession,
        caller: AuthenticatedCaller,
        params: dict[str, Any],
    ) -> tuple[dict[str, Any], str]:
        action = str(params.get("action") or "").strip().lower()
        if action == "test":
            return await self._handle_test_mcp_server(db, caller, params)

        if action == "create":
            raw_create = {
                key: params[key]
                for key in (
                    "name",
                    "url",
                    "transport",
                    "auth_type",
                    "auth_config",
                    "is_active",
                )
                if key in params
            }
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
            raw_update = {
                key: params[key]
                for key in (
                    "name",
                    "url",
                    "transport",
                    "auth_type",
                    "auth_config",
                    "is_active",
                )
                if key in params
            }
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
