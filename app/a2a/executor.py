import json
import logging
import time
from typing import Any, override

from a2a.server.agent_execution import AgentExecutor, RequestContext
from a2a.server.events import EventQueue
from a2a.server.tasks import TaskUpdater
from a2a.types import Part, Task, TaskState, TaskStatus
from fastapi import FastAPI
from google.protobuf.json_format import MessageToDict
from google.protobuf.struct_pb2 import Struct, Value
from google.protobuf.timestamp_pb2 import Timestamp
from sqlalchemy.ext.asyncio import AsyncSession

from app.a2a.router import (
    InputRequired,
    LlmCallTelemetry,
    SkillMatch,
    SkillRouteResult,
    normalize_skill_id,
    route_natural_language_request,
)
from app.a2a.skills import (
    SKILL_REGISTRY,
    SkillSpec,
    build_capabilities_result,
    require_role,
)
from app.api.dependencies import (
    AuthenticatedCaller,
    authenticate_authorization_header,
)
from app.core.errors import (
    AppError,
    AuthenticationError,
    AuthenticationRequired,
    ValidationFailed,
)
from app.core.pricing import compute_ai_event_cost, ensure_pricing_fresh
from app.infrastructure.database import open_app_db_session
from app.services import a2a_context_service, usage_ingestion_service
from app.services.a2a_context_service import (
    ConversationContextSnapshot,
    apply_context_defaults,
)

logger = logging.getLogger(__name__)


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
    payload: dict[str, Any],
    raw_text: str,
    *,
    context: ConversationContextSnapshot | None = None,
) -> SkillRouteResult:
    """
    Uses explicit JSON `skill` as a deterministic fast path, resumes pending
    INPUT_REQUIRED skills on pure-data replies, or delegates natural-language
    prompts to the conversation-aware LLM tool-calling router.
    """
    explicit_skill = payload.get("skill")
    clean_payload = {k: v for k, v in payload.items() if k != "skill"}
    llm_telemetry: LlmCallTelemetry | None = None

    if isinstance(explicit_skill, str) and explicit_skill.strip():
        skill_id = normalize_skill_id(explicit_skill)
        params = clean_payload
    elif (
        context is not None and context.pending_skill and clean_payload and not raw_text
    ):
        skill_id = normalize_skill_id(context.pending_skill)
        params = {**context.pending_params, **clean_payload}
    else:
        routing_text = raw_text or (json.dumps(clean_payload) if clean_payload else "")
        route_result = await route_natural_language_request(
            routing_text, context=context
        )
        if not isinstance(route_result, SkillMatch):
            return route_result
        skill_id = route_result.skill_id
        params = {**route_result.params, **clean_payload}
        llm_telemetry = route_result.telemetry

    return SkillMatch(
        skill_id=skill_id,
        params=apply_context_defaults(skill_id, params, context),
        telemetry=llm_telemetry,
    )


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


def _build_telemetry_metadata(
    *,
    started_at: float,
    llm_telemetry: LlmCallTelemetry | None = None,
    estimated_cost_usd: float | None = None,
) -> dict[str, Any]:
    """Build A2A `metadata.telemetry` payload for the current request only."""
    duration_ms = max(0, round((time.perf_counter() - started_at) * 1000))
    telemetry: dict[str, Any] = {"duration_ms": duration_ms}

    if llm_telemetry is not None:
        shared_metrics = {
            key: value
            for key, value in (
                ("input_tokens", llm_telemetry.input_tokens),
                ("output_tokens", llm_telemetry.output_tokens),
                ("total_tokens", llm_telemetry.total_tokens),
                ("estimated_cost_usd", estimated_cost_usd),
            )
            if value is not None
        }
        agent_entry: dict[str, Any] = {
            "name": llm_telemetry.agent_name,
            "llm_calls": 1,
            "models_used": [llm_telemetry.model_id],
            **shared_metrics,
        }
        if llm_telemetry.duration_ms is not None:
            agent_entry["duration_ms"] = llm_telemetry.duration_ms

        telemetry.update(
            {
                "llm_calls": 1,
                "agents_invoked": 1,
                "models_used": [llm_telemetry.model_id],
                **shared_metrics,
                "agents": [agent_entry],
            }
        )

    return {"telemetry": telemetry}


async def _emit_status(
    updater: TaskUpdater,
    state: TaskState,
    payload: dict[str, Any],
    *,
    started_at: float,
    llm_telemetry: LlmCallTelemetry | None,
    estimated_cost_usd: float | None,
) -> None:
    await updater.update_status(
        state,
        updater.new_agent_message([_struct_part(payload)]),
        metadata=_build_telemetry_metadata(
            started_at=started_at,
            llm_telemetry=llm_telemetry,
            estimated_cost_usd=estimated_cost_usd,
        ),
    )


async def _send_input_required(
    updater: TaskUpdater,
    prompt: InputRequired,
    *,
    started_at: float,
    llm_telemetry: LlmCallTelemetry | None,
    estimated_cost_usd: float | None,
) -> None:
    await _emit_status(
        updater,
        TaskState.TASK_STATE_INPUT_REQUIRED,
        {"status": "input_required", "message": prompt.message, **prompt.data},
        started_at=started_at,
        llm_telemetry=llm_telemetry,
        estimated_cost_usd=estimated_cost_usd,
    )


class CirculexAgentExecutor(AgentExecutor):
    """
    Single A2A entry-point agent publishing all Circulex platform capabilities
    and delegating execution to Circulex's existing services and Temporal workflows.
    """

    def __init__(self, app: FastAPI | None = None) -> None:
        self._app = app
        self._skills: dict[str, SkillSpec] = dict(SKILL_REGISTRY)

    async def _resolve_caller(
        self, context: RequestContext
    ) -> tuple[AuthenticatedCaller | None, AuthenticationError | None]:
        call_state = (
            context.call_context.state if context.call_context is not None else {}
        )
        cached_caller = call_state.get("caller")
        if isinstance(cached_caller, AuthenticatedCaller):
            return cached_caller, None
        cached_error = call_state.get("auth_error")
        if isinstance(cached_error, AuthenticationError):
            return None, cached_error

        auth_header = _extract_authorization_header(context)
        if not auth_header:
            return None, None
        try:
            async with open_app_db_session(self._app) as db:
                caller = await authenticate_authorization_header(auth_header, db=db)
            return caller, None
        except AuthenticationError as exc:
            return None, exc

    async def _record_turn(
        self,
        *,
        db: AsyncSession | None = None,
        caller: AuthenticatedCaller | None,
        context_id: str,
        user_text: str,
        assistant_text: str,
        skill_id: str | None = None,
        params: dict[str, Any] | None = None,
        result: dict[str, Any] | None = None,
        pending_skill: str | None = None,
        pending_params: dict[str, Any] | None = None,
        clear_pending: bool = False,
    ) -> None:
        if caller is None or not context_id:
            return
        kwargs: dict[str, Any] = {
            "team_id": caller.team_id,
            "user_id": caller.user_id,
            "context_id": context_id,
            "user_text": user_text,
            "assistant_text": assistant_text,
            "skill_id": skill_id,
            "params": params,
            "result": result,
            "pending_skill": pending_skill,
            "pending_params": pending_params,
            "clear_pending": clear_pending,
        }
        if db is not None:
            await a2a_context_service.record_turn(db, **kwargs)
            return
        async with open_app_db_session(self._app) as session:
            await a2a_context_service.record_turn(session, **kwargs)

    async def _record_and_price_a2a_usage(
        self,
        *,
        caller: AuthenticatedCaller | None,
        task_id: str,
        llm_telemetry: LlmCallTelemetry | None,
    ) -> float | None:
        if llm_telemetry is None or (
            llm_telemetry.input_tokens is None and llm_telemetry.output_tokens is None
        ):
            return None

        if caller is not None:
            async with open_app_db_session(self._app) as db:
                event = await usage_ingestion_service.record_a2a_usage_event(
                    db,
                    team_id=caller.team_id,
                    user_id=caller.user_id,
                    task_id=task_id,
                    model_id=llm_telemetry.model_id,
                    provider=llm_telemetry.provider,
                    input_tokens=llm_telemetry.input_tokens or 0,
                    output_tokens=llm_telemetry.output_tokens or 0,
                    cached_input_tokens=llm_telemetry.cached_input_tokens or 0,
                    total_tokens=llm_telemetry.total_tokens,
                )
            return float(event.estimated_cost_usd)

        async with open_app_db_session(self._app) as db:
            await ensure_pricing_fresh(db)
        try:
            _, _, _, _, cost = compute_ai_event_cost(
                model_id=llm_telemetry.model_id,
                input_tokens=llm_telemetry.input_tokens or 0,
                output_tokens=llm_telemetry.output_tokens or 0,
                cached_input_tokens=llm_telemetry.cached_input_tokens or 0,
                provider=llm_telemetry.provider,
            )
            return float(cost)
        except LookupError:
            logger.warning(
                "No AI pricing rate found for unauthenticated A2A model_id=%s",
                llm_telemetry.model_id,
            )
            return None

    @override
    async def execute(
        self,
        context: RequestContext,
        event_queue: EventQueue,
    ) -> None:
        started_at = time.perf_counter()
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
        result: dict[str, Any] = {}
        summary = ""
        llm_telemetry: LlmCallTelemetry | None = None
        estimated_cost_usd: float | None = None

        try:
            caller, auth_error = await self._resolve_caller(context)
            ctx_snapshot: ConversationContextSnapshot | None = None
            if caller is not None and context_id:
                async with open_app_db_session(self._app) as db:
                    persisted_ctx = await a2a_context_service.load_context(
                        db, team_id=caller.team_id, context_id=context_id
                    )
                    ctx_snapshot = a2a_context_service.to_snapshot(persisted_ctx)

            route = await _resolve_skill_and_params(
                payload, raw_text, context=ctx_snapshot
            )
            llm_telemetry = route.telemetry
            estimated_cost_usd = await self._record_and_price_a2a_usage(
                caller=caller,
                task_id=task_id,
                llm_telemetry=llm_telemetry,
            )
            if isinstance(route, InputRequired):
                await self._record_turn(
                    caller=caller,
                    context_id=context_id,
                    user_text=raw_text,
                    assistant_text=route.message,
                )
                await _send_input_required(
                    updater,
                    route,
                    started_at=started_at,
                    llm_telemetry=llm_telemetry,
                    estimated_cost_usd=estimated_cost_usd,
                )
                return

            skill_id = route.skill_id
            if skill_id == "capabilities":
                result, summary = build_capabilities_result()
                await self._record_turn(
                    caller=caller,
                    context_id=context_id,
                    user_text=raw_text,
                    assistant_text=summary,
                    skill_id=skill_id,
                    params=route.params,
                    result=result,
                    clear_pending=True,
                )
            else:
                if caller is None:
                    raise auth_error or AuthenticationRequired()
                spec = self._skills.get(skill_id)
                if spec is None:
                    raise ValidationFailed(
                        f"Unknown skill '{skill_id}'. Send 'capabilities' to list supported skills."
                    )
                if spec.allowed_roles is not None:
                    require_role(caller, spec.allowed_roles)

                pending_outcome: InputRequired | None = None
                async with open_app_db_session(self._app) as db:
                    outcome = await spec.handler(db, caller, route.params)
                    if isinstance(outcome, InputRequired):
                        pending_outcome = outcome
                        await self._record_turn(
                            db=db,
                            caller=caller,
                            context_id=context_id,
                            user_text=raw_text,
                            assistant_text=outcome.message,
                            skill_id=skill_id,
                            params=route.params,
                            pending_skill=skill_id,
                            pending_params=route.params,
                        )
                    else:
                        result, summary = outcome
                        await self._record_turn(
                            db=db,
                            caller=caller,
                            context_id=context_id,
                            user_text=raw_text,
                            assistant_text=summary,
                            skill_id=skill_id,
                            params=route.params,
                            result=result,
                            clear_pending=True,
                        )
                if pending_outcome is not None:
                    await _send_input_required(
                        updater,
                        pending_outcome,
                        started_at=started_at,
                        llm_telemetry=llm_telemetry,
                        estimated_cost_usd=estimated_cost_usd,
                    )
                    return
        except AuthenticationError as exc:
            await _emit_status(
                updater,
                TaskState.TASK_STATE_AUTH_REQUIRED,
                {
                    "error": {
                        "code": str(exc.code),
                        "message": (
                            f"{exc.safe_message} Provide a Circulex Agent Bearer token "
                            "in the 'Authorization: Bearer <token>' header."
                        ),
                    },
                    "auth_scheme": "bearer",
                },
                started_at=started_at,
                llm_telemetry=llm_telemetry,
                estimated_cost_usd=estimated_cost_usd,
            )
            return
        except AppError as exc:
            await _emit_status(
                updater,
                TaskState.TASK_STATE_FAILED,
                {
                    "error": {
                        "code": str(exc.code),
                        "message": exc.safe_message,
                    }
                },
                started_at=started_at,
                llm_telemetry=llm_telemetry,
                estimated_cost_usd=estimated_cost_usd,
            )
            return
        except Exception:
            logger.exception("Unhandled error in Circulex A2A skill '%s'", skill_id)
            await _emit_status(
                updater,
                TaskState.TASK_STATE_FAILED,
                {
                    "error": {
                        "code": "internal_error",
                        "message": "Internal error while executing Circulex A2A skill.",
                    }
                },
                started_at=started_at,
                llm_telemetry=llm_telemetry,
                estimated_cost_usd=estimated_cost_usd,
            )
            return

        await updater.add_artifact(
            [_struct_part(result), Part(text=summary)],
            name=f"{skill_id}-result",
        )
        await _emit_status(
            updater,
            TaskState.TASK_STATE_COMPLETED,
            {**result, "message": summary},
            started_at=started_at,
            llm_telemetry=llm_telemetry,
            estimated_cost_usd=estimated_cost_usd,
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
