import json
import logging
import math
import re
import time
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlparse

import httpx

from app.core.config import settings
from app.core.errors import DependencyUnavailable, ErrorCode, ValidationFailed
from app.services.a2a_context_service import ConversationContextSnapshot, as_dict

logger = logging.getLogger(__name__)

_CLARIFY_FALLBACK = (
    "Please clarify which skill and parameters you want to run, "
    "or send JSON with a 'skill' field."
)

_SYSTEM_PROMPT = (
    "You are the routing layer for the Circulex Compliance Orchestrator A2A agent. "
    "Select the single most appropriate tool for the caller's request and extract its "
    "parameters accurately. Never invent UUIDs, file_ids, URLs, or proposal_ids. "
    "For submit_circular, either a public source_url (with optional title) OR a file_id "
    "with title is required; repository_ids can be passed alongside either source_url or file_id. "
    "If a required parameter (such as circular_id, filename, file_id/source_url, or "
    "proposal_id) is missing and cannot be inferred from the prompt, ask a concise "
    "clarifying question in plain text instead of calling a tool."
)

_TOOL_DEFINITIONS: list[dict[str, Any]] = [
    {
        "name": "capabilities",
        "description": "Describe Circulex capabilities, supported A2A skills, and authentication requirements.",
        "parameters": {
            "type": "object",
            "properties": {},
            "additionalProperties": False,
        },
    },
    {
        "name": "request_upload_url",
        "description": "Create a temporary file upload URL and register a file record (returns file_id and upload_url).",
        "parameters": {
            "type": "object",
            "properties": {
                "filename": {
                    "type": "string",
                    "description": "Original filename (e.g. rbi-kyc.pdf).",
                },
                "mime_type": {
                    "type": "string",
                    "description": "MIME type (defaults to application/pdf).",
                },
                "scope": {
                    "type": "string",
                    "enum": ["circulars", "reports"],
                    "description": "Storage scope (defaults to circulars).",
                },
            },
            "required": ["filename"],
            "additionalProperties": False,
        },
    },
    {
        "name": "list_circulars",
        "description": "List regulatory circulars for the team, or inspect a single circular when circular_id is provided.",
        "parameters": {
            "type": "object",
            "properties": {
                "circular_id": {
                    "type": "string",
                    "description": "Optional circular UUID.",
                },
                "status": {
                    "type": "string",
                    "enum": [
                        "uploaded",
                        "ingesting",
                        "queued",
                        "processing",
                        "awaiting_review",
                        "pr_open",
                        "partially_merged",
                        "merged",
                        "closed",
                        "timed_out",
                        "failed",
                    ],
                },
                "limit": {"type": "integer", "minimum": 1, "maximum": 100},
                "offset": {"type": "integer", "minimum": 0},
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "submit_circular",
        "description": (
            "Submit a regulatory circular for automated compliance analysis. "
            "Accepts either a public HTTPS source_url (PDF, HTML notification page, or "
            "text/Markdown; title is optional and auto-detected) OR an uploaded file_id with title. "
            "Supply repository_ids alongside either source_url or file_id when targeting repositories "
            "(at least one repository_id or an active Bank MCP server is required)."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "source_url": {
                    "type": "string",
                    "description": "Public HTTPS URL of a regulatory circular (PDF, HTML page, or text/Markdown) to download and analyze.",
                },
                "file_id": {
                    "type": "string",
                    "description": "UUID from request-upload-url or list-connected-resources when not using source_url.",
                },
                "title": {
                    "type": "string",
                    "description": "Title of the regulatory circular (required for file_id; optional for source_url).",
                },
                "regulator": {
                    "type": "string",
                    "description": "Issuing regulator name (e.g. RBI, SEBI, NPCI).",
                },
                "reference_number": {"type": "string"},
                "notes": {"type": "string"},
                "repository_ids": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": (
                        "Connected repository UUIDs to update (supported with both "
                        "source_url and file_id)."
                    ),
                },
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "retry_circular",
        "description": "Restart compliance processing for a failed regulatory circular.",
        "parameters": {
            "type": "object",
            "properties": {
                "circular_id": {
                    "type": "string",
                    "description": "UUID of the failed circular.",
                },
            },
            "required": ["circular_id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "get_compliance_report",
        "description": "Retrieve parsed clauses, obligation mappings, parameter changes, and DB parameter proposals for a circular.",
        "parameters": {
            "type": "object",
            "properties": {
                "circular_id": {"type": "string", "description": "Circular UUID."},
            },
            "required": ["circular_id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "get_implementation_spec",
        "description": "Retrieve the Markdown implementation spec generated for a circular's target repositories.",
        "parameters": {
            "type": "object",
            "properties": {
                "circular_id": {"type": "string", "description": "Circular UUID."},
            },
            "required": ["circular_id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "manage_parameter_proposal",
        "description": "Submit a proposed DB parameter value or record an approve/reject review decision.",
        "parameters": {
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["submit", "decide"]},
                "circular_id": {"type": "string", "description": "Circular UUID."},
                "proposal_id": {
                    "type": "string",
                    "description": "Parameter proposal ID (e.g. prop-1).",
                },
                "proposed_value": {
                    "type": "string",
                    "description": "Value when action=submit.",
                },
                "decision": {
                    "type": "string",
                    "enum": ["approve", "reject"],
                    "description": "Decision when action=decide.",
                },
                "note": {"type": "string"},
            },
            "required": ["action", "circular_id", "proposal_id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "list_connected_resources",
        "description": "List connected GitHub repositories (repository_ids), bank MCP servers, and uploaded files.",
        "parameters": {
            "type": "object",
            "properties": {},
            "additionalProperties": False,
        },
    },
    {
        "name": "get_circular_usage",
        "description": "Get compute, storage, and AI model token billing breakdown for a regulatory circular.",
        "parameters": {
            "type": "object",
            "properties": {
                "circular_id": {"type": "string", "description": "Circular UUID."},
            },
            "required": ["circular_id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "get_team_usage_summary",
        "description": "Get team-wide unsettled and settled compute, storage, and AI usage billing summary.",
        "parameters": {
            "type": "object",
            "properties": {},
            "additionalProperties": False,
        },
    },
    {
        "name": "update_circular",
        "description": "Update metadata (title, regulator, reference_number, notes, or repository_ids) on an existing circular.",
        "parameters": {
            "type": "object",
            "properties": {
                "circular_id": {"type": "string", "description": "Circular UUID."},
                "title": {"type": "string"},
                "regulator": {"type": "string"},
                "reference_number": {"type": "string"},
                "notes": {"type": "string"},
                "repository_ids": {
                    "type": "array",
                    "items": {"type": "string"},
                },
            },
            "required": ["circular_id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "get_file_download_url",
        "description": "Generate a temporary download URL for retrieving a stored file.",
        "parameters": {
            "type": "object",
            "properties": {
                "file_id": {"type": "string", "description": "Stored file UUID."},
            },
            "required": ["file_id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "test_mcp_server",
        "description": "Run a connectivity test against a configured team MCP server (admin only).",
        "parameters": {
            "type": "object",
            "properties": {
                "server_id": {"type": "string", "description": "MCP server UUID."},
            },
            "required": ["server_id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "manage_mcp_servers",
        "description": "Create, update, delete, or test a team remote MCP server connection (admin only).",
        "parameters": {
            "type": "object",
            "properties": {
                "action": {
                    "type": "string",
                    "enum": ["create", "update", "delete", "test"],
                },
                "server_id": {
                    "type": "string",
                    "description": "MCP server UUID (required for update, delete, test).",
                },
                "name": {"type": "string"},
                "url": {"type": "string"},
                "transport": {
                    "type": "string",
                    "enum": ["streamable_http", "sse"],
                },
                "auth_type": {
                    "type": "string",
                    "enum": ["none", "bearer", "api_key", "oauth2_client_credentials"],
                },
                "auth_config": {"type": "object"},
                "is_active": {"type": "boolean"},
            },
            "required": ["action"],
            "additionalProperties": False,
        },
    },
]


@dataclass(frozen=True, slots=True)
class LlmCallTelemetry:
    """Token and timing metrics captured from a single A2A routing LLM call."""

    agent_name: str
    model_id: str
    provider: str | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None
    cached_input_tokens: int | None = None
    total_tokens: int | None = None
    duration_ms: int | None = None


@dataclass(frozen=True, slots=True)
class SkillMatch:
    """Matched Circulex skill and extracted parameters."""

    skill_id: str
    params: dict[str, Any] = field(default_factory=dict)
    telemetry: LlmCallTelemetry | None = None


@dataclass(frozen=True, slots=True)
class InputRequired:
    """Clarifying prompt returned when required skill parameters are missing."""

    message: str
    data: dict[str, Any] = field(default_factory=dict)
    telemetry: LlmCallTelemetry | None = None


type SkillRouteResult = SkillMatch | InputRequired


def normalize_skill_id(name: str) -> str:
    return name.strip().lower().replace("_", "-")


def _resolve_gateway_config() -> tuple[str, str, str]:
    gateway_url = settings.AI_GATEWAY_URL.strip().rstrip("/")
    api_key = settings.AI_GATEWAY_API_KEY.strip()
    model_id = (settings.MODEL_EXTRACTION or settings.MODEL_REASONING).strip()
    if not gateway_url or not api_key or not model_id:
        raise ValidationFailed(
            "Natural-language routing requires AI_GATEWAY_URL, AI_GATEWAY_API_KEY, and "
            "MODEL_EXTRACTION (or MODEL_REASONING) to be configured. Send structured JSON "
            'with an explicit "skill" field instead (for example {"skill": "capabilities"}).'
        )
    return gateway_url, api_key, model_id


def _is_unset_llm_arg(value: Any) -> bool:
    return value is None or (
        isinstance(value, str) and value.strip().lower() in ("", "none", "null")
    )


def _clean_arguments(raw_dict: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in raw_dict.items() if not _is_unset_llm_arg(v)}


def _parse_arguments(raw_args: Any) -> dict[str, Any]:
    if isinstance(raw_args, dict):
        return _clean_arguments(raw_args)
    if isinstance(raw_args, str) and raw_args.strip():
        try:
            parsed = json.loads(raw_args)
            if isinstance(parsed, dict):
                return _clean_arguments(parsed)
        except json.JSONDecodeError:
            pass
    return {}


def _coerce_non_neg_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return max(0, value)
    if isinstance(value, float) and math.isfinite(value):
        return max(0, int(value))
    return None


def _build_llm_telemetry(
    *,
    model_id: str,
    provider: str | None,
    input_tokens: int | None,
    output_tokens: int | None,
    cached_input_tokens: int | None,
    total_tokens: int | None,
    duration_ms: int,
) -> LlmCallTelemetry:
    resolved_total = (
        input_tokens + output_tokens
        if total_tokens is None
        and input_tokens is not None
        and output_tokens is not None
        else total_tokens
    )
    return LlmCallTelemetry(
        agent_name="A2A",
        model_id=model_id,
        provider=provider,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        cached_input_tokens=cached_input_tokens,
        total_tokens=resolved_total,
        duration_ms=duration_ms,
    )


def _extract_openai_telemetry(
    raw: dict[str, Any], *, model_id: str, duration_ms: int
) -> LlmCallTelemetry:
    resolved_model = str(raw.get("model") or "").strip() or model_id
    usage = as_dict(raw.get("usage"))
    in_tok = _coerce_non_neg_int(
        usage.get("prompt_tokens")
        if "prompt_tokens" in usage
        else usage.get("input_tokens")
    )
    out_tok = _coerce_non_neg_int(
        usage.get("completion_tokens")
        if "completion_tokens" in usage
        else usage.get("output_tokens")
    )
    prompt_details = as_dict(usage.get("prompt_tokens_details"))
    cached_tok = _coerce_non_neg_int(
        prompt_details.get("cached_tokens")
        if "cached_tokens" in prompt_details
        else usage.get("cached_input_tokens")
    )
    return _build_llm_telemetry(
        model_id=resolved_model,
        provider=None,
        input_tokens=in_tok,
        output_tokens=out_tok,
        cached_input_tokens=cached_tok,
        total_tokens=_coerce_non_neg_int(usage.get("total_tokens")),
        duration_ms=duration_ms,
    )


def _extract_gemini_telemetry(
    raw: dict[str, Any], *, model_id: str, duration_ms: int
) -> LlmCallTelemetry:
    resolved_model = str(raw.get("modelVersion") or "").strip() or model_id
    usage = as_dict(raw.get("usageMetadata"))
    in_tok = _coerce_non_neg_int(usage.get("promptTokenCount"))
    cand_tok = _coerce_non_neg_int(usage.get("candidatesTokenCount"))
    thoughts_tok = _coerce_non_neg_int(usage.get("thoughtsTokenCount"))
    out_tok = (
        (cand_tok or 0) + (thoughts_tok or 0)
        if cand_tok is not None or thoughts_tok is not None
        else None
    )
    return _build_llm_telemetry(
        model_id=resolved_model,
        provider="google",
        input_tokens=in_tok,
        output_tokens=out_tok,
        cached_input_tokens=_coerce_non_neg_int(usage.get("cachedContentTokenCount")),
        total_tokens=_coerce_non_neg_int(usage.get("totalTokenCount")),
        duration_ms=duration_ms,
    )


async def _post_gateway_json(
    endpoint: str,
    *,
    headers: dict[str, str],
    payload: dict[str, Any],
    result_key: str,
) -> tuple[list[dict[str, Any]], dict[str, Any], int]:
    started_at = time.perf_counter()
    async with httpx.AsyncClient(timeout=20.0) as client:
        response = await client.post(endpoint, headers=headers, json=payload)
    duration_ms = max(0, round((time.perf_counter() - started_at) * 1000))
    response.raise_for_status()
    raw_body = response.json()
    raw_dict = raw_body if isinstance(raw_body, dict) else {}
    items = raw_dict.get(result_key) or []
    if not items:
        raise DependencyUnavailable(
            "AI routing gateway returned an empty response.",
            code=ErrorCode.EXTERNAL_SERVICE_FAILED,
        )
    return items, raw_dict, duration_ms


def _build_system_prompt(context: ConversationContextSnapshot | None) -> str:
    if context is None:
        return _SYSTEM_PROMPT

    sections = [_SYSTEM_PROMPT]
    active_entities = context.active_entities()
    if active_entities:
        sections.append(
            "Conversation working context (use these IDs when the caller refers "
            "implicitly to 'it', 'that circular', 'this file', 'that proposal', "
            "or 'that MCP server' without repeating the ID, unless they specify a "
            f"different one): {json.dumps(active_entities)}"
        )

    if context.pending_skill:
        sections.append(
            f"Pending incomplete skill from previous turn: '{context.pending_skill}' "
            f"with partial parameters {json.dumps(context.pending_params, default=str)}. "
            "If the caller's latest message supplies the missing parameter(s) or "
            f"answers the clarification question, call '{context.pending_skill}' with "
            "the merged parameters."
        )

    return "\n\n".join(sections)


def _history_messages(
    context: ConversationContextSnapshot | None, *, gemini: bool = False
) -> list[dict[str, Any]]:
    if context is None or not context.messages:
        return []
    if gemini:
        return [
            {
                "role": "model" if item["role"] == "assistant" else "user",
                "parts": [{"text": item["content"]}],
            }
            for item in context.messages
        ]
    return [
        {"role": item["role"], "content": item["content"]} for item in context.messages
    ]


async def _call_openai_gateway(
    *,
    gateway_url: str,
    api_key: str,
    model_id: str,
    user_text: str,
    context: ConversationContextSnapshot | None = None,
) -> SkillRouteResult:
    tools = [
        {
            "type": "function",
            "function": {
                "name": tool["name"],
                "description": tool["description"],
                "parameters": tool["parameters"],
            },
        }
        for tool in _TOOL_DEFINITIONS
    ]
    messages: list[dict[str, Any]] = [
        {"role": "system", "content": _build_system_prompt(context)},
        *_history_messages(context, gemini=False),
        {"role": "user", "content": user_text},
    ]
    choices, raw_body, duration_ms = await _post_gateway_json(
        f"{gateway_url}/chat/completions",
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        },
        payload={
            "model": model_id,
            "temperature": 0.0,
            "messages": messages,
            "tools": tools,
            "tool_choice": "auto",
        },
        result_key="choices",
    )
    telemetry = _extract_openai_telemetry(
        raw_body, model_id=model_id, duration_ms=duration_ms
    )
    message = choices[0].get("message") or {}
    tool_calls = message.get("tool_calls") or []
    if tool_calls:
        fn = tool_calls[0].get("function") or {}
        name = str(fn.get("name") or "")
        if name:
            return SkillMatch(
                skill_id=normalize_skill_id(name),
                params=_parse_arguments(fn.get("arguments")),
                telemetry=telemetry,
            )

    content = str(message.get("content") or "").strip()
    return InputRequired(message=content or _CLARIFY_FALLBACK, telemetry=telemetry)


async def _call_gemini_gateway(
    *,
    gateway_url: str,
    api_key: str,
    model_id: str,
    user_text: str,
    context: ConversationContextSnapshot | None = None,
) -> SkillRouteResult:
    base = gateway_url.rstrip("/")
    if not base.endswith("/v1beta") and not base.endswith("/v1"):
        base = f"{base}/v1beta"
    contents: list[dict[str, Any]] = [
        *_history_messages(context, gemini=True),
        {"role": "user", "parts": [{"text": user_text}]},
    ]
    candidates, raw_body, duration_ms = await _post_gateway_json(
        f"{base}/models/{model_id}:generateContent",
        headers={
            "x-goog-api-key": api_key,
            "Content-Type": "application/json",
        },
        payload={
            "systemInstruction": {"parts": [{"text": _build_system_prompt(context)}]},
            "contents": contents,
            "tools": [{"functionDeclarations": _TOOL_DEFINITIONS}],
            "generationConfig": {"temperature": 0.0},
        },
        result_key="candidates",
    )
    telemetry = _extract_gemini_telemetry(
        raw_body, model_id=model_id, duration_ms=duration_ms
    )
    parts = (candidates[0].get("content") or {}).get("parts") or []
    text_parts: list[str] = []
    for part in parts:
        fn_call = part.get("functionCall")
        if isinstance(fn_call, dict) and fn_call.get("name"):
            return SkillMatch(
                skill_id=normalize_skill_id(str(fn_call["name"])),
                params=_parse_arguments(fn_call.get("args")),
                telemetry=telemetry,
            )
        if isinstance(part.get("text"), str) and part["text"].strip():
            text_parts.append(part["text"].strip())

    return InputRequired(
        message="\n".join(text_parts) or _CLARIFY_FALLBACK,
        telemetry=telemetry,
    )


_BARE_URL_RE = re.compile(r"^https?://\S+$", re.IGNORECASE)


def _merge_pending_params(
    result: SkillRouteResult,
    context: ConversationContextSnapshot | None,
) -> SkillRouteResult:
    if (
        isinstance(result, SkillMatch)
        and context is not None
        and context.pending_skill
        and normalize_skill_id(result.skill_id)
        == normalize_skill_id(context.pending_skill)
        and context.pending_params
    ):
        return SkillMatch(
            skill_id=result.skill_id,
            params={**context.pending_params, **result.params},
            telemetry=result.telemetry,
        )
    return result


async def route_natural_language_request(
    raw_text: str,
    *,
    context: ConversationContextSnapshot | None = None,
) -> SkillRouteResult:
    """
    Uses the configured lightweight extraction model to map a natural-language
    A2A prompt onto a typed Circulex skill and parameter dictionary.
    """
    cleaned = raw_text.strip()
    if not cleaned:
        return SkillMatch(skill_id="capabilities")
    if _BARE_URL_RE.match(cleaned):
        return _merge_pending_params(
            SkillMatch(skill_id="submit-circular", params={"source_url": cleaned}),
            context,
        )

    gateway_url, api_key, model_id = _resolve_gateway_config()
    try:
        if urlparse(gateway_url).hostname == "generativelanguage.googleapis.com":
            result = await _call_gemini_gateway(
                gateway_url=gateway_url,
                api_key=api_key,
                model_id=model_id,
                user_text=cleaned,
                context=context,
            )
        else:
            result = await _call_openai_gateway(
                gateway_url=gateway_url,
                api_key=api_key,
                model_id=model_id,
                user_text=cleaned,
                context=context,
            )
        return _merge_pending_params(result, context)
    except (httpx.HTTPError, ValueError, KeyError) as exc:
        logger.warning("A2A LLM routing failed: %s", exc)
        raise DependencyUnavailable(
            "Natural-language skill routing is temporarily unavailable. "
            'Send structured JSON with an explicit "skill" field or retry shortly.',
            code=ErrorCode.EXTERNAL_SERVICE_FAILED,
        ) from exc
