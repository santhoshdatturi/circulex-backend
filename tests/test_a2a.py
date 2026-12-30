import json
from datetime import UTC, datetime, timedelta
from typing import Any, override
from unittest.mock import AsyncMock, MagicMock
from urllib.parse import parse_qs, urlparse
from uuid import UUID, uuid4

import httpx
import pytest
from a2a.client.card_resolver import A2ACardResolver
from a2a.server.agent_execution import RequestContext
from a2a.server.context import ServerCallContext
from a2a.server.events import Event, EventQueue
from a2a.types import TaskState, TaskStatusUpdateEvent
from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select
from temporalio.exceptions import ApplicationError

from app.a2a.executor import CirculexAgentExecutor
from app.core.config import settings
from app.core.constants import TeamRole
from app.core.errors import DependencyUnavailable
from app.core.security import create_a2a_agent_jwt, create_github_install_state
from app.infrastructure.providers import temporal as temporal_provider
from app.infrastructure.storage import operations as storage_ops
from app.main import app as fastapi_app
from app.models.a2a import (
    A2AContext,
    A2ATaskEventRecord,
    A2ATaskRecord,
    A2ATaskVersionRecord,
)
from app.models.agent_token import AgentToken
from app.models.circular import CircularStatus, RegulatoryCircular
from app.models.mcp import (
    McpServerRead,
    McpServerStatus,
    McpServerTestResponse,
    McpToolInfo,
)
from app.services import auth_service, mcp_service
from app.workflows import activities as workflow_activities
from app.workflows.contracts import (
    PullRequestResult,
    RecordCircularPullRequestsInput,
    RepoErrorDetail,
    UpdateCircularStatusInput,
    UrlIngestionWorkflowInput,
)
from app.workflows.url_ingestion_workflow import CircularUrlIngestionWorkflow
from tests import conftest as test_conftest

API = settings.API_V1_STR


def _rpc_send_message(
    *,
    method: str = "SendMessage",
    parts: list[dict[str, Any]],
    rpc_id: str = "req-1",
    role: str = "ROLE_USER",
) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": rpc_id,
        "method": method,
        "params": {
            "message": {
                "messageId": str(uuid4()),
                "role": role,
                "parts": parts,
            }
        },
    }


def _extract_artifact_data(rpc_response: dict[str, Any]) -> dict[str, Any]:
    task = rpc_response["result"]["task"]
    artifacts = task.get("artifacts", [])
    assert artifacts, f"Expected artifacts in task response: {rpc_response}"
    for part in artifacts[0].get("parts", []):
        if isinstance(part.get("data"), dict):
            return part["data"]
    raise AssertionError(f"No structured data part found in artifact: {artifacts}")


async def test_agent_card_discovery_and_single_agent_skills(
    client: AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "BACKEND_API_URL", "https://api.circulex.example.com")

    resp = await client.get("/.well-known/agent-card.json")
    assert resp.status_code == 200
    assert "ETag" in resp.headers
    assert resp.headers.get("Cache-Control") == "public, max-age=300"

    card_json = resp.json()
    assert card_json["name"] == "Circulex Compliance Orchestrator"
    assert card_json["capabilities"]["streaming"] is True
    skill_ids_list = [skill["id"] for skill in card_json["skills"]]
    assert skill_ids_list.index("get-implementation-spec") < skill_ids_list.index(
        "get-compliance-report"
    )
    skill_ids = set(skill_ids_list)
    assert skill_ids == {
        "capabilities",
        "request-upload-url",
        "list-circulars",
        "submit-circular",
        "retry-circular",
        "get-compliance-report",
        "get-implementation-spec",
        "manage-parameter-proposal",
        "list-connected-resources",
        "get-circular-usage",
        "get-team-usage-summary",
        "update-circular",
        "get-file-download-url",
        "test-mcp-server",
        "manage-mcp-servers",
    }
    interfaces = {
        iface["protocolBinding"]: iface["url"]
        for iface in card_json["supportedInterfaces"]
    }
    assert interfaces["JSONRPC"] == "https://api.circulex.example.com/a2a"
    assert interfaces["HTTP+JSON"] == "https://api.circulex.example.com/a2a"

    # Conditional GET honors ETag
    not_modified = await client.get(
        "/.well-known/agent-card.json",
        headers={"If-None-Match": resp.headers["ETag"]},
    )
    assert not_modified.status_code == 304

    # Official A2A SDK card resolver parses the published card cleanly
    resolver = A2ACardResolver(client, base_url="http://test")
    resolved_card = await resolver.get_agent_card()
    assert resolved_card.name == "Circulex Compliance Orchestrator"
    assert resolved_card.capabilities.streaming is True
    assert len(resolved_card.skills) == 15

    # Legacy v0.3 /.well-known/agent.json alias is also discoverable
    legacy_resp = await client.get("/.well-known/agent.json")
    assert legacy_resp.status_code == 200
    assert legacy_resp.json()["name"] == "Circulex Compliance Orchestrator"

    submit_skill = next(
        skill for skill in card_json["skills"] if skill["id"] == "submit-circular"
    )
    assert any(
        '"source_url"' in example and '"repository_ids"' in example
        for example in submit_skill["examples"]
    )


async def test_a2a_capabilities_public_v1_and_v03_compat(
    client: AsyncClient,
) -> None:
    # A2A v1.0 JSON-RPC SendMessage (explicit skill fast path)
    v1_resp = await client.post(
        "/a2a",
        headers={"A2A-Version": "1.0"},
        json=_rpc_send_message(
            method="SendMessage",
            parts=[{"data": {"skill": "capabilities"}}],
        ),
    )
    assert v1_resp.status_code == 200
    v1_body = v1_resp.json()
    task = v1_body["result"]["task"]
    assert task["status"]["state"] == "TASK_STATE_COMPLETED"
    data = _extract_artifact_data(v1_body)
    assert len(data["skills"]) == 15

    # A2A v0.3 JSON-RPC message/send compatibility (empty text defaults to capabilities)
    v03_resp = await client.post(
        "/a2a",
        json={
            "jsonrpc": "2.0",
            "id": "req-v03",
            "method": "message/send",
            "params": {
                "message": {
                    "messageId": str(uuid4()),
                    "role": "user",
                    "parts": [{"kind": "text", "text": '{"skill": "capabilities"}'}],
                }
            },
        },
    )
    assert v03_resp.status_code == 200
    v03_body = v03_resp.json()
    assert v03_body["result"]["status"]["state"] == "completed"


def _parse_sse_json_events(raw_body: str) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    for line in raw_body.splitlines():
        if line.startswith("data:"):
            payload = line.removeprefix("data:").strip()
            if payload:
                events.append(json.loads(payload))
    return events


async def test_a2a_streaming_jsonrpc_and_rest(
    client: AsyncClient,
) -> None:
    # 1. A2A v1.0 JSON-RPC SendStreamingMessage -> SSE stream
    async with client.stream(
        "POST",
        "/a2a",
        headers={"A2A-Version": "1.0"},
        json=_rpc_send_message(
            method="SendStreamingMessage",
            parts=[{"data": {"skill": "capabilities"}}],
        ),
    ) as resp:
        assert resp.status_code == 200
        assert "text/event-stream" in resp.headers["content-type"]
        raw = (await resp.aread()).decode("utf-8")
        rpc_events = _parse_sse_json_events(raw)

    assert len(rpc_events) >= 3
    rpc_results = [evt["result"] for evt in rpc_events]
    assert any(
        r.get("statusUpdate", {}).get("status", {}).get("state") == "TASK_STATE_WORKING"
        for r in rpc_results
    )
    assert any(
        len(
            r.get("artifactUpdate", {})
            .get("artifact", {})
            .get("parts", [{}])[0]
            .get("data", {})
            .get("skills", [])
        )
        == 15
        for r in rpc_results
    )
    assert any(
        r.get("statusUpdate", {}).get("status", {}).get("state")
        == "TASK_STATE_COMPLETED"
        for r in rpc_results
    )

    # 2. A2A v0.3 JSON-RPC message/stream compatibility -> SSE stream
    async with client.stream(
        "POST",
        "/a2a",
        json={
            "jsonrpc": "2.0",
            "id": "req-stream-v03",
            "method": "message/stream",
            "params": {
                "message": {
                    "messageId": str(uuid4()),
                    "role": "user",
                    "parts": [{"kind": "text", "text": '{"skill": "capabilities"}'}],
                }
            },
        },
    ) as v03_stream_resp:
        assert v03_stream_resp.status_code == 200
        assert "text/event-stream" in v03_stream_resp.headers["content-type"]
        v03_events = _parse_sse_json_events(
            (await v03_stream_resp.aread()).decode("utf-8")
        )
    assert any(
        evt.get("result", {}).get("status", {}).get("state") == "completed"
        for evt in v03_events
    )

    # 3. A2A v1.0 HTTP+JSON REST POST /a2a/message:stream -> SSE stream (authenticated)
    analyst_headers = {
        "Authorization": "Bearer mock-token-stream_user|org_team_stream|org:analyst",
        "A2A-Version": "1.0",
    }
    async with client.stream(
        "POST",
        "/a2a/message:stream",
        headers=analyst_headers,
        json={
            "message": {
                "messageId": str(uuid4()),
                "role": "ROLE_USER",
                "parts": [{"data": {"skill": "list-circulars"}}],
            }
        },
    ) as rest_resp:
        assert rest_resp.status_code == 200
        assert "text/event-stream" in rest_resp.headers["content-type"]
        rest_events = _parse_sse_json_events((await rest_resp.aread()).decode("utf-8"))

    assert any(
        evt.get("artifactUpdate", {})
        .get("artifact", {})
        .get("parts", [{}])[0]
        .get("data", {})
        .get("count")
        == 0
        for evt in rest_events
    )
    assert any(
        evt.get("statusUpdate", {}).get("status", {}).get("state")
        == "TASK_STATE_COMPLETED"
        for evt in rest_events
    )

    # 4. Streaming unauthenticated protected skill -> TASK_STATE_AUTH_REQUIRED event
    async with client.stream(
        "POST",
        "/a2a",
        headers={"A2A-Version": "1.0"},
        json=_rpc_send_message(
            method="SendStreamingMessage",
            parts=[{"data": {"skill": "list-circulars"}}],
        ),
    ) as unauth_resp:
        assert unauth_resp.status_code == 200
        unauth_events = _parse_sse_json_events(
            (await unauth_resp.aread()).decode("utf-8")
        )
    assert any(
        evt.get("result", {}).get("statusUpdate", {}).get("status", {}).get("state")
        == "TASK_STATE_AUTH_REQUIRED"
        for evt in unauth_events
    )


async def test_a2a_llm_router_openai_gemini_and_input_required(
    client: AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Without AI_GATEWAY_API_KEY configured, natural language returns clean validation error
    monkeypatch.setattr(settings, "AI_GATEWAY_API_KEY", "")
    unconfigured = await client.post(
        "/a2a",
        headers={"A2A-Version": "1.0"},
        json=_rpc_send_message(parts=[{"text": "List all my circulars"}]),
    )
    assert unconfigured.status_code == 200
    assert (
        unconfigured.json()["result"]["task"]["status"]["state"] == "TASK_STATE_FAILED"
    )

    # Configure OpenAI-compatible AI Gateway
    monkeypatch.setattr(
        settings, "AI_GATEWAY_URL", "https://integrate.api.nvidia.com/v1"
    )
    monkeypatch.setattr(settings, "AI_GATEWAY_API_KEY", "test-gateway-key")
    monkeypatch.setattr(settings, "MODEL_EXTRACTION", "nvidia/nemotron-3.5")

    captured_calls: list[dict[str, Any]] = []

    class FakeAsyncClient:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            del args, kwargs

        async def __aenter__(self) -> "FakeAsyncClient":
            return self

        async def __aexit__(self, *args: Any) -> None:
            del args

        async def post(
            self, url: str, headers: dict[str, str], json: dict[str, Any]
        ) -> MagicMock:
            captured_calls.append({"url": url, "headers": headers, "json": json})
            resp = MagicMock()
            resp.raise_for_status = MagicMock()
            user_prompt = (
                json["messages"][-1]["content"]
                if "messages" in json
                else json["contents"][0]["parts"][0]["text"]
            )
            if "ambiguous" in user_prompt:
                if "contents" in json:
                    resp.json.return_value = {
                        "candidates": [
                            {
                                "content": {
                                    "parts": [
                                        {
                                            "text": "Which circular_id do you want to inspect?"
                                        }
                                    ]
                                }
                            }
                        ]
                    }
                else:
                    resp.json.return_value = {
                        "choices": [
                            {
                                "message": {
                                    "content": "Which circular_id do you want to inspect?"
                                }
                            }
                        ]
                    }
                return resp

            if "contents" in json:
                resp.json.return_value = {
                    "candidates": [
                        {
                            "content": {
                                "parts": [
                                    {
                                        "functionCall": {
                                            "name": "capabilities",
                                            "args": {},
                                        }
                                    }
                                ]
                            }
                        }
                    ]
                }
                return resp

            resp.json.return_value = {
                "choices": [
                    {
                        "message": {
                            "tool_calls": [
                                {
                                    "function": {
                                        "name": "list_circulars",
                                        "arguments": '{"status": "pr_open"}',
                                    }
                                }
                            ]
                        }
                    }
                ]
            }
            return resp

    monkeypatch.setattr(httpx, "AsyncClient", FakeAsyncClient)

    # OpenAI gateway routes NL "List open PR circulars" -> list-circulars -> requires Bearer token
    auth_req = await client.post(
        "/a2a",
        headers={"A2A-Version": "1.0"},
        json=_rpc_send_message(parts=[{"text": "List open PR circulars"}]),
    )
    assert auth_req.status_code == 200
    assert (
        auth_req.json()["result"]["task"]["status"]["state"]
        == "TASK_STATE_AUTH_REQUIRED"
    )
    assert captured_calls[-1]["url"].endswith("/chat/completions")

    # Ambiguous prompt -> LLM asks for missing info -> TASK_STATE_INPUT_REQUIRED
    input_req = await client.post(
        "/a2a",
        headers={"A2A-Version": "1.0"},
        json=_rpc_send_message(parts=[{"text": "ambiguous check report"}]),
    )
    assert input_req.status_code == 200
    input_task = input_req.json()["result"]["task"]
    assert input_task["status"]["state"] == "TASK_STATE_INPUT_REQUIRED"
    assert (
        input_task["status"]["message"]["parts"][0]["data"]["status"]
        == "input_required"
    )

    # Gemini AI Studio gateway works identically
    monkeypatch.setattr(
        settings, "AI_GATEWAY_URL", "https://generativelanguage.googleapis.com"
    )
    monkeypatch.setattr(settings, "MODEL_EXTRACTION", "gemini-2.5-flash")
    gemini_resp = await client.post(
        "/a2a",
        headers={"A2A-Version": "1.0"},
        json=_rpc_send_message(parts=[{"text": "What can you do?"}]),
    )
    assert gemini_resp.status_code == 200
    gemini_task = gemini_resp.json()["result"]["task"]
    assert gemini_task["status"]["state"] == "TASK_STATE_COMPLETED"
    assert (
        gemini_task["status"]["message"]["parts"][0]["data"]["agent"]
        == "Circulex Compliance Orchestrator"
    )
    assert "generativelanguage.googleapis.com" in captured_calls[-1]["url"]


async def test_a2a_authenticated_skills_require_bearer_token(
    client: AsyncClient,
) -> None:
    resp = await client.post(
        "/a2a",
        headers={"A2A-Version": "1.0"},
        json=_rpc_send_message(parts=[{"data": {"skill": "list-circulars"}}]),
    )
    assert resp.status_code == 200
    task = resp.json()["result"]["task"]
    assert task["status"]["state"] == "TASK_STATE_AUTH_REQUIRED"
    auth_data = task["status"]["message"]["parts"][0]["data"]
    assert auth_data["auth_scheme"] == "bearer"
    assert auth_data["error"]["code"] == "authentication_required"


async def test_a2a_end_to_end_skills_and_rbac(
    client: AsyncClient,
    db_session: AsyncSession,
    mock_s3: dict[str, AsyncMock],
    mock_github: dict[str, AsyncMock],
    mock_temporal: AsyncMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    analyst_headers = {
        "Authorization": "Bearer mock-token-analyst_a|org_team_a|org:analyst"
    }
    admin_headers = {"Authorization": "Bearer mock-token-admin_a|org_team_a|org:admin"}
    reviewer_headers = {
        "Authorization": "Bearer mock-token-reviewer_a|org_team_a|org:reviewer"
    }
    team_b_headers = {"Authorization": "Bearer mock-token-admin_b|org_team_b|org:admin"}

    # Seed GitHub installation & repositories for Team A
    install_url_resp = await client.get(
        f"{API}/github/install-url", headers=admin_headers
    )
    assert install_url_resp.status_code == 200
    state = parse_qs(urlparse(install_url_resp.json()["install_url"]).query)["state"][0]
    cb_resp = await client.post(
        f"{API}/github/installations/callback",
        headers=admin_headers,
        json={"github_installation_id": 987654, "state": state},
    )
    assert cb_resp.status_code == 200
    repos_resp = await client.get(f"{API}/github/repositories", headers=analyst_headers)
    assert repos_resp.status_code == 200
    repo_ids = [r["id"] for r in repos_resp.json()]
    assert repo_ids

    # Analyst requests upload URL directly via A2A request-upload-url skill
    upload_a2a_resp = await client.post(
        "/a2a",
        headers={**analyst_headers, "A2A-Version": "1.0"},
        json=_rpc_send_message(
            parts=[
                {
                    "data": {
                        "skill": "request-upload-url",
                        "filename": "rbi-circular-a2a.pdf",
                        "mime_type": "application/pdf",
                    }
                }
            ]
        ),
    )
    assert upload_a2a_resp.status_code == 200
    upload_a2a_body = upload_a2a_resp.json()
    assert (
        upload_a2a_body["result"]["task"]["status"]["state"] == "TASK_STATE_COMPLETED"
    )
    upload_data = _extract_artifact_data(upload_a2a_body)
    file_id = upload_data["file_id"]
    assert upload_data["upload_url"] == "https://s3.example.com/presigned-put"

    # Reviewer cannot submit a circular via A2A
    forbidden_submit = await client.post(
        "/a2a",
        headers={**reviewer_headers, "A2A-Version": "1.0"},
        json=_rpc_send_message(
            parts=[
                {
                    "data": {
                        "skill": "submit-circular",
                        "file_id": file_id,
                        "title": "Blocked Review Submission",
                        "repository_ids": [repo_ids[0]],
                    }
                }
            ]
        ),
    )
    assert forbidden_submit.status_code == 200
    assert (
        forbidden_submit.json()["result"]["task"]["status"]["state"]
        == "TASK_STATE_FAILED"
    )

    # Analyst submits circular via A2A submit-circular skill
    submit_resp = await client.post(
        "/a2a",
        headers={**analyst_headers, "A2A-Version": "1.0"},
        json=_rpc_send_message(
            parts=[
                {
                    "data": {
                        "skill": "submit-circular",
                        "file_id": file_id,
                        "title": "RBI Digital Lending Update",
                        "regulator": "RBI",
                        "repository_ids": [repo_ids[0]],
                    }
                }
            ]
        ),
    )
    assert submit_resp.status_code == 200
    submit_body = submit_resp.json()
    assert submit_body["result"]["task"]["status"]["state"] == "TASK_STATE_COMPLETED"
    submit_data = _extract_artifact_data(submit_body)
    circular_id = submit_data["circular"]["id"]
    assert submit_data["circular"]["status"] == "queued"

    # List circulars via A2A (handles LLM-style status="None" / null limit gracefully)
    list_resp = await client.post(
        "/a2a",
        headers={**reviewer_headers, "A2A-Version": "1.0"},
        json=_rpc_send_message(
            parts=[
                {
                    "text": '{"skill": "list-circulars", "status": "None", "limit": "None", "offset": null}'
                }
            ]
        ),
    )
    assert list_resp.status_code == 200
    list_data = _extract_artifact_data(list_resp.json())
    assert list_data["count"] == 1
    assert list_data["circulars"][0]["id"] == circular_id

    # Team B cannot inspect Team A's circular via A2A
    cross_team = await client.post(
        "/a2a",
        headers={**team_b_headers, "A2A-Version": "1.0"},
        json=_rpc_send_message(
            parts=[{"data": {"skill": "list-circulars", "circular_id": circular_id}}]
        ),
    )
    assert cross_team.status_code == 200
    assert cross_team.json()["result"]["task"]["status"]["state"] == "TASK_STATE_FAILED"

    # Mock S3 compliance report & test natural-language report + Maker-Checker governance
    report_doc = {
        "circular_id": circular_id,
        "change_scope": "code_and_db",
        "summary": "Updated KYC threshold",
        "impact_analysis": "Low latency impact",
        "clause_references": ["Clause 4.2"],
        "obligation_mappings": [],
        "parameter_proposals": [
            {
                "proposal_id": "prop-1",
                "clause_id": "Clause 4.2",
                "bank_policy_ref": "POL-KYC-01",
                "mcp_source": "kyc__get_policy",
                "policy_id": "kyc_limit",
                "service_or_table": "kyc_rules",
                "parameter_key": "max_unverified_amount",
                "current_value": "25000",
                "proposed_value": "50000",
                "unit": "INR",
                "rationale": "Mandatory RBI cap",
            }
        ],
    }
    stored_objects: dict[str, bytes] = {
        f"org_team_a/{circular_id}/compliance_report.json": json.dumps(
            report_doc
        ).encode("utf-8")
    }

    async def fake_download(key: str, _scope: Any) -> bytes | None:
        return stored_objects.get(key)

    async def fake_upload(
        data: bytes, key: str, _scope: Any, mime_type: str = "application/json"
    ) -> str:
        del mime_type
        stored_objects[key] = data
        return key

    monkeypatch.setattr(storage_ops, "download", fake_download)
    monkeypatch.setattr(storage_ops, "upload", fake_upload)
    monkeypatch.setattr(
        workflow_activities,
        "async_session_factory",
        test_conftest.test_async_session_factory,
    )

    await workflow_activities.record_circular_pull_requests(
        RecordCircularPullRequestsInput(
            circular_id=circular_id,
            pull_requests=[
                PullRequestResult(
                    repository_id=repo_ids[0],
                    branch_name="circulex/rbi-digital-lending",
                    pr_number=42,
                    pr_url="https://github.com/global-finbank/transaction-rules/pull/42",
                )
            ],
        )
    )

    detail_with_pr_resp = await client.post(
        "/a2a",
        headers={**analyst_headers, "A2A-Version": "1.0"},
        json=_rpc_send_message(
            parts=[{"data": {"skill": "list-circulars", "circular_id": circular_id}}]
        ),
    )
    assert detail_with_pr_resp.status_code == 200
    detail_with_pr_data = _extract_artifact_data(detail_with_pr_resp.json())
    assert (
        detail_with_pr_data["circular"]["repositories"][0]["pr_url"]
        == "https://github.com/global-finbank/transaction-rules/pull/42"
    )

    report_resp = await client.post(
        "/a2a",
        headers={**analyst_headers, "A2A-Version": "1.0"},
        json=_rpc_send_message(
            parts=[
                {
                    "data": {
                        "skill": "get-compliance-report",
                        "circular_id": circular_id,
                    }
                }
            ]
        ),
    )
    assert report_resp.status_code == 200
    report_data = _extract_artifact_data(report_resp.json())
    assert report_data["report"]["parameter_proposals"][0]["proposal_id"] == "prop-1"
    assert (
        report_data["report"]["pull_requests"][0]["pr_url"]
        == "https://github.com/global-finbank/transaction-rules/pull/42"
    )
    assert (
        report_data["report"]["pull_requests"][0]["repository_full_name"]
        == "global-finbank/transaction-rules"
    )

    missing_spec_resp = await client.post(
        "/a2a",
        headers={**analyst_headers, "A2A-Version": "1.0"},
        json=_rpc_send_message(
            parts=[
                {
                    "data": {
                        "skill": "get-implementation-spec",
                        "circular_id": circular_id,
                    }
                }
            ]
        ),
    )
    assert missing_spec_resp.status_code == 200
    missing_spec_data = _extract_artifact_data(missing_spec_resp.json())
    assert missing_spec_data["implementation_spec"] == ""

    stored_objects[f"org_team_a/{circular_id}/implementation_spec.md"] = (
        "# Regulatory Compliance Implementation Task\n\n- **4.2**: Update KYC limit\n"
    ).encode("utf-8")
    spec_resp = await client.post(
        "/a2a",
        headers={**analyst_headers, "A2A-Version": "1.0"},
        json=_rpc_send_message(
            parts=[
                {
                    "data": {
                        "skill": "get-implementation-spec",
                        "circular_id": circular_id,
                    }
                }
            ]
        ),
    )
    assert spec_resp.status_code == 200
    spec_data = _extract_artifact_data(spec_resp.json())
    assert "Update KYC limit" in spec_data["implementation_spec"]

    # Maker submit (analyst) -> Checker approve (reviewer)
    maker_resp = await client.post(
        "/a2a",
        headers={**analyst_headers, "A2A-Version": "1.0"},
        json=_rpc_send_message(
            parts=[
                {
                    "data": {
                        "skill": "manage-parameter-proposal",
                        "action": "submit",
                        "circular_id": circular_id,
                        "proposal_id": "prop-1",
                        "proposed_value": "50000",
                        "note": "Submitted via A2A",
                    }
                }
            ]
        ),
    )
    assert maker_resp.status_code == 200
    assert (
        _extract_artifact_data(maker_resp.json())["proposal"]["status"]
        == "pending_review"
    )

    checker_resp = await client.post(
        "/a2a",
        headers={**reviewer_headers, "A2A-Version": "1.0"},
        json=_rpc_send_message(
            parts=[
                {
                    "data": {
                        "skill": "manage-parameter-proposal",
                        "action": "decide",
                        "circular_id": circular_id,
                        "proposal_id": "prop-1",
                        "decision": "approve",
                        "note": "Approved via A2A",
                    }
                }
            ]
        ),
    )
    assert checker_resp.status_code == 200
    assert (
        _extract_artifact_data(checker_resp.json())["proposal"]["status"] == "approved"
    )

    # List connected resources via A2A
    resources_resp = await client.post(
        "/a2a",
        headers={**analyst_headers, "A2A-Version": "1.0"},
        json=_rpc_send_message(parts=[{"data": {"skill": "list-connected-resources"}}]),
    )
    assert resources_resp.status_code == 200
    resources_data = _extract_artifact_data(resources_resp.json())
    assert len(resources_data["repositories"]) >= 1
    assert len(resources_data["files"]) >= 1

    # Retry failed circular via A2A
    circular_obj = await db_session.get(RegulatoryCircular, UUID(circular_id))
    assert circular_obj is not None
    circular_obj.status = CircularStatus.FAILED
    await db_session.commit()

    retry_resp = await client.post(
        "/a2a",
        headers={**analyst_headers, "A2A-Version": "1.0"},
        json=_rpc_send_message(
            parts=[{"data": {"skill": "retry-circular", "circular_id": circular_id}}]
        ),
    )
    assert retry_resp.status_code == 200
    retry_data = _extract_artifact_data(retry_resp.json())
    assert retry_data["circular"]["status"] == "queued"

    # Inspect circular usage & team usage summary via A2A
    circ_usage_resp = await client.post(
        "/a2a",
        headers={**reviewer_headers, "A2A-Version": "1.0"},
        json=_rpc_send_message(
            parts=[
                {"data": {"skill": "get-circular-usage", "circular_id": circular_id}}
            ]
        ),
    )
    assert circ_usage_resp.status_code == 200
    assert (
        _extract_artifact_data(circ_usage_resp.json())["usage"]["circular_id"]
        == circular_id
    )

    team_usage_resp = await client.post(
        "/a2a",
        headers={**reviewer_headers, "A2A-Version": "1.0"},
        json=_rpc_send_message(parts=[{"data": {"skill": "get-team-usage-summary"}}]),
    )
    assert team_usage_resp.status_code == 200
    assert (
        _extract_artifact_data(team_usage_resp.json())["summary"]["team_id"]
        == "org_team_a"
    )

    # Update circular (analyst allowed, reviewer denied)
    reviewer_update_denied = await client.post(
        "/a2a",
        headers={**reviewer_headers, "A2A-Version": "1.0"},
        json=_rpc_send_message(
            parts=[
                {
                    "data": {
                        "skill": "update-circular",
                        "circular_id": circular_id,
                        "notes": "Should fail",
                    }
                }
            ]
        ),
    )
    assert reviewer_update_denied.status_code == 200
    assert (
        reviewer_update_denied.json()["result"]["task"]["status"]["state"]
        == "TASK_STATE_FAILED"
    )

    update_resp = await client.post(
        "/a2a",
        headers={**analyst_headers, "A2A-Version": "1.0"},
        json=_rpc_send_message(
            parts=[
                {
                    "data": {
                        "skill": "update-circular",
                        "circular_id": circular_id,
                        "notes": "Updated via A2A",
                    }
                }
            ]
        ),
    )
    assert update_resp.status_code == 200
    assert (
        _extract_artifact_data(update_resp.json())["circular"]["notes"]
        == "Updated via A2A"
    )

    # Get pre-signed file download URL via A2A
    dl_resp = await client.post(
        "/a2a",
        headers={**reviewer_headers, "A2A-Version": "1.0"},
        json=_rpc_send_message(
            parts=[{"data": {"skill": "get-file-download-url", "file_id": file_id}}]
        ),
    )
    assert dl_resp.status_code == 200
    dl_data = _extract_artifact_data(dl_resp.json())
    assert dl_data["file_id"] == file_id
    assert dl_data["download_url"].startswith("https://")

    # Manage & test MCP servers via A2A (admin only)
    analyst_mcp_denied = await client.post(
        "/a2a",
        headers={**analyst_headers, "A2A-Version": "1.0"},
        json=_rpc_send_message(
            parts=[
                {
                    "data": {
                        "skill": "manage-mcp-servers",
                        "action": "create",
                        "name": "Denied MCP",
                        "url": "https://mcp.example.com/sse",
                    }
                }
            ]
        ),
    )
    assert analyst_mcp_denied.status_code == 200
    assert (
        analyst_mcp_denied.json()["result"]["task"]["status"]["state"]
        == "TASK_STATE_FAILED"
    )

    monkeypatch.setattr(
        "app.core.security._resolve_host_ips",
        lambda _host, _port: ["93.184.216.34"],
    )

    create_mcp_resp = await client.post(
        "/a2a",
        headers={**admin_headers, "A2A-Version": "1.0"},
        json=_rpc_send_message(
            parts=[
                {
                    "data": {
                        "skill": "manage-mcp-servers",
                        "action": "create",
                        "name": "A2A Test MCP",
                        "url": "https://mcp.example.com/sse",
                    }
                }
            ]
        ),
    )
    assert create_mcp_resp.status_code == 200
    mcp_server_id = _extract_artifact_data(create_mcp_resp.json())["mcp_server"]["id"]

    update_mcp_resp = await client.post(
        "/a2a",
        headers={**admin_headers, "A2A-Version": "1.0"},
        json=_rpc_send_message(
            parts=[
                {
                    "data": {
                        "skill": "manage-mcp-servers",
                        "action": "update",
                        "server_id": mcp_server_id,
                        "name": "A2A Test MCP Updated",
                    }
                }
            ]
        ),
    )
    assert update_mcp_resp.status_code == 200
    update_mcp_data = _extract_artifact_data(update_mcp_resp.json())["mcp_server"]
    assert update_mcp_data["name"] == "A2A Test MCP Updated"

    tested_server = McpServerRead.model_validate(update_mcp_data).model_copy(
        update={"status": McpServerStatus.CONNECTED}
    )
    monkeypatch.setattr(
        mcp_service,
        "test_mcp_server",
        AsyncMock(
            return_value=McpServerTestResponse(
                server=tested_server,
                server_name="A2A Test MCP Updated",
                tools=[McpToolInfo(name="ping", description="Health check")],
            )
        ),
    )
    test_mcp_resp = await client.post(
        "/a2a",
        headers={**admin_headers, "A2A-Version": "1.0"},
        json=_rpc_send_message(
            parts=[{"data": {"skill": "test-mcp-server", "server_id": mcp_server_id}}]
        ),
    )
    assert test_mcp_resp.status_code == 200
    assert (
        _extract_artifact_data(test_mcp_resp.json())["result"]["server"]["status"]
        == "connected"
    )

    delete_mcp_resp = await client.post(
        "/a2a",
        headers={**admin_headers, "A2A-Version": "1.0"},
        json=_rpc_send_message(
            parts=[
                {
                    "data": {
                        "skill": "manage-mcp-servers",
                        "action": "delete",
                        "server_id": mcp_server_id,
                    }
                }
            ]
        ),
    )
    assert delete_mcp_resp.status_code == 200
    assert (
        _extract_artifact_data(delete_mcp_resp.json())["deleted_server_id"]
        == mcp_server_id
    )


async def test_dashboard_agent_tokens_inherit_role_expiry_and_revoke(
    client: AsyncClient,
    db_session: AsyncSession,
    mock_s3: dict[str, AsyncMock],
) -> None:
    analyst_headers = {
        "Authorization": "Bearer mock-token-analyst_tok|org_team_tok|org:analyst"
    }
    reviewer_headers = {
        "Authorization": "Bearer mock-token-reviewer_tok|org_team_tok|org:reviewer"
    }
    admin_headers = {
        "Authorization": "Bearer mock-token-admin_tok|org_team_tok|org:admin"
    }

    # 1. Analyst creates a 2-hour token -> inherits org:analyst + custom expiry
    analyst_create = await client.post(
        f"{API}/agent-tokens",
        headers=analyst_headers,
        json={"name": "Analyst A2A Bot", "expires_in_seconds": 7200},
    )
    assert analyst_create.status_code == 201
    analyst_body = analyst_create.json()
    analyst_token_meta = analyst_body["token"]
    analyst_bearer = analyst_body["access_token"]
    assert analyst_token_meta["role"] == "org:analyst"
    assert analyst_token_meta["created_by_id"] == "analyst_tok"
    assert analyst_token_meta["team_id"] == "org_team_tok"
    delta_seconds = (
        datetime.fromisoformat(analyst_token_meta["expires_at"])
        - datetime.fromisoformat(analyst_token_meta["created_at"])
    ).total_seconds()
    assert 7190 <= delta_seconds <= 7210

    # 2. Reviewer creates a 24-hour token -> inherits org:reviewer
    reviewer_create = await client.post(
        f"{API}/agent-tokens",
        headers=reviewer_headers,
        json={"name": "Reviewer Read Bot", "expires_in_seconds": 86400},
    )
    assert reviewer_create.status_code == 201
    reviewer_bearer = reviewer_create.json()["access_token"]
    assert reviewer_create.json()["token"]["role"] == "org:reviewer"

    # Non-admin cannot mint a token for a different role
    escalate_resp = await client.post(
        f"{API}/agent-tokens",
        headers=analyst_headers,
        json={
            "name": "Escalation Attempt",
            "expires_in_seconds": 3600,
            "role": "org:admin",
        },
    )
    assert escalate_resp.status_code == 403

    # Admin can mint analyst or reviewer tokens explicitly
    admin_analyst_create = await client.post(
        f"{API}/agent-tokens",
        headers=admin_headers,
        json={
            "name": "Admin Minted Analyst",
            "expires_in_seconds": 3600,
            "role": "org:analyst",
        },
    )
    assert admin_analyst_create.status_code == 201
    assert admin_analyst_create.json()["token"]["role"] == "org:analyst"

    admin_reviewer_create = await client.post(
        f"{API}/agent-tokens",
        headers=admin_headers,
        json={
            "name": "Admin Minted Reviewer",
            "expires_in_seconds": 3600,
            "role": "org:reviewer",
        },
    )
    assert admin_reviewer_create.status_code == 201
    assert admin_reviewer_create.json()["token"]["role"] == "org:reviewer"
    admin_reviewer_bearer = admin_reviewer_create.json()["access_token"]

    admin_reviewer_upload_denied = await client.post(
        "/a2a",
        headers={
            "Authorization": f"Bearer {admin_reviewer_bearer}",
            "A2A-Version": "1.0",
        },
        json=_rpc_send_message(
            parts=[{"data": {"skill": "request-upload-url", "filename": "x.pdf"}}]
        ),
    )
    assert admin_reviewer_upload_denied.status_code == 200
    assert (
        admin_reviewer_upload_denied.json()["result"]["task"]["status"]["state"]
        == "TASK_STATE_FAILED"
    )

    # 3. Reviewer token can list circulars on /a2a, but cannot request upload URL
    list_ok = await client.post(
        "/a2a",
        headers={"Authorization": f"Bearer {reviewer_bearer}", "A2A-Version": "1.0"},
        json=_rpc_send_message(parts=[{"data": {"skill": "list-circulars"}}]),
    )
    assert list_ok.status_code == 200
    assert list_ok.json()["result"]["task"]["status"]["state"] == "TASK_STATE_COMPLETED"

    upload_denied = await client.post(
        "/a2a",
        headers={"Authorization": f"Bearer {reviewer_bearer}", "A2A-Version": "1.0"},
        json=_rpc_send_message(
            parts=[{"data": {"skill": "request-upload-url", "filename": "x.pdf"}}]
        ),
    )
    assert upload_denied.status_code == 200
    assert (
        upload_denied.json()["result"]["task"]["status"]["state"] == "TASK_STATE_FAILED"
    )

    # 4. Analyst token succeeds on analyst skill and records last_used_at
    upload_ok = await client.post(
        "/a2a",
        headers={"Authorization": f"Bearer {analyst_bearer}", "A2A-Version": "1.0"},
        json=_rpc_send_message(
            parts=[
                {
                    "data": {
                        "skill": "request-upload-url",
                        "filename": "agent-minted.pdf",
                    }
                }
            ]
        ),
    )
    assert upload_ok.status_code == 200
    assert (
        upload_ok.json()["result"]["task"]["status"]["state"] == "TASK_STATE_COMPLETED"
    )

    # 5. Agent token cannot mint or list REST /v1/agent-tokens (audience-scoped to A2A)
    rest_blocked = await client.get(
        f"{API}/agent-tokens",
        headers={"Authorization": f"Bearer {analyst_bearer}"},
    )
    assert rest_blocked.status_code == 401

    # 6. Non-admin sees only own tokens; admin sees all team tokens
    analyst_list = await client.get(f"{API}/agent-tokens", headers=analyst_headers)
    assert analyst_list.status_code == 200
    assert [t["name"] for t in analyst_list.json()] == ["Analyst A2A Bot"]
    assert analyst_list.json()[0]["last_used_at"] is not None

    admin_list = await client.get(f"{API}/agent-tokens", headers=admin_headers)
    assert admin_list.status_code == 200
    assert {t["name"] for t in admin_list.json()} == {
        "Analyst A2A Bot",
        "Reviewer Read Bot",
        "Admin Minted Analyst",
        "Admin Minted Reviewer",
    }

    # Reviewer cannot revoke analyst's token
    forbidden_revoke = await client.delete(
        f"{API}/agent-tokens/{analyst_token_meta['id']}",
        headers=reviewer_headers,
    )
    assert forbidden_revoke.status_code == 403

    # 7. Analyst revokes their token -> immediate AUTH_REQUIRED on /a2a
    revoke_ok = await client.delete(
        f"{API}/agent-tokens/{analyst_token_meta['id']}",
        headers=analyst_headers,
    )
    assert revoke_ok.status_code == 200
    assert revoke_ok.json()["revoked_at"] is not None

    revoked_call = await client.post(
        "/a2a",
        headers={"Authorization": f"Bearer {analyst_bearer}", "A2A-Version": "1.0"},
        json=_rpc_send_message(parts=[{"data": {"skill": "list-circulars"}}]),
    )
    assert revoked_call.status_code == 200
    assert (
        revoked_call.json()["result"]["task"]["status"]["state"]
        == "TASK_STATE_AUTH_REQUIRED"
    )

    # 8. Expired A2A token is rejected with AUTH_REQUIRED
    expired_id = uuid4()
    expired_record = AgentToken(
        id=expired_id,
        team_id="org_team_tok",
        created_by_id="analyst_tok",
        name="Expired Bot",
        role=TeamRole.ANALYST,
        token_preview="eyJ...exp",
        expires_at=datetime.now(UTC) - timedelta(minutes=5),
    )
    db_session.add(expired_record)
    await db_session.commit()
    expired_jwt = create_a2a_agent_jwt(
        token_id=str(expired_id),
        user_id="analyst_tok",
        team_id="org_team_tok",
        team_role="org:analyst",
        ttl_seconds=-60,
    )
    expired_call = await client.post(
        "/a2a",
        headers={"Authorization": f"Bearer {expired_jwt}", "A2A-Version": "1.0"},
        json=_rpc_send_message(parts=[{"data": {"skill": "list-circulars"}}]),
    )
    assert expired_call.status_code == 200
    assert (
        expired_call.json()["result"]["task"]["status"]["state"]
        == "TASK_STATE_AUTH_REQUIRED"
    )


async def test_a2a_and_rest_submit_circular_from_public_url(
    client: AsyncClient,
    mock_s3: dict[str, AsyncMock],
    mock_github: dict[str, AsyncMock],
    mock_temporal: AsyncMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    del mock_github
    analyst_headers = {
        "Authorization": "Bearer mock-token-url_analyst|org_team_url|org:analyst",
        "A2A-Version": "1.0",
    }
    admin_headers = {
        "Authorization": "Bearer mock-token-url_admin|org_team_url|org:admin",
        "A2A-Version": "1.0",
    }

    monkeypatch.setattr(
        "app.core.security._resolve_host_ips",
        lambda host, _port: (
            ["10.0.0.5"] if host == "internal.corp" else ["93.184.216.34"]
        ),
    )

    sample_pdf = b"%PDF-1.4\n1 0 obj\n<< /Type /Catalog >>\nendobj\n%%EOF"
    sample_html = b"""<!DOCTYPE html>
<html>
  <head>
    <title>Reserve Bank of India - KYC Master Direction Update</title>
    <style>.menu { display: none; }</style>
    <script>console.log("ignore");</script>
  </head>
  <body>
    <nav>Home | About | Notifications</nav>
    <main>
      <h1>Master Direction Amendment</h1>
      <p>Regulated entities shall update periodic KYC verification timelines.</p>
      <table>
        <tr><th>Risk Category</th><th>Interval</th></tr>
        <tr><td>High Risk</td><td>2 Years</td></tr>
        <tr><td>Medium Risk</td><td>8 Years</td></tr>
      </table>
    </main>
    <footer>Copyright RBI</footer>
  </body>
</html>"""

    legacy_html = b"""<!DOCTYPE html>
<html>
  <head><title>RBI Legacy Circular</title></head>
  <body>
    <table class="tablebg">
      <tr>
        <td>
          <h2>Payment Aggregator Guidelines</h2>
          <p>All payment aggregators shall verify merchant KYC records annually.</p>
          <table>
            <tr><th>Tier</th><th>Threshold</th></tr>
            <tr><td><p>Small</p></td><td><p>5 Lakh</p></td></tr>
          </table>
        </td>
      </tr>
    </table>
  </body>
</html>"""
    plain_text = b"RBI/2026-27/12: Regulated entities must report cyber incidents within 6 hours."

    class FakeStreamResponse:
        def __init__(
            self,
            *,
            status_code: int,
            headers: dict[str, str],
            body: bytes,
        ) -> None:
            self.status_code = status_code
            self.headers = httpx.Headers(headers)
            self._body = body

        async def __aenter__(self) -> "FakeStreamResponse":
            return self

        async def __aexit__(self, *args: Any) -> None:
            del args

        async def aiter_bytes(self):
            yield self._body

    class FakeUrlClient:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            del args, kwargs

        async def __aenter__(self) -> "FakeUrlClient":
            return self

        async def __aexit__(self, *args: Any) -> None:
            del args

        def stream(
            self, method: str, url: str, headers: dict[str, str] | None = None
        ) -> FakeStreamResponse:
            del method, headers
            if "NotificationUser.aspx" in url:
                return FakeStreamResponse(
                    status_code=200,
                    headers={"content-type": "text/html; charset=utf-8"},
                    body=sample_html,
                )
            if "legacy-table" in url:
                return FakeStreamResponse(
                    status_code=200,
                    headers={"content-type": "text/html; charset=utf-8"},
                    body=legacy_html,
                )
            if "plain-notice" in url:
                return FakeStreamResponse(
                    status_code=200,
                    headers={"content-type": "text/plain; charset=utf-8"},
                    body=plain_text,
                )
            if "redirect-to-private" in url:
                return FakeStreamResponse(
                    status_code=302,
                    headers={"location": "https://169.254.169.254/latest/meta-data"},
                    body=b"",
                )
            return FakeStreamResponse(
                status_code=200,
                headers={"content-type": "application/pdf"},
                body=sample_pdf,
            )

    monkeypatch.setattr(
        "app.services.url_ingestion_service.httpx.AsyncClient", FakeUrlClient
    )
    monkeypatch.setattr(
        workflow_activities,
        "async_session_factory",
        test_conftest.test_async_session_factory,
    )

    async def _run_queued_ingestion(circular_payload: dict[str, Any]) -> dict[str, Any]:
        assert circular_payload["status"] == "ingesting"
        assert circular_payload["file_id"] is None
        assert (
            circular_payload["temporal_workflow_id"]
            == f"circular-ingest-{circular_payload['id']}"
        )
        fake_client = mock_temporal.return_value
        last_call = fake_client.start_workflow.call_args
        assert last_call is not None
        assert last_call.args[0] == CircularUrlIngestionWorkflow.run
        wf_input = last_call.args[1]
        assert isinstance(wf_input, UrlIngestionWorkflowInput)
        await workflow_activities.ingest_circular_url_and_start_sandbox(wf_input)
        get_resp = await client.get(
            f"{API}/circulars/{circular_payload['id']}",
            headers=analyst_headers,
        )
        assert get_resp.status_code == 200
        return get_resp.json()

    # 0. A2A submit-circular without repository_ids or an active MCP server returns INPUT_REQUIRED
    html_url = "https://rbi.org.in/scripts/NotificationUser.aspx?Id=13782&Mode=0"
    missing_target_resp = await client.post(
        "/a2a",
        headers=analyst_headers,
        json=_rpc_send_message(
            parts=[
                {
                    "data": {
                        "skill": "submit-circular",
                        "source_url": html_url,
                        "regulator": "RBI",
                    }
                }
            ]
        ),
    )
    assert missing_target_resp.status_code == 200
    missing_target_task = missing_target_resp.json()["result"]["task"]
    assert missing_target_task["status"]["state"] == "TASK_STATE_INPUT_REQUIRED"
    missing_target_data = missing_target_task["status"]["message"]["parts"][0]["data"]
    assert missing_target_data["status"] == "input_required"
    assert missing_target_data["missing_fields"] == ["repository_ids"]
    assert missing_target_data["available_repositories"] == []

    # Connect GitHub repositories for org_team_url; omitting repository_ids now lists available_repositories
    install_url_resp = await client.get(
        f"{API}/github/install-url", headers=admin_headers
    )
    assert install_url_resp.status_code == 200
    install_state = parse_qs(urlparse(install_url_resp.json()["install_url"]).query)[
        "state"
    ][0]
    cb_resp = await client.post(
        f"{API}/github/installations/callback",
        headers=admin_headers,
        json={"github_installation_id": 654321, "state": install_state},
    )
    assert cb_resp.status_code == 200
    repos_resp = await client.get(f"{API}/github/repositories", headers=analyst_headers)
    assert repos_resp.status_code == 200
    url_repo_ids = [r["id"] for r in repos_resp.json()]
    assert url_repo_ids

    missing_repo_resp = await client.post(
        "/a2a",
        headers=analyst_headers,
        json=_rpc_send_message(
            parts=[
                {
                    "data": {
                        "skill": "submit-circular",
                        "source_url": html_url,
                        "regulator": "RBI",
                    }
                }
            ]
        ),
    )
    assert missing_repo_resp.status_code == 200
    missing_repo_task = missing_repo_resp.json()["result"]["task"]
    assert missing_repo_task["status"]["state"] == "TASK_STATE_INPUT_REQUIRED"
    missing_repo_data = missing_repo_task["status"]["message"]["parts"][0]["data"]
    assert [
        r["id"] for r in missing_repo_data["available_repositories"]
    ] == url_repo_ids

    # 1. HTML public URL via A2A submit-circular with repository_ids (returns immediately as ingesting, then activity extracts title + Markdown)
    html_resp = await client.post(
        "/a2a",
        headers=analyst_headers,
        json=_rpc_send_message(
            parts=[
                {
                    "data": {
                        "skill": "submit-circular",
                        "source_url": html_url,
                        "regulator": "RBI",
                        "repository_ids": [url_repo_ids[0]],
                    }
                }
            ]
        ),
    )
    assert html_resp.status_code == 200
    html_body = html_resp.json()
    assert html_body["result"]["task"]["status"]["state"] == "TASK_STATE_COMPLETED"
    queued_html_circular = _extract_artifact_data(html_body)["circular"]
    assert queued_html_circular["source_url"] == html_url
    assert [r["repository_id"] for r in queued_html_circular["repositories"]] == [
        url_repo_ids[0]
    ]
    html_circular = await _run_queued_ingestion(queued_html_circular)
    assert (
        html_circular["title"] == "Reserve Bank of India - KYC Master Direction Update"
    )
    assert html_circular["status"] == "queued"
    assert html_circular["file"]["content_type"] == "text/markdown"
    assert html_circular["file"]["filename"].endswith(".md")
    assert html_circular["file"]["is_active"] is True

    assert mock_s3["upload"].await_args is not None
    uploaded_md_bytes = mock_s3["upload"].await_args.args[0]
    uploaded_md_text = uploaded_md_bytes.decode("utf-8")
    assert "# Master Direction Amendment" in uploaded_md_text
    assert "| High Risk | 2 Years |" in uploaded_md_text
    assert "console.log" not in uploaded_md_text
    assert "Copyright RBI" not in uploaded_md_text

    # Connect an active Bank MCP server for org_team_url so repository_ids can be omitted for MCP/DB workflows
    mcp_resp = await client.post(
        "/a2a",
        headers=admin_headers,
        json=_rpc_send_message(
            parts=[
                {
                    "data": {
                        "skill": "manage-mcp-servers",
                        "action": "create",
                        "name": "Core Banking MCP",
                        "url": "https://mcp.bank.example.com/sse",
                        "is_active": True,
                    }
                }
            ]
        ),
    )
    assert mcp_resp.status_code == 200
    assert (
        mcp_resp.json()["result"]["task"]["status"]["state"] == "TASK_STATE_COMPLETED"
    )

    # 2. Bare public PDF URL in A2A plain text (works with active MCP server even without repository_ids or AI gateway)
    monkeypatch.setattr(settings, "AI_GATEWAY_API_KEY", "")
    pdf_url = (
        "https://rbidocs.rbi.org.in/rdocs/notification/PDFs/"
        "NT79258FF36ECA8F4886B3B01F55D166C2B2.PDF"
    )
    bare_url_resp = await client.post(
        "/a2a",
        headers=analyst_headers,
        json=_rpc_send_message(parts=[{"text": pdf_url}]),
    )
    assert bare_url_resp.status_code == 200
    bare_body = bare_url_resp.json()
    assert bare_body["result"]["task"]["status"]["state"] == "TASK_STATE_COMPLETED"
    pdf_circular = await _run_queued_ingestion(
        _extract_artifact_data(bare_body)["circular"]
    )
    assert pdf_circular["file"]["content_type"] == "application/pdf"
    assert (
        pdf_circular["file"]["filename"] == "NT79258FF36ECA8F4886B3B01F55D166C2B2.PDF"
    )
    assert mock_s3["upload"].await_args is not None
    assert mock_s3["upload"].await_args.args[0] == sample_pdf

    # 3. Direct PDF URL via REST POST /v1/circulars
    npci_url = (
        "https://www.npci.org.in/uploads/"
        "UPI_OC_No185_B_FY_2025_26_Addendum_to_OC_185_A_Implementation_of_higher_"
        "per_transaction_limit_for_specific_categories_in_UPI_ba517a0902.pdf"
    )
    rest_resp = await client.post(
        f"{API}/circulars",
        headers=analyst_headers,
        json={"source_url": npci_url, "regulator": "NPCI"},
    )
    assert rest_resp.status_code == 201
    rest_circular = await _run_queued_ingestion(rest_resp.json())
    assert rest_circular["regulator"] == "NPCI"
    assert rest_circular["file"]["content_type"] == "application/pdf"
    assert rest_circular["status"] == "queued"

    # 4. Legacy layout-table HTML (Trafilatura fallback preserves inner data table) + plain text without extension
    legacy_resp = await client.post(
        f"{API}/circulars",
        headers=analyst_headers,
        json={"source_url": "https://rbi.org.in/legacy-table", "regulator": "RBI"},
    )
    assert legacy_resp.status_code == 201
    legacy_circular = await _run_queued_ingestion(legacy_resp.json())
    assert legacy_circular["title"] == "RBI Legacy Circular"
    assert legacy_circular["file"]["content_type"] == "text/markdown"
    assert mock_s3["upload"].await_args is not None
    legacy_md = mock_s3["upload"].await_args.args[0].decode("utf-8")
    assert "## Payment Aggregator Guidelines" in legacy_md
    assert "| Small | 5 Lakh |" in legacy_md

    plain_resp = await client.post(
        f"{API}/circulars",
        headers=analyst_headers,
        json={"source_url": "https://rbi.org.in/plain-notice", "title": "Cyber Notice"},
    )
    assert plain_resp.status_code == 201
    plain_circular = await _run_queued_ingestion(plain_resp.json())
    assert plain_circular["title"] == "Cyber Notice"
    assert plain_circular["file"]["content_type"] == "text/plain"
    assert plain_circular["file"]["filename"].endswith(".txt")

    # 5. Synchronous SSRF blocking on private host and non-HTTPS URLs
    for bad_url in (
        "https://internal.corp/secret.pdf",
        "http://rbi.org.in/insecure.pdf",
    ):
        ssrf_resp = await client.post(
            "/a2a",
            headers=analyst_headers,
            json=_rpc_send_message(
                parts=[{"data": {"skill": "submit-circular", "url": bad_url}}]
            ),
        )
        assert ssrf_resp.status_code == 200
        status_obj = ssrf_resp.json()["result"]["task"]["status"]
        assert status_obj["state"] == "TASK_STATE_FAILED"
        error_data = status_obj["message"]["parts"][0]["data"]["error"]
        assert error_data["code"] == "validation_failed"
        assert "disallowed public URL" in error_data["message"]

    # 6. Redirect-to-private SSRF fails as non-retryable during ingestion activity
    redirect_resp = await client.post(
        f"{API}/circulars",
        headers=analyst_headers,
        json={"source_url": "https://rbi.org.in/redirect-to-private"},
    )
    assert redirect_resp.status_code == 201
    redirect_queued = redirect_resp.json()
    redirect_wf_input = mock_temporal.return_value.start_workflow.call_args.args[1]

    with pytest.raises(ApplicationError) as exc_info:
        await workflow_activities.ingest_circular_url_and_start_sandbox(
            redirect_wf_input
        )
    assert exc_info.value.non_retryable is True

    # Mark failed (as CircularUrlIngestionWorkflow's except block does) and verify retry restarts URL ingestion
    await workflow_activities.update_circular_status(
        UpdateCircularStatusInput(
            circular_id=redirect_queued["id"],
            status="failed",
            error_message="Disallowed redirect",
        )
    )
    retry_resp = await client.post(
        f"{API}/circulars/{redirect_queued['id']}/retry",
        headers=analyst_headers,
    )
    assert retry_resp.status_code == 200
    assert retry_resp.json()["status"] == "ingesting"

    # Delete while in INGESTING state cancels the ingestion workflow without touching S3
    delete_calls_before = mock_s3["delete"].await_count
    del_resp = await client.delete(
        f"{API}/circulars/{redirect_queued['id']}",
        headers=analyst_headers,
    )
    assert del_resp.status_code == 204
    assert mock_s3["delete"].await_count == delete_calls_before
    mock_temporal.return_value.get_workflow_handle.assert_any_call(
        f"circular-ingest-{redirect_queued['id']}"
    )
    mock_temporal.return_value.get_workflow_handle.return_value.cancel.assert_awaited()

    # 7. Cleanup uploaded S3 object if starting sandbox workflow fails during ingestion activity
    retryable_resp = await client.post(
        f"{API}/circulars",
        headers=analyst_headers,
        json={"source_url": pdf_url, "title": "Should Roll Back"},
    )
    assert retryable_resp.status_code == 201
    rollback_wf_input = mock_temporal.return_value.start_workflow.call_args.args[1]
    mock_temporal.side_effect = RuntimeError("Temporal unreachable")
    with pytest.raises(DependencyUnavailable):
        await workflow_activities.ingest_circular_url_and_start_sandbox(
            rollback_wf_input
        )
    assert mock_s3["delete"].await_count == delete_calls_before + 1
    assert mock_s3["delete"].await_args is not None
    assert (
        mock_s3["delete"]
        .await_args.kwargs["object_key"]
        .endswith("_NT79258FF36ECA8F4886B3B01F55D166C2B2.PDF")
    )

    # Initial POST /v1/circulars also returns 503 when Temporal is unavailable
    fail_resp = await client.post(
        f"{API}/circulars",
        headers=analyst_headers,
        json={"source_url": pdf_url, "title": "Temporal Down"},
    )
    assert fail_resp.status_code == 503


async def test_a2a_status_structured_data(
    client: AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verifies status.message carries structured DataPart on internal errors and cancel."""

    async def _boom(
        _payload: dict[str, Any], _raw_text: str, **_kwargs: Any
    ) -> Any:
        raise RuntimeError("unexpected boom")

    monkeypatch.setattr("app.a2a.executor._resolve_skill_and_params", _boom)
    err_resp = await client.post(
        "/a2a",
        headers={"A2A-Version": "1.0"},
        json=_rpc_send_message(parts=[{"text": "trigger error"}]),
    )
    assert err_resp.status_code == 200
    err_status = err_resp.json()["result"]["task"]["status"]
    assert err_status["state"] == "TASK_STATE_FAILED"
    assert (
        err_status["message"]["parts"][0]["data"]["error"]["code"] == "internal_error"
    )

    class _CaptureQueue(EventQueue):
        def __init__(self) -> None:
            self.events: list[Event] = []

        @override
        async def enqueue_event(self, event: Event) -> None:
            self.events.append(event)

    executor = CirculexAgentExecutor()
    queue = _CaptureQueue()
    await executor.cancel(
        RequestContext(call_context=ServerCallContext()),
        queue,
    )
    cancel_event = queue.events[0]
    assert isinstance(cancel_event, TaskStatusUpdateEvent)
    assert cancel_event.status.state == TaskState.TASK_STATE_CANCELED
    cancel_data = cancel_event.status.message.parts[0].data.struct_value.fields
    assert cancel_data["status"].string_value == "cancelled"


async def test_a2a_default_version_header(client: AsyncClient) -> None:
    """Omitting A2A-Version defaults to 1.0; explicit unsupported versions still fail."""
    ok_resp = await client.post(
        "/a2a",
        json=_rpc_send_message(parts=[{"data": {"skill": "capabilities"}}]),
    )
    assert ok_resp.status_code == 200
    ok_body = ok_resp.json()
    assert ok_body["result"]["task"]["status"]["state"] == "TASK_STATE_COMPLETED"

    bad_resp = await client.post(
        "/a2a",
        headers={"A2A-Version": "0.3"},
        json=_rpc_send_message(parts=[{"data": {"skill": "capabilities"}}]),
    )
    assert bad_resp.status_code == 200
    bad_body = bad_resp.json()
    assert bad_body["error"]["code"] == -32009


async def test_a2a_list_circulars_and_retry_surface_errors_and_live_stage(
    client: AsyncClient,
    mock_s3: dict[str, AsyncMock],
    mock_github: dict[str, AsyncMock],
    mock_temporal: AsyncMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verifies A2A list-circulars and retry-circular expose circular/repo errors and live stage."""
    del mock_s3, mock_github, mock_temporal
    monkeypatch.setattr(
        workflow_activities,
        "async_session_factory",
        test_conftest.test_async_session_factory,
    )

    headers = {
        "Authorization": "Bearer mock-token-a2a_err_user|org_a2a_err|org:admin",
        "A2A-Version": "1.0",
    }
    session_resp = await client.post("/v1/auth/session", headers=headers)
    assert session_resp.status_code == 200

    state = create_github_install_state("org_a2a_err", "a2a_err_user")
    inst_resp = await client.post(
        "/v1/github/installations/callback",
        headers=headers,
        json={"github_installation_id": 987654, "state": state},
    )
    assert inst_resp.status_code == 200
    repos_resp = await client.get("/v1/github/repositories", headers=headers)
    repo_id = str(repos_resp.json()[0]["id"])

    upload_resp = await client.post(
        "/v1/files/upload-url",
        headers=headers,
        json={
            "filename": "a2a-err.pdf",
            "mime_type": "application/pdf",
            "scope": "circulars",
        },
    )
    file_id = str(upload_resp.json()["file_id"])

    create_resp = await client.post(
        f"{API}/circulars",
        headers=headers,
        json={
            "title": "A2A Error Propagation Circular",
            "file_id": file_id,
            "repository_ids": [repo_id],
        },
    )
    assert create_resp.status_code == 201
    circular_id = str(create_resp.json()["id"])

    # Active circular lookup via A2A includes live_stage, live_stage_detail, and readiness flags
    monkeypatch.setattr(
        temporal_provider,
        "describe_circular_live_stage",
        AsyncMock(return_value=("running_coding_agent", "attempt=2")),
    )
    monkeypatch.setattr(
        storage_ops,
        "exists",
        AsyncMock(
            side_effect=lambda key, _scope: key.endswith("/implementation_spec.md")
        ),
    )
    live_a2a = await client.post(
        "/a2a",
        headers=headers,
        json=_rpc_send_message(
            parts=[{"data": {"skill": "list-circulars", "circular_id": circular_id}}]
        ),
    )
    assert live_a2a.status_code == 200
    live_body = live_a2a.json()
    live_data = _extract_artifact_data(live_body)["circular"]
    assert live_data["live_stage"] == "running_coding_agent"
    assert live_data["live_stage_detail"] == "attempt=2"
    assert live_data["report_available"] is False
    assert live_data["implementation_spec_available"] is True

    # Persist failure on circular and repo
    await workflow_activities.update_circular_status(
        UpdateCircularStatusInput(
            circular_id=circular_id,
            status="failed",
            error_code="verification_failed",
            error_message="Automated changes failed verification checks on global-finbank/transaction-rules.",
            repo_errors=[
                RepoErrorDetail(
                    repository_id=repo_id,
                    error_code="verification_failed",
                    error_message="Automated verification checks failed for global-finbank/transaction-rules.",
                )
            ],
        )
    )

    detail_a2a = await client.post(
        "/a2a",
        headers=headers,
        json=_rpc_send_message(
            parts=[{"data": {"skill": "list-circulars", "circular_id": circular_id}}]
        ),
    )
    detail_body = detail_a2a.json()
    detail_data = _extract_artifact_data(detail_body)["circular"]
    assert detail_data["status"] == "failed"
    assert detail_data["error_code"] == "verification_failed"
    assert (
        detail_data["error_message"]
        == "Automated changes failed verification checks on global-finbank/transaction-rules."
    )
    assert detail_data["repositories"][0]["status"] == "failed"
    assert detail_data["repositories"][0]["error_code"] == "verification_failed"
    assert (
        detail_data["repositories"][0]["error_message"]
        == "Automated verification checks failed for global-finbank/transaction-rules."
    )

    # List endpoint via A2A also includes error fields
    list_a2a = await client.post(
        "/a2a",
        headers=headers,
        json=_rpc_send_message(
            parts=[{"data": {"skill": "list-circulars", "status": "failed"}}]
        ),
    )
    list_data = _extract_artifact_data(list_a2a.json())
    assert list_data["count"] == 1
    assert list_data["circulars"][0]["error_code"] == "verification_failed"

    # Retry via A2A clears circular & repo errors
    retry_a2a = await client.post(
        "/a2a",
        headers=headers,
        json=_rpc_send_message(
            parts=[{"data": {"skill": "retry-circular", "circular_id": circular_id}}]
        ),
    )
    retry_data = _extract_artifact_data(retry_a2a.json())["circular"]
    assert retry_data["status"] == "queued"
    assert retry_data["error_code"] is None
    assert retry_data["error_message"] is None
    assert retry_data["repositories"][0]["error_code"] is None


async def test_a2a_postgres_task_store_persistence_and_tenant_isolation(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    team_a_headers = {
        "Authorization": "Bearer mock-token-user_a|org_team_persist_a|org:analyst",
        "A2A-Version": "1.0",
    }
    team_b_headers = {
        "Authorization": "Bearer mock-token-user_b|org_team_persist_b|org:analyst",
        "A2A-Version": "1.0",
    }
    context_id = f"ctx-{uuid4()}"

    send_resp = await client.post(
        "/a2a",
        headers=team_a_headers,
        json={
            "jsonrpc": "2.0",
            "id": "req-persist-1",
            "method": "SendMessage",
            "params": {
                "message": {
                    "messageId": str(uuid4()),
                    "contextId": context_id,
                    "role": "ROLE_USER",
                    "parts": [{"data": {"skill": "list-circulars"}}],
                }
            },
        },
    )
    assert send_resp.status_code == 200
    task = send_resp.json()["result"]["task"]
    task_id = task["id"]
    assert task["contextId"] == context_id
    assert task["status"]["state"] == "TASK_STATE_COMPLETED"

    # Verify rows exist in DB tables (Layer A + Layer B)
    stored_task = (
        await db_session.execute(
            select(A2ATaskRecord).where(col(A2ATaskRecord.id) == task_id)
        )
    ).scalar_one_or_none()
    assert stored_task is not None
    assert stored_task.owner == "team:org_team_persist_a"
    assert stored_task.context_id == context_id

    stored_version = (
        await db_session.execute(
            select(A2ATaskVersionRecord).where(
                col(A2ATaskVersionRecord.task_id) == task_id
            )
        )
    ).scalar_one_or_none()
    assert stored_version is not None
    assert stored_version.version >= 1

    stored_events = (
        (
            await db_session.execute(
                select(A2ATaskEventRecord).where(
                    col(A2ATaskEventRecord.task_id) == task_id
                )
            )
        )
        .scalars()
        .all()
    )
    assert len(stored_events) >= 1

    stored_ctx = (
        await db_session.execute(
            select(A2AContext).where(
                col(A2AContext.team_id) == "org_team_persist_a",
                col(A2AContext.context_id) == context_id,
            )
        )
    ).scalar_one_or_none()
    assert stored_ctx is not None
    assert len(stored_ctx.messages) == 2

    # Simulate process restart / replica switch by clearing in-memory ActiveTasks
    await fastapi_app.state.a2a_request_handler.aclose()
    fastapi_app.state.a2a_request_handler._active_task_registry._closed = False

    # Team A can retrieve the persisted task via GetTask and ListTasks
    get_resp = await client.post(
        "/a2a",
        headers=team_a_headers,
        json={
            "jsonrpc": "2.0",
            "id": "req-get-1",
            "method": "GetTask",
            "params": {"id": task_id},
        },
    )
    assert get_resp.status_code == 200
    assert get_resp.json()["result"]["id"] == task_id

    list_resp = await client.post(
        "/a2a",
        headers=team_a_headers,
        json={
            "jsonrpc": "2.0",
            "id": "req-list-1",
            "method": "ListTasks",
            "params": {"contextId": context_id},
        },
    )
    assert list_resp.status_code == 200
    listed_ids = [t["id"] for t in list_resp.json()["result"]["tasks"]]
    assert listed_ids == [task_id]

    # Team B cannot inspect or list Team A's persisted task
    cross_get = await client.post(
        "/a2a",
        headers=team_b_headers,
        json={
            "jsonrpc": "2.0",
            "id": "req-get-b",
            "method": "GetTask",
            "params": {"id": task_id},
        },
    )
    assert cross_get.status_code == 200
    assert "error" in cross_get.json()

    cross_list = await client.post(
        "/a2a",
        headers=team_b_headers,
        json={
            "jsonrpc": "2.0",
            "id": "req-list-b",
            "method": "ListTasks",
            "params": {"contextId": context_id},
        },
    )
    assert cross_list.status_code == 200
    assert cross_list.json()["result"].get("tasks", []) == []

    # Unauthenticated GetTask is rejected
    unauth_get = await client.post(
        "/a2a",
        headers={"A2A-Version": "1.0"},
        json={
            "jsonrpc": "2.0",
            "id": "req-get-anon",
            "method": "GetTask",
            "params": {"id": task_id},
        },
    )
    assert unauth_get.status_code == 200
    assert "error" in unauth_get.json()


async def test_a2a_multiturn_input_required_resume_and_context_memory(
    client: AsyncClient,
    db_session: AsyncSession,
    mock_github: dict[str, AsyncMock],
    mock_temporal: AsyncMock,
) -> None:
    admin_headers = {
        "Authorization": "Bearer mock-token-mt_admin|org_team_mt|org:admin",
        "A2A-Version": "1.0",
    }
    analyst_headers = {
        "Authorization": "Bearer mock-token-mt_analyst|org_team_mt|org:analyst",
        "A2A-Version": "1.0",
    }

    # Connect GitHub repository for org_team_mt
    install_url_resp = await client.get(
        f"{API}/github/install-url", headers=admin_headers
    )
    state = parse_qs(urlparse(install_url_resp.json()["install_url"]).query)["state"][0]
    await client.post(
        f"{API}/github/installations/callback",
        headers=admin_headers,
        json={"github_installation_id": 987654, "state": state},
    )
    repos_resp = await client.get(f"{API}/github/repositories", headers=analyst_headers)
    repo_id = repos_resp.json()[0]["id"]

    context_id = f"ctx-mt-{uuid4()}"
    source_url = "https://rbi.org.in/scripts/NotificationUser.aspx?Id=13782&Mode=0"

    # Turn 1: submit-circular without repository_ids -> INPUT_REQUIRED with pending state saved
    turn1_resp = await client.post(
        "/a2a",
        headers=analyst_headers,
        json={
            "jsonrpc": "2.0",
            "id": "mt-1",
            "method": "SendMessage",
            "params": {
                "message": {
                    "messageId": str(uuid4()),
                    "contextId": context_id,
                    "role": "ROLE_USER",
                    "parts": [
                        {
                            "data": {
                                "skill": "submit-circular",
                                "source_url": source_url,
                                "regulator": "RBI",
                            }
                        }
                    ],
                }
            },
        },
    )
    assert turn1_resp.status_code == 200
    turn1_task = turn1_resp.json()["result"]["task"]
    assert turn1_task["status"]["state"] == "TASK_STATE_INPUT_REQUIRED"
    task_id = turn1_task["id"]

    ctx_after_t1 = (
        await db_session.execute(
            select(A2AContext).where(
                col(A2AContext.team_id) == "org_team_mt",
                col(A2AContext.context_id) == context_id,
            )
        )
    ).scalar_one()
    assert ctx_after_t1.pending_skill == "submit-circular"
    assert ctx_after_t1.pending_params["source_url"] == source_url

    # Turn 2: reply on the same task_id & context_id with ONLY repository_ids (no skill or source_url)
    turn2_resp = await client.post(
        "/a2a",
        headers=analyst_headers,
        json={
            "jsonrpc": "2.0",
            "id": "mt-2",
            "method": "SendMessage",
            "params": {
                "message": {
                    "messageId": str(uuid4()),
                    "taskId": task_id,
                    "contextId": context_id,
                    "role": "ROLE_USER",
                    "parts": [{"data": {"repository_ids": [repo_id]}}],
                }
            },
        },
    )
    assert turn2_resp.status_code == 200
    turn2_body = turn2_resp.json()
    turn2_task = turn2_body["result"]["task"]
    assert turn2_task["id"] == task_id
    assert turn2_task["status"]["state"] == "TASK_STATE_COMPLETED"
    created_circular = _extract_artifact_data(turn2_body)["circular"]
    circular_id = created_circular["id"]
    assert created_circular["source_url"] == source_url
    assert created_circular["regulator"] == "RBI"

    await db_session.refresh(ctx_after_t1)
    assert ctx_after_t1.pending_skill is None
    assert str(ctx_after_t1.active_circular_id) == circular_id

    # Turn 3: new task in the same context_id omits circular_id -> auto-resolved from memory
    turn3_resp = await client.post(
        "/a2a",
        headers=analyst_headers,
        json={
            "jsonrpc": "2.0",
            "id": "mt-3",
            "method": "SendMessage",
            "params": {
                "message": {
                    "messageId": str(uuid4()),
                    "contextId": context_id,
                    "role": "ROLE_USER",
                    "parts": [{"data": {"skill": "get-implementation-spec"}}],
                }
            },
        },
    )
    assert turn3_resp.status_code == 200
    turn3_task = turn3_resp.json()["result"]["task"]
    assert turn3_task["status"]["state"] == "TASK_STATE_COMPLETED"
    assert circular_id in turn3_task["status"]["message"]["parts"][0]["data"]["message"]


async def test_a2a_multiturn_nl_router_carries_history_and_active_entities(
    client: AsyncClient,
    mock_github: dict[str, AsyncMock],
    mock_temporal: AsyncMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    admin_headers = {
        "Authorization": "Bearer mock-token-nl_admin|org_team_nl|org:admin",
        "A2A-Version": "1.0",
    }
    analyst_headers = {
        "Authorization": "Bearer mock-token-nl_analyst|org_team_nl|org:analyst",
        "A2A-Version": "1.0",
    }

    install_url_resp = await client.get(
        f"{API}/github/install-url", headers=admin_headers
    )
    state = parse_qs(urlparse(install_url_resp.json()["install_url"]).query)["state"][0]
    await client.post(
        f"{API}/github/installations/callback",
        headers=admin_headers,
        json={"github_installation_id": 987654, "state": state},
    )
    repos_resp = await client.get(f"{API}/github/repositories", headers=analyst_headers)
    repo_id = repos_resp.json()[0]["id"]

    monkeypatch.setattr(
        settings, "AI_GATEWAY_URL", "https://integrate.api.nvidia.com/v1"
    )
    monkeypatch.setattr(settings, "AI_GATEWAY_API_KEY", "test-gateway-key")
    monkeypatch.setattr(settings, "MODEL_EXTRACTION", "nvidia/nemotron-3.5")

    llm_requests: list[dict[str, Any]] = []
    source_url = "https://rbi.org.in/scripts/NotificationUser.aspx?Id=13782&Mode=0"

    class MultiTurnFakeClient:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            del args, kwargs

        async def __aenter__(self) -> "MultiTurnFakeClient":
            return self

        async def __aexit__(self, *args: Any) -> None:
            del args

        async def post(
            self, url: str, headers: dict[str, str], json: dict[str, Any]
        ) -> MagicMock:
            del url, headers
            llm_requests.append(json)
            resp = MagicMock()
            resp.raise_for_status = MagicMock()
            latest_prompt = json["messages"][-1]["content"]

            if "Submit" in latest_prompt:
                tool_name = "submit_circular"
                tool_args = {"source_url": source_url}
            elif "transaction-rules" in latest_prompt:
                # LLM only extracts repository_ids; router merges source_url from pending_params
                tool_name = "submit_circular"
                tool_args = {"repository_ids": [repo_id]}
            else:
                # LLM calls get_compliance_report without circular_id; executor resolves active_circular_id
                tool_name = "get_compliance_report"
                tool_args = {}

            resp.json.return_value = {
                "choices": [
                    {
                        "message": {
                            "tool_calls": [
                                {
                                    "function": {
                                        "name": tool_name,
                                        "arguments": json_dumps(tool_args),
                                    }
                                }
                            ]
                        }
                    }
                ]
            }
            return resp

    json_dumps = json.dumps
    monkeypatch.setattr(httpx, "AsyncClient", MultiTurnFakeClient)

    context_id = f"ctx-nl-{uuid4()}"

    # Turn 1: NL submit without repo -> INPUT_REQUIRED
    nl1 = await client.post(
        "/a2a",
        headers=analyst_headers,
        json={
            "jsonrpc": "2.0",
            "id": "nl-1",
            "method": "SendMessage",
            "params": {
                "message": {
                    "messageId": str(uuid4()),
                    "contextId": context_id,
                    "role": "ROLE_USER",
                    "parts": [{"text": f"Submit {source_url}"}],
                }
            },
        },
    )
    assert nl1.status_code == 200
    assert (
        nl1.json()["result"]["task"]["status"]["state"] == "TASK_STATE_INPUT_REQUIRED"
    )

    # Turn 2: NL reply with only repo name -> router sees history + pending_params & merges source_url
    nl2 = await client.post(
        "/a2a",
        headers=analyst_headers,
        json={
            "jsonrpc": "2.0",
            "id": "nl-2",
            "method": "SendMessage",
            "params": {
                "message": {
                    "messageId": str(uuid4()),
                    "contextId": context_id,
                    "role": "ROLE_USER",
                    "parts": [{"text": "Use the transaction-rules repository"}],
                }
            },
        },
    )
    assert nl2.status_code == 200
    nl2_body = nl2.json()
    assert nl2_body["result"]["task"]["status"]["state"] == "TASK_STATE_COMPLETED"
    circular_id = _extract_artifact_data(nl2_body)["circular"]["id"]

    # Verify LLM saw prior turn & pending_skill in system prompt on Turn 2
    t2_messages = llm_requests[1]["messages"]
    assert "submit-circular" in t2_messages[0]["content"]
    assert any(
        m["role"] == "user" and source_url in m["content"] for m in t2_messages[:-1]
    )

    # Turn 3: NL follow-up referencing "its" without repeating circular_id
    nl3 = await client.post(
        "/a2a",
        headers=analyst_headers,
        json={
            "jsonrpc": "2.0",
            "id": "nl-3",
            "method": "SendMessage",
            "params": {
                "message": {
                    "messageId": str(uuid4()),
                    "contextId": context_id,
                    "role": "ROLE_USER",
                    "parts": [{"text": "Now get its compliance report"}],
                }
            },
        },
    )
    assert nl3.status_code == 200
    nl3_body = nl3.json()
    assert nl3_body["result"]["task"]["status"]["state"] == "TASK_STATE_COMPLETED"
    assert _extract_artifact_data(nl3_body)["report"]["circular_id"] == circular_id

    # Verify Turn 3 LLM system prompt carried active_circular_id + conversation history
    t3_messages = llm_requests[2]["messages"]
    assert circular_id in t3_messages[0]["content"]
    assert len(t3_messages) >= 6


async def test_a2a_cleanup_webhook_prunes_stale_contexts_and_tasks(
    client: AsyncClient,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "CLEANUP_WEBHOOK_SECRET", "")
    assert (await client.post(f"{API}/webhooks/a2a/cleanup")).status_code == 503

    monkeypatch.setattr(settings, "CLEANUP_WEBHOOK_SECRET", "a2a-cleanup-secret")
    assert (
        await client.post(
            f"{API}/webhooks/a2a/cleanup",
            headers={"Authorization": "Bearer wrong-secret"},
        )
    ).status_code == 400

    team_headers = {
        "Authorization": "Bearer mock-token-a2a_clean|org_a2a_clean|org:analyst",
        "A2A-Version": "1.0",
    }
    stale_ctx_id = f"stale-ctx-{uuid4()}"
    fresh_ctx_id = f"fresh-ctx-{uuid4()}"

    for idx, cid in enumerate((stale_ctx_id, fresh_ctx_id), 1):
        resp = await client.post(
            "/a2a",
            headers=team_headers,
            json={
                "jsonrpc": "2.0",
                "id": f"clean-{idx}",
                "method": "SendMessage",
                "params": {
                    "message": {
                        "messageId": str(uuid4()),
                        "contextId": cid,
                        "role": "ROLE_USER",
                        "parts": [{"data": {"skill": "list-circulars"}}],
                    }
                },
            },
        )
        assert resp.status_code == 200

    # Backdate stale_ctx and its A2ATaskRecord by 35 days
    stale_cutoff_dt = datetime.now(UTC) - timedelta(days=35)
    stale_ctx_row = (
        await db_session.execute(
            select(A2AContext).where(col(A2AContext.context_id) == stale_ctx_id)
        )
    ).scalar_one()
    stale_ctx_row.updated_at = stale_cutoff_dt
    db_session.add(stale_ctx_row)

    stale_task_row = (
        await db_session.execute(
            select(A2ATaskRecord).where(col(A2ATaskRecord.context_id) == stale_ctx_id)
        )
    ).scalar_one()
    stale_task_id = stale_task_row.id
    stale_task_row.last_updated = stale_cutoff_dt.replace(tzinfo=None)
    db_session.add(stale_task_row)
    await db_session.commit()

    cleanup_resp = await client.post(
        f"{API}/webhooks/a2a/cleanup",
        headers={"Authorization": "Bearer a2a-cleanup-secret"},
    )
    assert cleanup_resp.status_code == 200
    body = cleanup_resp.json()
    assert body["status"] == "ok"
    assert body["retention_days"] == settings.A2A_RETENTION_DAYS
    assert body["deleted_contexts"] == 1
    assert body["deleted_tasks"] == 1
    assert body["deleted_task_versions"] == 1
    assert body["deleted_task_events"] >= 1

    # Stale rows are gone; fresh context & task remain
    assert (
        await db_session.execute(
            select(A2AContext).where(col(A2AContext.context_id) == stale_ctx_id)
        )
    ).scalar_one_or_none() is None
    assert (
        await db_session.execute(
            select(A2ATaskRecord).where(col(A2ATaskRecord.id) == stale_task_id)
        )
    ).scalar_one_or_none() is None
    assert (
        await db_session.execute(
            select(A2ATaskVersionRecord).where(
                col(A2ATaskVersionRecord.task_id) == stale_task_id
            )
        )
    ).scalar_one_or_none() is None
    assert (
        await db_session.execute(
            select(A2ATaskEventRecord).where(
                col(A2ATaskEventRecord.task_id) == stale_task_id
            )
        )
    ).first() is None
    assert (
        await db_session.execute(
            select(A2AContext).where(col(A2AContext.context_id) == fresh_ctx_id)
        )
    ).scalar_one_or_none() is not None

    # Custom ?retention_days=1 query parameter overrides default
    fresh_ctx_row = (
        await db_session.execute(
            select(A2AContext).where(col(A2AContext.context_id) == fresh_ctx_id)
        )
    ).scalar_one()
    fresh_ctx_row.updated_at = datetime.now(UTC) - timedelta(days=2)
    db_session.add(fresh_ctx_row)
    await db_session.commit()

    custom_resp = await client.post(
        f"{API}/webhooks/a2a/cleanup",
        headers={"Authorization": "Bearer a2a-cleanup-secret"},
        params={"retention_days": 1},
    )
    assert custom_resp.status_code == 200
    assert custom_resp.json()["retention_days"] == 1
    assert custom_resp.json()["deleted_contexts"] == 1


async def test_a2a_context_list_and_delete_endpoints(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    analyst_a = {
        "Authorization": "Bearer mock-token-ctx_a|org_ctx_a|org:analyst",
        "A2A-Version": "1.0",
    }
    reviewer_a = {
        "Authorization": "Bearer mock-token-rev_a|org_ctx_a|org:reviewer",
        "A2A-Version": "1.0",
    }
    analyst_b = {
        "Authorization": "Bearer mock-token-ctx_b|org_ctx_b|org:analyst",
        "A2A-Version": "1.0",
    }

    ctx_a_id = f"ctx-a-{uuid4()}"
    ctx_b_id = f"ctx-b-{uuid4()}"

    for headers, cid in ((analyst_a, ctx_a_id), (analyst_b, ctx_b_id)):
        resp = await client.post(
            "/a2a",
            headers=headers,
            json={
                "jsonrpc": "2.0",
                "id": f"seed-{cid}",
                "method": "SendMessage",
                "params": {
                    "message": {
                        "messageId": str(uuid4()),
                        "contextId": cid,
                        "role": "ROLE_USER",
                        "parts": [{"data": {"skill": "list-circulars"}}],
                    }
                },
            },
        )
        assert resp.status_code == 200

    list_a = await client.get(f"{API}/a2a/contexts", headers=analyst_a)
    assert list_a.status_code == 200
    assert [c["context_id"] for c in list_a.json()] == [ctx_a_id]
    assert "id" not in list_a.json()[0]
    assert "pending_params" not in list_a.json()[0]

    list_b = await client.get(f"{API}/a2a/contexts", headers=analyst_b)
    assert list_b.status_code == 200
    assert [c["context_id"] for c in list_b.json()] == [ctx_b_id]

    # Reviewer cannot delete context; cross-tenant delete returns 404
    assert (
        await client.delete(f"{API}/a2a/contexts/{ctx_a_id}", headers=reviewer_a)
    ).status_code == 403
    assert (
        await client.delete(f"{API}/a2a/contexts/{ctx_a_id}", headers=analyst_b)
    ).status_code == 404

    # Analyst A deletes ctx_a_id -> removes both A2AContext and persisted A2ATaskRecord
    del_resp = await client.delete(f"{API}/a2a/contexts/{ctx_a_id}", headers=analyst_a)
    assert del_resp.status_code == 200
    del_data = del_resp.json()
    assert del_data["status"] == "deleted"
    assert del_data["deleted_contexts"] == 1
    assert del_data["deleted_tasks"] == 1

    assert (await client.get(f"{API}/a2a/contexts", headers=analyst_a)).json() == []
    assert (
        await db_session.execute(
            select(A2ATaskRecord).where(col(A2ATaskRecord.context_id) == ctx_a_id)
        )
    ).scalar_one_or_none() is None
    assert (
        await client.delete(f"{API}/a2a/contexts/{ctx_a_id}", headers=analyst_a)
    ).status_code == 404


async def test_a2a_clerk_deletion_webhooks_purge_contexts_and_tasks(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    headers = {
        "Authorization": "Bearer mock-token-del_user|org_del_team|org:analyst",
        "A2A-Version": "1.0",
    }
    ctx_id = f"ctx-del-{uuid4()}"
    resp = await client.post(
        "/a2a",
        headers=headers,
        json={
            "jsonrpc": "2.0",
            "id": "del-seed-1",
            "method": "SendMessage",
            "params": {
                "message": {
                    "messageId": str(uuid4()),
                    "contextId": ctx_id,
                    "role": "ROLE_USER",
                    "parts": [{"data": {"skill": "list-circulars"}}],
                }
            },
        },
    )
    assert resp.status_code == 200

    await auth_service.handle_clerk_webhook(
        db_session,
        {"type": "organization.deleted", "data": {"id": "org_del_team"}},
    )
    await auth_service.handle_clerk_webhook(
        db_session,
        {"type": "user.deleted", "data": {"id": "del_user"}},
    )
    await db_session.commit()

    assert (
        await db_session.execute(
            select(A2AContext).where(col(A2AContext.context_id) == ctx_id)
        )
    ).scalar_one_or_none() is None
    assert (
        await db_session.execute(
            select(A2ATaskRecord).where(col(A2ATaskRecord.context_id) == ctx_id)
        )
    ).scalar_one_or_none() is None
