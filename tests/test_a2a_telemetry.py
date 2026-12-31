import json
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from urllib.parse import parse_qs, urlparse
from uuid import uuid4

import httpx
import pytest
from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from app.a2a.router import _extract_gemini_telemetry
from app.core.config import settings
from app.core.pricing import clear_pricing_catalog
from app.core.security import create_sandbox_jwt
from app.models.a2a import A2ATaskRecord
from app.models.usage import A2AUsageEvent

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


def _parse_sse_json_events(raw_body: str) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    for line in raw_body.splitlines():
        if line.startswith("data:"):
            payload = line.removeprefix("data:").strip()
            if payload:
                events.append(json.loads(payload))
    return events


def _install_fake_gateway(
    monkeypatch: pytest.MonkeyPatch,
    responses_by_mode: dict[str, dict[str, Any]],
    *,
    initial_mode: str,
) -> type[Any]:
    class FakeGatewayAsyncClient:
        mode = initial_mode

        def __init__(self, **_kwargs: Any) -> None:
            pass

        async def __aenter__(self) -> "FakeGatewayAsyncClient":
            return self

        async def __aexit__(self, *_args: Any) -> None:
            pass

        async def post(self, _url: str, **_kwargs: Any) -> MagicMock:
            resp = MagicMock()
            resp.raise_for_status = MagicMock()
            resp.json.return_value = responses_by_mode[self.mode]
            return resp

    monkeypatch.setattr(httpx, "AsyncClient", FakeGatewayAsyncClient)
    return FakeGatewayAsyncClient


async def test_a2a_response_telemetry_metadata(
    client: AsyncClient,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. Explicit JSON skill fast-path: emits duration_ms only, omits unavailable LLM fields
    fast_resp = await client.post(
        "/a2a",
        headers={"A2A-Version": "1.0"},
        json=_rpc_send_message(parts=[{"data": {"skill": "capabilities"}}]),
    )
    assert fast_resp.status_code == 200
    fast_telemetry = fast_resp.json()["result"]["task"]["metadata"]["telemetry"]
    assert isinstance(fast_telemetry["duration_ms"], (int, float))
    assert fast_telemetry["duration_ms"] >= 0
    for omitted_key in (
        "input_tokens",
        "output_tokens",
        "total_tokens",
        "llm_calls",
        "agents_invoked",
        "models_used",
        "estimated_cost_usd",
        "agents",
    ):
        assert omitted_key not in fast_telemetry

    # 2. Streaming capabilities: final statusUpdate carries metadata.telemetry
    async with client.stream(
        "POST",
        "/a2a",
        headers={"A2A-Version": "1.0"},
        json=_rpc_send_message(
            method="SendStreamingMessage",
            parts=[{"data": {"skill": "capabilities"}}],
        ),
    ) as stream_resp:
        assert stream_resp.status_code == 200
        stream_events = _parse_sse_json_events(
            (await stream_resp.aread()).decode("utf-8")
        )
    final_updates = [
        evt["result"]["statusUpdate"]
        for evt in stream_events
        if evt["result"].get("statusUpdate", {}).get("status", {}).get("state")
        == "TASK_STATE_COMPLETED"
    ]
    assert len(final_updates) == 1
    assert isinstance(
        final_updates[0]["metadata"]["telemetry"]["duration_ms"], (int, float)
    )
    assert "llm_calls" not in final_updates[0]["metadata"]["telemetry"]

    # 3. NL routing via OpenAI gateway (with usage) -> Task + Streaming telemetry
    monkeypatch.setattr(settings, "AI_GATEWAY_URL", "https://api.openai.com/v1")
    monkeypatch.setattr(settings, "AI_GATEWAY_API_KEY", "sk-test")
    monkeypatch.setattr(settings, "MODEL_EXTRACTION", "gpt-4o-mini")

    fake_client_cls = _install_fake_gateway(
        monkeypatch,
        {
            "openai_with_usage": {
                "model": "gpt-4o-mini",
                "choices": [
                    {
                        "message": {
                            "tool_calls": [
                                {
                                    "function": {
                                        "name": "capabilities",
                                        "arguments": "{}",
                                    }
                                }
                            ]
                        }
                    }
                ],
                "usage": {
                    "prompt_tokens": 1200,
                    "completion_tokens": 350,
                    "total_tokens": 1550,
                    "prompt_tokens_details": {"cached_tokens": 200},
                },
            },
            "openai_without_usage": {
                "choices": [
                    {
                        "message": {
                            "tool_calls": [
                                {
                                    "function": {
                                        "name": "capabilities",
                                        "arguments": "{}",
                                    }
                                }
                            ]
                        }
                    }
                ]
            },
            "gemini_input_required": {
                "modelVersion": "gemini-2.5-flash",
                "candidates": [
                    {"content": {"parts": [{"text": "Which circular do you mean?"}]}}
                ],
                "usageMetadata": {
                    "promptTokenCount": 500,
                    "candidatesTokenCount": 120,
                    "thoughtsTokenCount": 30,
                    "totalTokenCount": 650,
                },
            },
        },
        initial_mode="openai_with_usage",
    )

    nl_resp = await client.post(
        "/a2a",
        headers={"A2A-Version": "1.0"},
        json=_rpc_send_message(parts=[{"text": "What can Circulex do?"}]),
    )
    assert nl_resp.status_code == 200
    nl_tel = nl_resp.json()["result"]["task"]["metadata"]["telemetry"]
    assert nl_tel["input_tokens"] == 1200
    assert nl_tel["output_tokens"] == 350
    assert nl_tel["total_tokens"] == 1550
    assert nl_tel["llm_calls"] == 1
    assert nl_tel["agents_invoked"] == 1
    assert nl_tel["models_used"] == ["gpt-4o-mini"]
    assert nl_tel["estimated_cost_usd"] > 0
    assert nl_tel["duration_ms"] >= 0
    assert len(nl_tel["agents"]) == 1
    assert nl_tel["agents"][0]["name"] == "A2A"
    assert nl_tel["agents"][0]["input_tokens"] == 1200
    assert nl_tel["agents"][0]["output_tokens"] == 350
    assert nl_tel["agents"][0]["total_tokens"] == 1550
    assert nl_tel["agents"][0]["llm_calls"] == 1
    assert nl_tel["agents"][0]["models_used"] == ["gpt-4o-mini"]
    assert nl_tel["agents"][0]["estimated_cost_usd"] == nl_tel["estimated_cost_usd"]
    assert nl_tel["agents"][0]["duration_ms"] >= 0

    # Streaming NL routing puts full telemetry on final statusUpdate
    async with client.stream(
        "POST",
        "/a2a",
        headers={"A2A-Version": "1.0"},
        json=_rpc_send_message(
            method="SendStreamingMessage",
            parts=[{"text": "Show capabilities"}],
        ),
    ) as nl_stream:
        nl_stream_events = _parse_sse_json_events(
            (await nl_stream.aread()).decode("utf-8")
        )
    nl_final = [
        evt["result"]["statusUpdate"]
        for evt in nl_stream_events
        if evt["result"].get("statusUpdate", {}).get("status", {}).get("state")
        == "TASK_STATE_COMPLETED"
    ][-1]
    assert nl_final["metadata"]["telemetry"]["total_tokens"] == 1550
    assert nl_final["metadata"]["telemetry"]["models_used"] == ["gpt-4o-mini"]

    # 4. Gateway without usage -> omits unavailable token/cost fields (no artificial zeros)
    fake_client_cls.mode = "openai_without_usage"
    no_usage_resp = await client.post(
        "/a2a",
        headers={"A2A-Version": "1.0"},
        json=_rpc_send_message(parts=[{"text": "What can you do?"}]),
    )
    assert no_usage_resp.status_code == 200
    no_usage_tel = no_usage_resp.json()["result"]["task"]["metadata"]["telemetry"]
    assert no_usage_tel["llm_calls"] == 1
    assert no_usage_tel["agents_invoked"] == 1
    assert no_usage_tel["models_used"] == ["gpt-4o-mini"]
    for omitted in (
        "input_tokens",
        "output_tokens",
        "total_tokens",
        "estimated_cost_usd",
    ):
        assert omitted not in no_usage_tel
        assert omitted not in no_usage_tel["agents"][0]

    # 5. Gemini gateway on TASK_STATE_INPUT_REQUIRED -> sums candidates + thoughts tokens
    monkeypatch.setattr(
        settings, "AI_GATEWAY_URL", "https://generativelanguage.googleapis.com"
    )
    monkeypatch.setattr(settings, "MODEL_EXTRACTION", "gemini-2.5-flash")
    fake_client_cls.mode = "gemini_input_required"

    gemini_resp = await client.post(
        "/a2a",
        headers={"A2A-Version": "1.0"},
        json=_rpc_send_message(parts=[{"text": "Check circular"}]),
    )
    assert gemini_resp.status_code == 200
    gemini_task = gemini_resp.json()["result"]["task"]
    assert gemini_task["status"]["state"] == "TASK_STATE_INPUT_REQUIRED"
    gem_tel = gemini_task["metadata"]["telemetry"]
    assert gem_tel["input_tokens"] == 500
    assert gem_tel["output_tokens"] == 150
    assert gem_tel["total_tokens"] == 650
    assert gem_tel["models_used"] == ["gemini-2.5-flash"]
    assert gem_tel["estimated_cost_usd"] > 0

    # 6. Ephemeral telemetry is NOT persisted onto a2a_tasks.metadata
    persisted_task = (
        await db_session.execute(
            select(A2ATaskRecord).where(col(A2ATaskRecord.id) == gemini_task["id"])
        )
    ).scalar_one()
    assert (
        persisted_task.task_metadata is None
        or "telemetry" not in persisted_task.task_metadata
    )


async def test_a2a_cold_catalog_and_failed_skill_still_bill_and_emit_consistent_telemetry(
    client: AsyncClient,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "AI_GATEWAY_URL", "https://api.openai.com/v1")
    monkeypatch.setattr(settings, "AI_GATEWAY_API_KEY", "sk-test")
    monkeypatch.setattr(settings, "MODEL_EXTRACTION", "gpt-4o-mini")

    missing_circular_id = str(uuid4())
    _install_fake_gateway(
        monkeypatch,
        {
            "get_missing_usage": {
                "model": "gpt-4o-mini",
                "choices": [
                    {
                        "message": {
                            "tool_calls": [
                                {
                                    "function": {
                                        "name": "get_circular_usage",
                                        "arguments": json.dumps(
                                            {"circular_id": missing_circular_id}
                                        ),
                                    }
                                }
                            ]
                        }
                    }
                ],
                "usage": {
                    "prompt_tokens": 1000,
                    "completion_tokens": 250,
                    "total_tokens": 1250,
                },
            }
        },
        initial_mode="get_missing_usage",
    )

    # Clear in-memory catalog to verify cold-cache pricing refresh and single cost source
    clear_pricing_catalog()

    resp = await client.post(
        "/a2a",
        headers={
            "Authorization": "Bearer mock-token-u_cold_a2a|team_cold_a2a|org:admin",
            "A2A-Version": "1.0",
        },
        json=_rpc_send_message(
            parts=[{"text": f"Show usage for circular {missing_circular_id}"}]
        ),
    )
    assert resp.status_code == 200
    task = resp.json()["result"]["task"]
    assert task["status"]["state"] == "TASK_STATE_FAILED"

    tel = task["metadata"]["telemetry"]
    assert tel["total_tokens"] == 1250
    assert tel["estimated_cost_usd"] > 0

    billed_event = (
        await db_session.execute(
            select(A2AUsageEvent).where(col(A2AUsageEvent.team_id) == "team_cold_a2a")
        )
    ).scalar_one()
    assert float(billed_event.estimated_cost_usd) == tel["estimated_cost_usd"]


def test_a2a_gemini_thoughts_only_tokens_preserved() -> None:
    telemetry = _extract_gemini_telemetry(
        {
            "modelVersion": "gemini-2.5-flash",
            "usageMetadata": {
                "promptTokenCount": 400,
                "thoughtsTokenCount": 75,
                "totalTokenCount": 475,
            },
        },
        model_id="gemini-2.5-flash",
        duration_ms=12,
    )
    assert telemetry.input_tokens == 400
    assert telemetry.output_tokens == 75
    assert telemetry.total_tokens == 475


async def test_a2a_get_circular_usage_includes_agents_breakdown(
    client: AsyncClient,
    mock_s3: dict[str, AsyncMock],
    mock_github: dict[str, AsyncMock],
    mock_temporal: AsyncMock,
) -> None:
    admin_headers = {
        "Authorization": "Bearer mock-token-u_usage_a2a|team_usage_a2a|org:admin",
        "A2A-Version": "1.0",
    }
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
    repos_resp = await client.get(f"{API}/github/repositories", headers=admin_headers)
    assert repos_resp.status_code == 200
    repo_id = repos_resp.json()[0]["id"]

    upload_resp = await client.post(
        f"{API}/files/upload-url",
        headers=admin_headers,
        json={"filename": "rbi-circular.pdf", "mime_type": "application/pdf"},
    )
    assert upload_resp.status_code == 201
    file_id = upload_resp.json()["file_id"]

    create_resp = await client.post(
        f"{API}/circulars",
        headers=admin_headers,
        json={
            "title": "A2A Agent Usage Breakdown Test",
            "file_id": file_id,
            "repository_ids": [repo_id],
        },
    )
    assert create_resp.status_code == 201
    circular_id = create_resp.json()["id"]

    sandbox_jwt = create_sandbox_jwt(circular_id, "team_usage_a2a", ttl_seconds=3600)
    ingest_resp = await client.post(
        f"{API}/internal/sandboxes/{circular_id}/usage",
        headers={"Authorization": f"Bearer {sandbox_jwt}"},
        json={
            "events": [
                {
                    "idempotency_key": f"{circular_id}:interp:1",
                    "pipeline_phase": "initial_compliance",
                    "stage": "interpreter",
                    "model_id": "gpt-4o-mini",
                    "input_tokens": 700,
                    "output_tokens": 200,
                    "cached_input_tokens": 0,
                    "total_tokens": 900,
                },
                {
                    "idempotency_key": f"{circular_id}:mapper:1",
                    "pipeline_phase": "initial_compliance",
                    "stage": "policy_mapper",
                    "model_id": "gemini-2.5-flash",
                    "input_tokens": 500,
                    "output_tokens": 150,
                    "cached_input_tokens": 0,
                    "total_tokens": 650,
                },
            ]
        },
    )
    assert ingest_resp.status_code == 200

    a2a_resp = await client.post(
        "/a2a",
        headers=admin_headers,
        json=_rpc_send_message(
            parts=[
                {"data": {"skill": "get-circular-usage", "circular_id": circular_id}}
            ]
        ),
    )
    assert a2a_resp.status_code == 200
    body = a2a_resp.json()
    assert isinstance(
        body["result"]["task"]["metadata"]["telemetry"]["duration_ms"], (int, float)
    )
    usage_payload = _extract_artifact_data(body)["usage"]
    assert usage_payload["ai"]["total_tokens"] == 1550
    agents = usage_payload["agents"]
    assert [a["stage"] for a in agents] == ["interpreter", "policy_mapper"]
    assert agents[0]["input_tokens"] == 700
    assert agents[0]["output_tokens"] == 200
    assert agents[0]["total_tokens"] == 900
    assert agents[0]["calls"] == 1
    assert agents[0]["models_used"] == ["gpt-4o-mini"]
    assert float(agents[0]["estimated_cost_usd"]) > 0
    assert agents[1]["total_tokens"] == 650
    assert agents[1]["models_used"] == ["gemini-2.5-flash"]
