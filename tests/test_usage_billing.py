import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import httpx
import pytest
from httpx import AsyncClient
from sqlalchemy import update as sa_update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from app.api.rest import webhooks as webhooks_router
from app.core.config import settings
from app.core.security import create_sandbox_jwt
from app.infrastructure.providers import ec2 as ec2_provider
from app.infrastructure.providers import temporal as temporal_provider
from app.models.a2a import A2ATaskRecord
from app.models.circular import RegulatoryCircular
from app.models.sandbox import SandboxInstance
from app.models.team import Team
from app.models.usage import A2AUsageEvent, AiUsageEvent, SandboxComputeInterval
from app.workflows import activities as wf_activities
from app.workflows.contracts import ProvisionSandboxInput, UpdateCircularStatusInput
from tests import conftest as test_conftest
from tests.test_sandbox_temporal import _setup_repo_and_create_circular


async def test_ec2_compute_intervals_ebs_and_ai_usage_lifecycle(
    client: AsyncClient,
    db_session: AsyncSession,
    mock_s3: dict[str, AsyncMock],
    mock_github: dict[str, AsyncMock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        temporal_provider,
        "start_circular_workflow",
        AsyncMock(return_value="wf-usage-1"),
    )
    monkeypatch.setattr(
        wf_activities,
        "async_session_factory",
        test_conftest.test_async_session_factory,
    )
    monkeypatch.setattr(wf_activities.activity, "heartbeat", lambda *_args: None)

    admin_headers, _repo_id, circular_data = await _setup_repo_and_create_circular(
        client,
        user_id="user-bill-1",
        team_id="team-bill-1",
        title="Capital Adequacy Circular",
        filename="cap-req.pdf",
    )
    circular_id = str(circular_data["id"])
    circular_uuid = UUID(circular_id)

    # Verify SandboxInstance has no stopped_at field and starts at attempt 1
    sandbox_obj = (
        await db_session.execute(
            select(SandboxInstance).where(
                col(SandboxInstance.billing_circular_id) == circular_uuid
            )
        )
    ).scalar_one()
    assert not hasattr(sandbox_obj, "stopped_at")
    assert sandbox_obj.attempt_number == 1

    # Mock EC2 provider calls for provision -> running -> stop -> start -> terminate
    monkeypatch.setattr(
        ec2_provider,
        "provision_sandbox_instance",
        AsyncMock(
            return_value={
                "instance_id": "i-usage-001",
                "instance_type": "t3.medium",
                "ami_id": "ami-usage",
                "region": "ap-south-1",
                "ebs_volume_gb": 30,
                "ebs_volume_type": "gp3",
                "state": "pending",
            }
        ),
    )
    monkeypatch.setattr(
        ec2_provider, "describe_instance_state", AsyncMock(return_value="running")
    )
    monkeypatch.setattr(ec2_provider, "stop_instance", AsyncMock(return_value=None))
    monkeypatch.setattr(ec2_provider, "start_instance", AsyncMock(return_value=None))
    monkeypatch.setattr(
        ec2_provider, "terminate_instance", AsyncMock(return_value=None)
    )

    await wf_activities.provision_sandbox_ec2(
        ProvisionSandboxInput(
            circular_id=circular_id,
            team_id="team-bill-1",
            s3_object_key="circulars/team-bill-1/cap-req.pdf",
            sandbox_task_queue=f"sandbox-{circular_id}",
            instance_type="t3.medium",
        )
    )
    await wf_activities.wait_for_ec2_running("i-usage-001", circular_id)

    # Report AI usage while sandbox is active (including a duplicate key)
    sandbox_jwt = create_sandbox_jwt(circular_id, "team-bill-1", ttl_seconds=3600)
    ingest_resp = await client.post(
        f"/v1/internal/sandboxes/{circular_id}/usage",
        headers={"Authorization": f"Bearer {sandbox_jwt}"},
        json={
            "events": [
                {
                    "idempotency_key": f"{circular_id}:init:1",
                    "pipeline_phase": "initial_compliance",
                    "stage": "interpreter",
                    "model_id": "gpt-4.1-mini",
                    "input_tokens": 10000,
                    "output_tokens": 2000,
                    "cached_input_tokens": 2000,
                    "total_tokens": 12000,
                },
                {
                    "idempotency_key": f"{circular_id}:init:1",
                    "pipeline_phase": "initial_compliance",
                    "stage": "interpreter",
                    "model_id": "gpt-4.1-mini",
                    "input_tokens": 10000,
                    "output_tokens": 2000,
                    "cached_input_tokens": 2000,
                    "total_tokens": 12000,
                },
                {
                    "idempotency_key": f"{circular_id}:init:2",
                    "pipeline_phase": "initial_compliance",
                    "stage": "coding_goose",
                    "model_id": "anthropic/claude-sonnet-4",
                    "input_tokens": 50000,
                    "output_tokens": 10000,
                    "cached_input_tokens": 0,
                    "total_tokens": 60000,
                },
            ]
        },
    )
    assert ingest_resp.status_code == 200
    assert ingest_resp.json() == {
        "circular_id": circular_id,
        "recorded_count": 2,
        "duplicate_count": 1,
    }

    # Repeat same key in a second request -> idempotent duplicate_count=1
    repeat_resp = await client.post(
        f"/v1/internal/sandboxes/{circular_id}/usage",
        headers={"Authorization": f"Bearer {sandbox_jwt}"},
        json={
            "events": [
                {
                    "idempotency_key": f"{circular_id}:init:1",
                    "pipeline_phase": "initial_compliance",
                    "stage": "interpreter",
                    "model_id": "gpt-4.1-mini",
                    "input_tokens": 10000,
                    "output_tokens": 2000,
                    "cached_input_tokens": 2000,
                    "total_tokens": 12000,
                }
            ]
        },
    )
    assert repeat_resp.status_code == 200
    assert repeat_resp.json()["recorded_count"] == 0
    assert repeat_resp.json()["duplicate_count"] == 1

    # Simulate 30m running before PR wait stop, 2h stopped, 15m feedback run, then terminate
    t0 = datetime.now(UTC) - timedelta(hours=3)
    t1 = t0 + timedelta(minutes=30)
    t2 = t1 + timedelta(hours=2)
    t3 = t2 + timedelta(minutes=15)

    await db_session.execute(
        sa_update(SandboxInstance)
        .where(col(SandboxInstance.billing_circular_id) == circular_uuid)
        .values(provisioned_at=t0)
    )
    await db_session.execute(
        sa_update(SandboxComputeInterval)
        .where(col(SandboxComputeInterval.billing_circular_id) == circular_uuid)
        .values(started_at=t0)
    )
    await db_session.commit()

    await wf_activities.stop_sandbox_ec2("i-usage-001", circular_id)
    # Adjust interval #1 end time to t1 and recompute via start -> terminate
    iv1 = (
        await db_session.execute(
            select(SandboxComputeInterval).where(
                col(SandboxComputeInterval.billing_circular_id) == circular_uuid
            )
        )
    ).scalar_one()
    iv1.ended_at = t1
    iv1.duration_seconds = 1800
    iv1.billable_seconds = 1800
    iv1.estimated_cost_usd = (Decimal("0.5") * iv1.hourly_rate_usd).quantize(
        Decimal("0.000001")
    )
    db_session.add(iv1)
    await db_session.commit()

    # Resume for PR feedback (interval #2)
    monkeypatch.setattr(
        ec2_provider, "describe_instance_state", AsyncMock(return_value="stopped")
    )
    # Note: after start_instances, _wait_until_running polls describe_instance_state until "running"
    state_seq = iter(["stopped", "running"])
    monkeypatch.setattr(
        ec2_provider,
        "describe_instance_state",
        AsyncMock(side_effect=lambda _id: next(state_seq)),
    )
    await wf_activities.start_sandbox_ec2("i-usage-001", circular_id)

    iv2 = (
        await db_session.execute(
            select(SandboxComputeInterval).where(
                col(SandboxComputeInterval.billing_circular_id) == circular_uuid,
                col(SandboxComputeInterval.ended_at).is_(None),
            )
        )
    ).scalar_one()
    iv2.started_at = t2
    db_session.add(iv2)
    await db_session.commit()

    # Terminate sandbox (closes interval #2 and computes EBS over t0 -> terminated_at)
    await wf_activities.terminate_sandbox_ec2("i-usage-001", circular_id)
    await db_session.refresh(iv2)
    assert iv2.ended_at is not None

    usage_resp = await client.get(
        f"/v1/circulars/{circular_id}/usage",
        headers=admin_headers,
    )
    assert usage_resp.status_code == 200
    usage = usage_resp.json()
    assert usage["circular_id"] == circular_id
    assert usage["circular_deleted"] is False
    assert usage["circular_title"] == "Capital Adequacy Circular"
    assert "intervals" not in usage["ec2"]
    assert "sandboxes" not in usage["ec2"]
    assert "by_stage" not in usage["ai"]
    assert "by_model" not in usage["ai"]
    assert len(usage["agents"]) == 2
    agents_by_stage = {agent["stage"]: agent for agent in usage["agents"]}
    assert agents_by_stage["interpreter"]["calls"] == 1
    assert agents_by_stage["interpreter"]["total_tokens"] == 12000
    assert agents_by_stage["interpreter"]["models_used"] == ["gpt-4.1-mini"]
    assert Decimal(agents_by_stage["interpreter"]["estimated_cost_usd"]) > Decimal(0)
    assert agents_by_stage["coding_goose"]["calls"] == 1
    assert agents_by_stage["coding_goose"]["total_tokens"] == 60000
    assert agents_by_stage["coding_goose"]["models_used"] == [
        "anthropic/claude-sonnet-4"
    ]
    assert Decimal(agents_by_stage["coding_goose"]["estimated_cost_usd"]) > Decimal(0)
    assert Decimal(usage["ec2"]["compute_cost_usd"]) > Decimal(0)
    assert Decimal(usage["ec2"]["ebs_cost_usd"]) > Decimal(0)
    assert usage["ai"]["total_calls"] == 2
    assert usage["ai"]["total_tokens"] == 72000
    assert Decimal(usage["ai"]["total_ai_cost_usd"]) > Decimal(0)
    assert Decimal(usage["total_cost_usd"]) == (
        Decimal(usage["ec2"]["total_ec2_cost_usd"])
        + Decimal(usage["ai"]["total_ai_cost_usd"])
    )
    assert Decimal(usage["outstanding_cost_usd"]) == Decimal(usage["total_cost_usd"])

    # Terminated sandbox cannot ingest further AI usage
    post_term_ingest = await client.post(
        f"/v1/internal/sandboxes/{circular_id}/usage",
        headers={"Authorization": f"Bearer {sandbox_jwt}"},
        json={"events": []},
    )
    assert post_term_ingest.status_code == 403
    assert t3 > t2


async def test_circular_delete_retains_bills_and_team_delete_blocks_until_settled(
    client: AsyncClient,
    db_session: AsyncSession,
    mock_s3: dict[str, AsyncMock],
    mock_github: dict[str, AsyncMock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        temporal_provider,
        "start_circular_workflow",
        AsyncMock(return_value="wf-retain-1"),
    )
    monkeypatch.setattr(
        temporal_provider,
        "signal_terminate_sandbox",
        AsyncMock(return_value=None),
    )
    monkeypatch.setattr(
        wf_activities,
        "async_session_factory",
        test_conftest.test_async_session_factory,
    )
    monkeypatch.setattr(wf_activities.activity, "heartbeat", lambda *_args: None)
    monkeypatch.setattr(
        ec2_provider,
        "provision_sandbox_instance",
        AsyncMock(
            return_value={
                "instance_id": "i-retain-001",
                "instance_type": "t3.small",
                "ami_id": "ami-retain",
                "region": "ap-south-1",
                "ebs_volume_gb": 30,
                "ebs_volume_type": "gp3",
                "state": "pending",
            }
        ),
    )
    monkeypatch.setattr(
        ec2_provider, "describe_instance_state", AsyncMock(return_value="running")
    )
    monkeypatch.setattr(
        ec2_provider, "terminate_instance", AsyncMock(return_value=None)
    )

    admin_headers, _repo_id, circular_data = await _setup_repo_and_create_circular(
        client,
        user_id="user-retain",
        team_id="team-retain",
        title="KYC Retention Circular",
        filename="kyc-retain.pdf",
    )
    circular_id = str(circular_data["id"])
    circular_uuid = UUID(circular_id)

    await wf_activities.provision_sandbox_ec2(
        ProvisionSandboxInput(
            circular_id=circular_id,
            team_id="team-retain",
            s3_object_key="circulars/team-retain/kyc-retain.pdf",
            sandbox_task_queue=f"sandbox-{circular_id}",
            instance_type="t3.small",
        )
    )
    await wf_activities.wait_for_ec2_running("i-retain-001", circular_id)

    sandbox_jwt = create_sandbox_jwt(circular_id, "team-retain", ttl_seconds=3600)
    ingest_resp = await client.post(
        f"/v1/internal/sandboxes/{circular_id}/usage",
        headers={"Authorization": f"Bearer {sandbox_jwt}"},
        json={
            "events": [
                {
                    "idempotency_key": f"{circular_id}:interp:1",
                    "pipeline_phase": "initial_compliance",
                    "stage": "interpreter",
                    "model_id": "gpt-4.1",
                    "input_tokens": 20000,
                    "output_tokens": 5000,
                    "cached_input_tokens": 0,
                    "total_tokens": 25000,
                }
            ]
        },
    )
    assert ingest_resp.status_code == 200

    await wf_activities.terminate_sandbox_ec2("i-retain-001", circular_id)

    # Delete the circular
    del_resp = await client.delete(
        f"/v1/circulars/{circular_id}",
        headers=admin_headers,
    )
    assert del_resp.status_code == 204

    # Circular itself is gone
    get_circ = await client.get(
        f"/v1/circulars/{circular_id}",
        headers=admin_headers,
    )
    assert get_circ.status_code == 404

    # Billing data is retained!
    retained_usage_resp = await client.get(
        f"/v1/circulars/{circular_id}/usage",
        headers=admin_headers,
    )
    assert retained_usage_resp.status_code == 200
    retained = retained_usage_resp.json()
    assert retained["circular_deleted"] is True
    assert retained["circular_title"] == "KYC Retention Circular"
    assert Decimal(retained["outstanding_cost_usd"]) > Decimal(0)

    summary_resp = await client.get("/v1/usage/summary", headers=admin_headers)
    assert summary_resp.status_code == 200
    summary = summary_resp.json()
    assert summary["has_outstanding_bills"] is True
    assert len(summary["circulars"]) == 1
    assert summary["circulars"][0]["circular_deleted"] is True

    # Clerk organization.deleted webhook MUST refuse while outstanding bills exist
    monkeypatch.setattr(
        webhooks_router,
        "verify_clerk_webhook",
        lambda body, _headers: json.loads(body),
    )
    blocked_del = await client.post(
        "/v1/webhooks/clerk",
        json={"type": "organization.deleted", "data": {"id": "team-retain"}},
    )
    assert blocked_del.status_code == 409
    assert blocked_del.json()["error"]["code"] == "outstanding_bills_exist"

    # Team and billing records must still exist
    assert (
        await db_session.execute(select(Team).where(col(Team.id) == "team-retain"))
    ).scalar_one_or_none() is not None
    assert (
        await db_session.execute(
            select(AiUsageEvent).where(
                col(AiUsageEvent.billing_circular_id) == circular_uuid
            )
        )
    ).scalar_one_or_none() is not None

    # Non-admin cannot settle team bills
    analyst_headers = {
        "Authorization": "Bearer mock-token-user-analyst|team-retain|org:analyst"
    }
    forbidden_settle = await client.post("/v1/usage/settle", headers=analyst_headers)
    assert forbidden_settle.status_code == 403

    # Admin settles bills
    settle_resp = await client.post("/v1/usage/settle", headers=admin_headers)
    assert settle_resp.status_code == 200
    settle_body = settle_resp.json()
    assert Decimal(settle_body["settled_amount_usd"]) > Decimal(0)
    assert Decimal(settle_body["remaining_outstanding_cost_usd"]) == Decimal(0)

    # Now organization.deleted succeeds and cascades deletion of all team billing rows
    allowed_del = await client.post(
        "/v1/webhooks/clerk",
        json={"type": "organization.deleted", "data": {"id": "team-retain"}},
    )
    assert allowed_del.status_code == 200

    assert (
        await db_session.execute(select(Team).where(col(Team.id) == "team-retain"))
    ).scalar_one_or_none() is None
    assert (
        await db_session.execute(
            select(SandboxInstance).where(col(SandboxInstance.team_id) == "team-retain")
        )
    ).scalars().all() == []
    assert (
        await db_session.execute(
            select(SandboxComputeInterval).where(
                col(SandboxComputeInterval.team_id) == "team-retain"
            )
        )
    ).scalars().all() == []
    assert (
        await db_session.execute(
            select(AiUsageEvent).where(col(AiUsageEvent.team_id) == "team-retain")
        )
    ).scalars().all() == []
    assert (
        await db_session.execute(
            select(RegulatoryCircular).where(
                col(RegulatoryCircular.team_id) == "team-retain"
            )
        )
    ).scalars().all() == []


async def test_failed_provisioned_sandbox_not_settled_before_termination_and_stop_preserves_failed(
    client: AsyncClient,
    db_session: AsyncSession,
    mock_s3: dict[str, AsyncMock],
    mock_github: dict[str, AsyncMock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        temporal_provider,
        "start_circular_workflow",
        AsyncMock(return_value="wf-fail-ebs"),
    )
    monkeypatch.setattr(
        wf_activities,
        "async_session_factory",
        test_conftest.test_async_session_factory,
    )
    monkeypatch.setattr(wf_activities.activity, "heartbeat", lambda *_args: None)
    monkeypatch.setattr(
        ec2_provider,
        "provision_sandbox_instance",
        AsyncMock(
            return_value={
                "instance_id": "i-fail-ebs-001",
                "instance_type": "t3.medium",
                "ami_id": "ami-fail",
                "region": "ap-south-1",
                "ebs_volume_gb": 30,
                "ebs_volume_type": "gp3",
                "state": "pending",
            }
        ),
    )
    monkeypatch.setattr(
        ec2_provider, "describe_instance_state", AsyncMock(return_value="running")
    )
    monkeypatch.setattr(ec2_provider, "stop_instance", AsyncMock(return_value=None))
    monkeypatch.setattr(
        ec2_provider, "terminate_instance", AsyncMock(return_value=None)
    )

    admin_headers, _repo_id, circular_data = await _setup_repo_and_create_circular(
        client,
        user_id="user-fail-ebs",
        team_id="team-fail-ebs",
        title="Failed Provisioned EBS Circular",
        filename="fail-ebs.pdf",
    )
    circular_id = str(circular_data["id"])
    circular_uuid = UUID(circular_id)

    await wf_activities.provision_sandbox_ec2(
        ProvisionSandboxInput(
            circular_id=circular_id,
            team_id="team-fail-ebs",
            s3_object_key="circulars/team-fail-ebs/fail-ebs.pdf",
            sandbox_task_queue=f"sandbox-{circular_id}",
            instance_type="t3.medium",
        )
    )
    await wf_activities.wait_for_ec2_running("i-fail-ebs-001", circular_id)

    # Mark circular + sandbox failed (closes compute interval, leaves EBS still accruing)
    await wf_activities.update_circular_status(
        UpdateCircularStatusInput(
            circular_id=circular_id,
            status="failed",
            error_message="Verification failed",
        )
    )
    # Retention stop must preserve FAILED status
    await wf_activities.stop_sandbox_ec2("i-fail-ebs-001", circular_id)
    sb = (
        await db_session.execute(
            select(SandboxInstance).where(
                col(SandboxInstance.billing_circular_id) == circular_uuid
            )
        )
    ).scalar_one()
    assert sb.status == "failed"

    # Settling while FAILED sandbox is not yet terminated must NOT settle the unfinalized sandbox EBS
    settle_pre = await client.post("/v1/usage/settle", headers=admin_headers)
    assert settle_pre.status_code == 200
    assert settle_pre.json()["settled_sandboxes"] == 0

    summary_pre = await client.get("/v1/usage/summary", headers=admin_headers)
    assert summary_pre.status_code == 200
    assert summary_pre.json()["has_outstanding_bills"] is True

    # Once terminated, EBS is finalized and can be settled
    await wf_activities.terminate_sandbox_ec2("i-fail-ebs-001", circular_id)
    settle_post = await client.post("/v1/usage/settle", headers=admin_headers)
    assert settle_post.status_code == 200
    assert settle_post.json()["settled_sandboxes"] == 1
    assert Decimal(settle_post.json()["remaining_outstanding_cost_usd"]) == Decimal(0)


async def test_a2a_usage_events_added_to_team_summary_and_settled(
    client: AsyncClient,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "AI_GATEWAY_URL", "https://api.openai.com/v1")
    monkeypatch.setattr(settings, "AI_GATEWAY_API_KEY", "sk-test")
    monkeypatch.setattr(settings, "MODEL_EXTRACTION", "gpt-4o-mini")

    class FakeA2AGatewayClient:
        def __init__(self, **_kwargs: Any) -> None:
            pass

        async def __aenter__(self) -> "FakeA2AGatewayClient":
            return self

        async def __aexit__(self, *_args: Any) -> None:
            pass

        async def post(self, _url: str, **_kwargs: Any) -> MagicMock:
            resp = MagicMock()
            resp.raise_for_status = MagicMock()
            resp.json.return_value = {
                "model": "gpt-4o-mini",
                "choices": [
                    {
                        "message": {
                            "tool_calls": [
                                {
                                    "function": {
                                        "name": "list_circulars",
                                        "arguments": "{}",
                                    }
                                }
                            ]
                        }
                    }
                ],
                "usage": {
                    "prompt_tokens": 2000,
                    "completion_tokens": 500,
                    "total_tokens": 2500,
                },
            }
            return resp

    monkeypatch.setattr(httpx, "AsyncClient", FakeA2AGatewayClient)

    admin_headers = {
        "Authorization": "Bearer mock-token-u_a2a_bill|team_a2a_bill|org:admin",
        "A2A-Version": "1.0",
    }
    a2a_resp = await client.post(
        "/a2a",
        headers=admin_headers,
        json={
            "jsonrpc": "2.0",
            "id": "a2a-bill-1",
            "method": "SendMessage",
            "params": {
                "message": {
                    "messageId": "msg-a2a-bill-1",
                    "role": "ROLE_USER",
                    "parts": [{"text": "List our circulars"}],
                }
            },
        },
    )
    assert a2a_resp.status_code == 200
    task = a2a_resp.json()["result"]["task"]
    assert task["status"]["state"] == "TASK_STATE_COMPLETED"
    assert task["metadata"]["telemetry"]["total_tokens"] == 2500
    expected_cost = Decimal(str(task["metadata"]["telemetry"]["estimated_cost_usd"]))
    assert expected_cost > Decimal(0)

    # Task DB row does NOT persist telemetry, while a2a_usage_events DOES persist billing
    task_row = (
        await db_session.execute(
            select(A2ATaskRecord).where(col(A2ATaskRecord.id) == task["id"])
        )
    ).scalar_one()
    assert task_row.task_metadata is None or "telemetry" not in task_row.task_metadata

    a2a_event = (
        await db_session.execute(
            select(A2AUsageEvent).where(col(A2AUsageEvent.team_id) == "team_a2a_bill")
        )
    ).scalar_one()
    assert a2a_event.user_id == "u_a2a_bill"
    assert a2a_event.task_id == task["id"]
    assert a2a_event.model_id == "gpt-4o-mini"
    assert a2a_event.total_tokens == 2500
    assert a2a_event.estimated_cost_usd == expected_cost

    # Team usage summary aggregates A2A usage alongside circular usage
    summary_resp = await client.get("/v1/usage/summary", headers=admin_headers)
    assert summary_resp.status_code == 200
    summary = summary_resp.json()
    assert Decimal(summary["a2a_ai_cost_usd"]) == expected_cost
    assert summary["a2a_tokens"] == 2500
    assert Decimal(summary["ai_cost_usd"]) == expected_cost
    assert summary["total_tokens"] == 2500
    assert Decimal(summary["total_cost_usd"]) == expected_cost
    assert Decimal(summary["outstanding_cost_usd"]) == expected_cost
    assert summary["has_outstanding_bills"] is True

    # Team deletion must be blocked while A2A usage is unsettled
    monkeypatch.setattr(
        webhooks_router,
        "verify_clerk_webhook",
        lambda body, _headers: json.loads(body),
    )
    blocked_del = await client.post(
        "/v1/webhooks/clerk",
        json={"type": "organization.deleted", "data": {"id": "team_a2a_bill"}},
    )
    assert blocked_del.status_code == 409
    assert blocked_del.json()["error"]["code"] == "outstanding_bills_exist"

    # Admin settles team bills -> settles A2AUsageEvent
    settle_resp = await client.post("/v1/usage/settle", headers=admin_headers)
    assert settle_resp.status_code == 200
    settle_body = settle_resp.json()
    assert settle_body["settled_ai_events"] == 1
    assert settle_body["settled_a2a_events"] == 1
    assert Decimal(settle_body["settled_amount_usd"]) == expected_cost
    assert Decimal(settle_body["remaining_outstanding_cost_usd"]) == Decimal(0)

    # Now organization.deleted succeeds and cleans up a2a_usage_events
    allowed_del = await client.post(
        "/v1/webhooks/clerk",
        json={"type": "organization.deleted", "data": {"id": "team_a2a_bill"}},
    )
    assert allowed_del.status_code == 200
    assert (
        await db_session.execute(
            select(A2AUsageEvent).where(col(A2AUsageEvent.team_id) == "team_a2a_bill")
        )
    ).scalars().all() == []
