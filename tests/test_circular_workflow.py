import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

import pytest
from temporalio import activity
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from app.workflows.circular_workflow import CircularImplementationWorkflow
from app.workflows.contracts import (
    ApplyPrFeedbackInput,
    CircularWorkflowInput,
    PrClosedSignal,
    ProvisionSandboxInput,
    ProvisionSandboxResult,
    PrReviewFeedbackSignal,
    PullRequestResult,
    RecordCircularPullRequestsInput,
    RepoPrStatus,
    RunCompliancePipelineInput,
    TargetRepositorySpec,
    UpdateCircularStatusInput,
)


@dataclass
class _WorkflowHarness:
    events: list[str] = field(default_factory=list)
    status_updates: list[str] = field(default_factory=list)
    status_payloads: list[UpdateCircularStatusInput] = field(default_factory=list)
    recorded_prs: list[PullRequestResult] = field(default_factory=list)
    pipeline_inputs: list[RunCompliancePipelineInput] = field(default_factory=list)
    applied_feedback: list[ApplyPrFeedbackInput] = field(default_factory=list)
    feedback_attempts: int = 0
    feedback_started_event: asyncio.Event = field(default_factory=asyncio.Event)
    feedback_cancelled: int = 0
    stopped_event: asyncio.Event = field(default_factory=asyncio.Event)
    terminated_event: asyncio.Event = field(default_factory=asyncio.Event)
    terminate_calls: int = 0


async def _wait_until(
    predicate: Callable[[], Awaitable[bool]], *, attempts: int = 30
) -> None:
    for _ in range(attempts):
        if await predicate():
            return
        await asyncio.sleep(0.05)
    raise AssertionError("Condition was not satisfied within timeout.")


@asynccontextmanager
async def _run_with_workers(
    wf_input: CircularWorkflowInput,
    pr_results: list[PullRequestResult],
    *,
    workflow_id: str,
    fail_feedback: bool = False,
    block_feedback: bool = False,
    pipeline_error: Exception | None = None,
    wait_for_stop: bool = True,
) -> AsyncGenerator[tuple[WorkflowEnvironment, Any, _WorkflowHarness]]:
    """Starts a time-skipping Temporal env, workers, and CircularImplementationWorkflow."""
    harness = _WorkflowHarness()

    @activity.defn(name="update_circular_status")
    async def mock_update_circular_status(payload: UpdateCircularStatusInput) -> None:
        harness.events.append(f"status:{payload.status}")
        harness.status_updates.append(payload.status)
        harness.status_payloads.append(payload)

    @activity.defn(name="provision_sandbox_ec2")
    async def mock_provision_sandbox_ec2(
        payload: ProvisionSandboxInput,
    ) -> ProvisionSandboxResult:
        harness.events.append("provision")
        return ProvisionSandboxResult(
            instance_id="i-test123",
            instance_type=payload.instance_type,
            ami_id="ami-test",
            region="us-east-1",
        )

    @activity.defn(name="wait_for_ec2_running")
    async def mock_wait_for_ec2_running(instance_id: str, circular_id: str) -> str:
        harness.events.append("wait_running")
        return "running"

    @activity.defn(name="run_compliance_pipeline")
    async def mock_run_compliance_pipeline(
        payload: RunCompliancePipelineInput,
    ) -> list[PullRequestResult]:
        harness.pipeline_inputs.append(payload)
        if pipeline_error is not None:
            harness.events.append("pipeline_fail")
            raise pipeline_error
        harness.events.append("pipeline")
        return pr_results

    @activity.defn(name="record_circular_pull_requests")
    async def mock_record_circular_pull_requests(
        payload: RecordCircularPullRequestsInput,
    ) -> None:
        harness.events.append("record_prs")
        harness.recorded_prs.extend(payload.pull_requests)

    @activity.defn(name="stop_sandbox_ec2")
    async def mock_stop_sandbox_ec2(instance_id: str, circular_id: str) -> None:
        harness.events.append("stop_ec2")
        harness.stopped_event.set()

    @activity.defn(name="start_sandbox_ec2")
    async def mock_start_sandbox_ec2(instance_id: str, circular_id: str) -> None:
        harness.events.append("start_ec2")

    @activity.defn(name="apply_pr_feedback")
    async def mock_apply_pr_feedback(payload: ApplyPrFeedbackInput) -> None:
        harness.feedback_attempts += 1
        harness.feedback_started_event.set()
        harness.events.append(
            f"feedback:{payload.repository_full_name}#{payload.pr_number}"
        )
        if block_feedback:
            try:
                while True:
                    activity.heartbeat("working")
                    await asyncio.sleep(0.05)
            except asyncio.CancelledError:
                harness.feedback_cancelled += 1
                raise
        if fail_feedback:
            raise RuntimeError("Verification failed after applying PR feedback")
        harness.applied_feedback.append(payload)

    @activity.defn(name="terminate_sandbox_ec2")
    async def mock_terminate_sandbox_ec2(instance_id: str, circular_id: str) -> None:
        harness.events.append("terminate_ec2")
        harness.terminate_calls += 1
        harness.terminated_event.set()

    control_activities: list[Callable[..., Any]] = [
        mock_update_circular_status,
        mock_provision_sandbox_ec2,
        mock_wait_for_ec2_running,
        mock_record_circular_pull_requests,
        mock_stop_sandbox_ec2,
        mock_start_sandbox_ec2,
        mock_terminate_sandbox_ec2,
    ]
    sandbox_activities: list[Callable[..., Any]] = [
        mock_run_compliance_pipeline,
        mock_apply_pr_feedback,
    ]

    async with (
        await WorkflowEnvironment.start_time_skipping() as env,
        Worker(
            env.client,
            task_queue="control-queue",
            workflows=[CircularImplementationWorkflow],
            activities=control_activities,
        ),
        Worker(
            env.client,
            task_queue=wf_input.sandbox_task_queue,
            activities=sandbox_activities,
            max_heartbeat_throttle_interval=timedelta(seconds=0.05),
        ),
    ):
        handle = await env.client.start_workflow(
            CircularImplementationWorkflow.run,
            wf_input,
            id=workflow_id,
            task_queue="control-queue",
        )
        if wait_for_stop:
            await asyncio.wait_for(harness.stopped_event.wait(), timeout=10)
        yield env, handle, harness


def _two_repo_workflow_input(
    *, circular_id: str, pr_review_timeout_days: int = 14
) -> tuple[CircularWorkflowInput, list[PullRequestResult]]:
    repos = [
        TargetRepositorySpec(
            repository_id="11111111-1111-1111-1111-111111111111",
            github_repo_id=1001,
            full_name="org/repo-a",
            default_branch="main",
            github_installation_id=1,
        ),
        TargetRepositorySpec(
            repository_id="22222222-2222-2222-2222-222222222222",
            github_repo_id=1002,
            full_name="org/repo-b",
            default_branch="main",
            github_installation_id=1,
        ),
    ]
    pr_results = [
        PullRequestResult(
            repository_id="11111111-1111-1111-1111-111111111111",
            branch_name="circulex/rbi-limit-update-a1b2c3d4",
            pr_number=10,
            pr_url="https://github.com/org/repo-a/pull/10",
        ),
        PullRequestResult(
            repository_id="22222222-2222-2222-2222-222222222222",
            branch_name="circulex/rbi-limit-update-a1b2c3d4",
            pr_number=20,
            pr_url="https://github.com/org/repo-b/pull/20",
        ),
    ]
    wf_input = CircularWorkflowInput(
        circular_id=circular_id,
        team_id="team-1",
        s3_object_key="circulars/team-1/c.pdf",
        sandbox_task_queue=f"sandbox-{circular_id}",
        repositories=repos,
        circular_title="RBI Limit Update",
        regulator="RBI",
        reference_number="RBI/2026/01",
        stop_on_pr_wait=True,
        pr_review_timeout_days=pr_review_timeout_days,
    )
    return wf_input, pr_results


async def test_workflow_waits_for_all_repos_before_terminating_ec2() -> None:
    wf_input, pr_results = _two_repo_workflow_input(circular_id="circ-multi-1")
    async with _run_with_workers(wf_input, pr_results, workflow_id="wf-multi-1") as (
        _env,
        handle,
        harness,
    ):
        open_repos = await handle.query(
            CircularImplementationWorkflow.open_pr_repositories
        )
        assert open_repos == ["org/repo-a", "org/repo-b"]

        await handle.signal(
            CircularImplementationWorkflow.pr_closed,
            PrClosedSignal(
                repository_full_name="org/repo-a", pr_number=10, merged=True
            ),
        )

        async def _first_pr_closed() -> bool:
            return await handle.query(
                CircularImplementationWorkflow.open_pr_repositories
            ) == ["org/repo-b"]

        await _wait_until(_first_pr_closed)
        assert harness.terminate_calls == 0
        pr_states = await handle.query(CircularImplementationWorkflow.pr_states)
        assert pr_states["org/repo-a"].status == RepoPrStatus.MERGED
        assert pr_states["org/repo-b"].status == RepoPrStatus.OPEN

        await handle.signal(
            CircularImplementationWorkflow.pr_review_feedback,
            PrReviewFeedbackSignal(
                repository_full_name="org/repo-b",
                pr_number=20,
                reviewer="reviewer-1",
                state="changes_requested",
                body="Update timeout constant.",
            ),
        )
        await handle.signal(
            CircularImplementationWorkflow.pr_closed,
            PrClosedSignal(
                repository_full_name="org/repo-b", pr_number=20, merged=True
            ),
        )
        result = await handle.result()
        assert result == "merged"
        assert harness.terminate_calls == 1
        assert "partially_merged" in harness.status_updates
        assert harness.status_updates[-1] == "merged"


@pytest.mark.parametrize(
    ("second_merged", "expected_final"),
    [
        (False, "partially_merged"),
        (None, "closed"),
    ],
)
async def test_workflow_partial_merge_and_all_closed_unmerged_statuses(
    second_merged: bool | None,
    expected_final: str,
) -> None:
    first_merged = second_merged is not None
    wf_input, pr_results = _two_repo_workflow_input(
        circular_id=f"circ-close-{expected_final}"
    )
    async with _run_with_workers(
        wf_input, pr_results, workflow_id=f"wf-{expected_final}"
    ) as (_env, handle, harness):
        await handle.signal(
            CircularImplementationWorkflow.pr_closed,
            PrClosedSignal(
                repository_full_name="org/repo-a",
                pr_number=10,
                merged=first_merged,
            ),
        )
        await handle.signal(
            CircularImplementationWorkflow.pr_closed,
            PrClosedSignal(
                repository_full_name="org/repo-b",
                pr_number=20,
                merged=bool(second_merged),
            ),
        )
        result = await handle.result()
        assert result == expected_final
        assert harness.terminate_calls == 1
        assert harness.status_updates[-1] == expected_final


async def test_workflow_review_timeout_sets_timed_out_and_terminates_ec2() -> None:
    wf_input, pr_results = _two_repo_workflow_input(
        circular_id="circ-timeout", pr_review_timeout_days=1
    )
    async with _run_with_workers(wf_input, pr_results, workflow_id="wf-timeout") as (
        env,
        handle,
        harness,
    ):
        await env.sleep(timedelta(days=1, minutes=5))
        result = await handle.result()
        assert result == "timed_out"
        assert harness.terminate_calls == 1
        assert harness.status_updates[-1] == "timed_out"


async def test_workflow_terminate_sandbox_preserves_partial_or_open_status() -> None:
    wf_input, pr_results = _two_repo_workflow_input(circular_id="circ-term")
    async with _run_with_workers(wf_input, pr_results, workflow_id="wf-term") as (
        _env,
        handle,
        harness,
    ):
        await handle.signal(
            CircularImplementationWorkflow.pr_closed,
            PrClosedSignal(
                repository_full_name="org/repo-a", pr_number=10, merged=True
            ),
        )
        await handle.signal(CircularImplementationWorkflow.terminate_sandbox)
        result = await handle.result()
        assert result == "partially_merged"
        assert harness.terminate_calls == 1


async def test_workflow_skips_closed_pr_feedback_and_avoids_stop_start_thrashing() -> (
    None
):
    wf_input, pr_results = _two_repo_workflow_input(circular_id="circ-fb")
    async with _run_with_workers(wf_input, pr_results, workflow_id="wf-fb") as (
        _env,
        handle,
        harness,
    ):
        await handle.signal(
            CircularImplementationWorkflow.pr_closed,
            PrClosedSignal(
                repository_full_name="org/repo-a", pr_number=10, merged=True
            ),
        )
        await handle.signal(
            CircularImplementationWorkflow.pr_review_feedback,
            PrReviewFeedbackSignal(
                repository_full_name="org/repo-a",
                pr_number=10,
                reviewer="rev",
                state="commented",
                body="Late comment on closed PR",
            ),
        )
        await handle.signal(
            CircularImplementationWorkflow.pr_review_feedback,
            PrReviewFeedbackSignal(
                repository_full_name="org/repo-b",
                pr_number=20,
                reviewer="rev",
                state="changes_requested",
                body="First fix",
            ),
        )
        await handle.signal(
            CircularImplementationWorkflow.pr_review_feedback,
            PrReviewFeedbackSignal(
                repository_full_name="org/repo-b",
                pr_number=20,
                reviewer="rev",
                state="changes_requested",
                body="Second fix",
            ),
        )

        async def _both_applied() -> bool:
            return len(harness.applied_feedback) == 2

        await _wait_until(_both_applied)
        assert [f.feedback for f in harness.applied_feedback] == [
            "First fix",
            "Second fix",
        ]
        assert all(
            f.branch_name == "circulex/rbi-limit-update-a1b2c3d4"
            for f in harness.applied_feedback
        )
        assert harness.pipeline_inputs[0].circular_title == "RBI Limit Update"
        assert harness.pipeline_inputs[0].regulator == "RBI"
        assert harness.pipeline_inputs[0].reference_number == "RBI/2026/01"
        # EC2 should start once for the batch of 2 feedbacks without stopping in between
        assert harness.events.count("start_ec2") == 1

        await handle.signal(
            CircularImplementationWorkflow.pr_closed,
            PrClosedSignal(
                repository_full_name="org/repo-b", pr_number=20, merged=True
            ),
        )
        assert await handle.result() == "merged"


async def test_workflow_apply_pr_feedback_respects_retry_limit() -> None:
    wf_input, pr_results = _two_repo_workflow_input(circular_id="circ-fb-retry")
    async with _run_with_workers(
        wf_input,
        pr_results,
        workflow_id="wf-fb-retry",
        fail_feedback=True,
    ) as (_env, handle, harness):
        await handle.signal(
            CircularImplementationWorkflow.pr_review_feedback,
            PrReviewFeedbackSignal(
                repository_full_name="org/repo-a",
                pr_number=10,
                reviewer="rev",
                state="changes_requested",
                body="Make the tests more robust",
            ),
        )

        async def _feedback_error_recorded() -> bool:
            return any(
                p.error_code == "pr_feedback_failed" for p in harness.status_payloads
            )

        await _wait_until(_feedback_error_recorded)
        assert harness.feedback_attempts == 2
        assert harness.terminate_calls == 0
        error_payload = next(
            p for p in harness.status_payloads if p.error_code == "pr_feedback_failed"
        )
        assert error_payload.status == "pr_open"
        assert error_payload.error_message is not None
        assert "org/repo-a" in error_payload.error_message
        assert len(error_payload.repo_errors) == 1
        assert (
            error_payload.repo_errors[0].repository_id
            == "11111111-1111-1111-1111-111111111111"
        )

        # Open PRs remain active and can still be merged to complete the workflow cleanly
        await handle.signal(
            CircularImplementationWorkflow.pr_closed,
            PrClosedSignal(
                repository_full_name="org/repo-a", pr_number=10, merged=True
            ),
        )
        await handle.signal(
            CircularImplementationWorkflow.pr_closed,
            PrClosedSignal(
                repository_full_name="org/repo-b", pr_number=20, merged=True
            ),
        )
        assert await handle.result() == "merged"
        assert harness.terminate_calls == 1
        assert harness.status_updates[-1] == "merged"
        assert harness.status_payloads[-1].clear_error is True


async def test_workflow_cancels_in_flight_apply_pr_feedback_when_pr_closes() -> None:
    wf_input, pr_results = _two_repo_workflow_input(circular_id="circ-fb-cancel")
    async with _run_with_workers(
        wf_input,
        pr_results,
        workflow_id="wf-fb-cancel",
        block_feedback=True,
    ) as (_env, handle, harness):
        await handle.signal(
            CircularImplementationWorkflow.pr_review_feedback,
            PrReviewFeedbackSignal(
                repository_full_name="org/repo-a",
                pr_number=10,
                reviewer="rev",
                state="changes_requested",
                body="Make the tests more robust",
            ),
        )
        await asyncio.wait_for(harness.feedback_started_event.wait(), timeout=10)

        # Closing both PRs while apply_pr_feedback is still running cancels it and completes cleanly
        await handle.signal(
            CircularImplementationWorkflow.pr_closed,
            PrClosedSignal(
                repository_full_name="org/repo-a", pr_number=10, merged=True
            ),
        )
        await handle.signal(
            CircularImplementationWorkflow.pr_closed,
            PrClosedSignal(
                repository_full_name="org/repo-b", pr_number=20, merged=True
            ),
        )
        result = await asyncio.wait_for(handle.result(), timeout=10)
        assert result == "merged"
        assert harness.feedback_cancelled == 1
        assert harness.terminate_calls == 1
        assert harness.status_updates[-1] == "merged"


async def test_workflow_cancels_single_closed_pr_feedback_while_other_pr_stays_open() -> (
    None
):
    wf_input, pr_results = _two_repo_workflow_input(
        circular_id="circ-fb-partial-cancel"
    )
    async with _run_with_workers(
        wf_input,
        pr_results,
        workflow_id="wf-fb-partial-cancel",
        block_feedback=True,
    ) as (_env, handle, harness):
        await handle.signal(
            CircularImplementationWorkflow.pr_review_feedback,
            PrReviewFeedbackSignal(
                repository_full_name="org/repo-a",
                pr_number=10,
                reviewer="rev",
                state="changes_requested",
                body="Fix repo-a",
            ),
        )
        await asyncio.wait_for(harness.feedback_started_event.wait(), timeout=10)

        await handle.signal(
            CircularImplementationWorkflow.pr_closed,
            PrClosedSignal(
                repository_full_name="org/repo-a", pr_number=10, merged=True
            ),
        )

        async def _repo_a_merged_and_cancelled() -> bool:
            open_repos = await handle.query(
                CircularImplementationWorkflow.open_pr_repositories
            )
            return open_repos == ["org/repo-b"] and harness.feedback_cancelled == 1

        await _wait_until(_repo_a_merged_and_cancelled)
        assert harness.terminate_calls == 0

        await handle.signal(
            CircularImplementationWorkflow.pr_closed,
            PrClosedSignal(
                repository_full_name="org/repo-b", pr_number=20, merged=True
            ),
        )
        result = await asyncio.wait_for(handle.result(), timeout=10)
        assert result == "merged"
        assert harness.terminate_calls == 1


async def test_workflow_stops_and_retains_ec2_on_failure_until_retention_expires() -> (
    None
):
    wf_input, _ = _two_repo_workflow_input(circular_id="circ-retain-fail")
    wf_input.sandbox_retention_seconds = 3600

    async with _run_with_workers(
        wf_input,
        [],
        workflow_id="wf-retain-fail",
        pipeline_error=RuntimeError("boom"),
    ) as (env, handle, harness):
        assert "status:failed" in harness.events
        assert not harness.terminated_event.is_set()

        await env.sleep(timedelta(seconds=3601))
        with pytest.raises(WorkflowFailureError):
            await handle.result()
        assert harness.terminated_event.is_set()
        assert harness.events.index("status:failed") < harness.events.index("stop_ec2")
        assert harness.events.index("stop_ec2") < harness.events.index("terminate_ec2")


async def test_workflow_early_terminate_signal_during_retention_window() -> None:
    wf_input, _ = _two_repo_workflow_input(circular_id="circ-retain-early-term")
    wf_input.sandbox_retention_seconds = 86400

    async with _run_with_workers(
        wf_input,
        [],
        workflow_id="wf-retain-early-term",
    ) as (_env, handle, harness):
        assert not harness.terminated_event.is_set()

        await handle.signal(CircularImplementationWorkflow.terminate_sandbox)
        result = await handle.result()
        assert result == "awaiting_review"
        assert harness.terminated_event.is_set()
        assert harness.events.index("stop_ec2") < harness.events.index("terminate_ec2")


async def test_workflow_feedback_fails_fast_without_starting_ec2_on_empty_branch_name() -> (
    None
):
    wf_input, pr_results = _two_repo_workflow_input(circular_id="circ-empty-branch")
    pr_results[0].branch_name = ""
    async with _run_with_workers(
        wf_input,
        pr_results,
        workflow_id="wf-empty-branch",
    ) as (_env, handle, harness):
        await handle.signal(
            CircularImplementationWorkflow.pr_review_feedback,
            PrReviewFeedbackSignal(
                repository_full_name="org/repo-a",
                pr_number=10,
                reviewer="rev",
                state="changes_requested",
                body="Fix limit",
            ),
        )

        async def _branch_error_recorded() -> bool:
            return any(
                p.error_code == "pr_feedback_failed" for p in harness.status_payloads
            )

        await _wait_until(_branch_error_recorded)
        assert harness.events.count("start_ec2") == 0
        assert harness.applied_feedback == []
        error_payload = next(
            p for p in harness.status_payloads if p.error_code == "pr_feedback_failed"
        )
        assert error_payload.status == "pr_open"
        assert "branch metadata is unavailable" in (error_payload.error_message or "")

        await handle.signal(CircularImplementationWorkflow.terminate_sandbox)
        assert await handle.result() == "pr_open"


async def test_workflow_pipeline_failure_records_partial_prs_and_repo_errors() -> None:
    wf_input, _ = _two_repo_workflow_input(circular_id="circ-partial-fail")
    pipeline_err = ApplicationError(
        "git push failed on org/repo-b",
        {
            "error_code": "git_push_failed",
            "safe_message": "Failed to push compliance branch to org/repo-b.",
            "opened_prs": [
                {
                    "repository_id": "11111111-1111-1111-1111-111111111111",
                    "branch_name": "circulex/rbi-limit-update-a1b2c3d4",
                    "pr_number": 10,
                    "pr_url": "https://github.com/org/repo-a/pull/10",
                }
            ],
            "failed_repos": [
                {
                    "repository_id": "22222222-2222-2222-2222-222222222222",
                    "full_name": "org/repo-b",
                    "error_code": "git_push_failed",
                    "error_message": "Failed to push compliance branch to org/repo-b.",
                }
            ],
        },
        type="git_push_failed",
        non_retryable=True,
    )
    async with _run_with_workers(
        wf_input,
        [],
        workflow_id="wf-partial-fail",
        pipeline_error=pipeline_err,
        wait_for_stop=False,
    ) as (_env, handle, harness):
        with pytest.raises(WorkflowFailureError):
            await handle.result()

    assert len(harness.recorded_prs) == 1
    assert harness.recorded_prs[0].pr_number == 10
    failed_payload = harness.status_payloads[-1]
    assert failed_payload.status == "failed"
    assert failed_payload.error_code == "git_push_failed"
    assert (
        failed_payload.error_message
        == "Failed to push compliance branch to org/repo-b."
    )
    assert len(failed_payload.repo_errors) == 1
    assert (
        failed_payload.repo_errors[0].repository_id
        == "22222222-2222-2222-2222-222222222222"
    )
