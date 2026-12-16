import asyncio
from collections import deque
from collections.abc import Coroutine
from datetime import timedelta
from typing import Any, TypeVar

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from app.workflows.contracts import (
        ApplyPrFeedbackInput,
        CircularWorkflowInput,
        PrClosedSignal,
        ProvisionSandboxInput,
        ProvisionSandboxResult,
        PrReviewFeedbackSignal,
        PullRequestResult,
        RecordCircularPullRequestsInput,
        RepoPrState,
        RepoPrStatus,
        RunCompliancePipelineInput,
        TargetRepositorySpec,
        UpdateCircularStatusInput,
        derive_circular_status_from_prs,
    )


T = TypeVar("T")


def _resolve_repo_full_name(
    pr: PullRequestResult, repo_full_name_by_id: dict[str, str]
) -> str:
    """Resolves owner/repo full_name from TargetRepositorySpec or falls back to pr_url."""
    full_name = repo_full_name_by_id.get(pr.repository_id)
    if full_name:
        return full_name
    # Fallback: parse https://github.com/<owner>/<repo>/pull/<number>
    marker = "github.com/"
    if marker in pr.pr_url:
        tail = pr.pr_url.split(marker, 1)[1]
        parts = tail.split("/")
        if len(parts) >= 2 and parts[0] and parts[1]:
            return f"{parts[0]}/{parts[1]}"
    return pr.repository_id


@workflow.defn(name="CircularImplementationWorkflow")
class CircularImplementationWorkflow:
    """
    Durable lifecycle workflow for a regulatory circular:
    1. Provision an isolated EC2 sandbox
    2. Dispatch agent pipeline on the sandbox's per-task Temporal queue
    3. Wait for GitHub PR review feedback / merge signals across all opened PRs (stopping EC2 while idle)
    4. Always terminate the EC2 sandbox on completion or failure
    """

    def __init__(self) -> None:
        self._pending_feedback: deque[PrReviewFeedbackSignal] = deque()
        self._repo_prs: dict[str, RepoPrState] = {}
        self._terminate_requested: bool = False
        self._active_phase_task: asyncio.Task[Any] | None = None

    @workflow.signal
    def pr_review_feedback(self, signal: PrReviewFeedbackSignal) -> None:
        self._pending_feedback.append(signal)

    @workflow.signal
    def pr_closed(self, signal: PrClosedSignal) -> None:
        tracked = self._repo_prs.get(signal.repository_full_name.lower())
        if tracked is None or tracked.pr_number != signal.pr_number:
            return
        tracked.status = RepoPrStatus.MERGED if signal.merged else RepoPrStatus.CLOSED

    @workflow.signal
    def terminate_sandbox(self) -> None:
        self._terminate_requested = True
        if self._active_phase_task is not None and not self._active_phase_task.done():
            self._active_phase_task.cancel()

    async def _execute_cancellable(self, coro: Coroutine[Any, Any, T]) -> T:
        if self._terminate_requested:
            raise asyncio.CancelledError("Workflow termination requested")
        task = asyncio.create_task(coro)
        self._active_phase_task = task
        try:
            return await task
        finally:
            if self._active_phase_task is task:
                self._active_phase_task = None

    @workflow.query
    def open_pr_repositories(self) -> list[str]:
        """Returns repository full names whose PRs are still open."""
        return [
            state.repository_full_name
            for state in self._repo_prs.values()
            if state.status == RepoPrStatus.OPEN
        ]

    @workflow.query
    def pr_states(self) -> dict[str, RepoPrState]:
        """Returns the tracked PR state keyed by repository full name."""
        return {state.repository_full_name: state for state in self._repo_prs.values()}

    def _init_repo_prs(
        self,
        repositories: list[TargetRepositorySpec],
        pr_results: list[PullRequestResult],
    ) -> None:
        repo_full_name_by_id = {
            repo.repository_id: repo.full_name for repo in repositories
        }
        self._repo_prs = {}
        for pr in pr_results:
            full_name = _resolve_repo_full_name(pr, repo_full_name_by_id)
            self._repo_prs[full_name.lower()] = RepoPrState(
                repository_id=pr.repository_id,
                repository_full_name=full_name,
                pr_number=pr.pr_number,
                pr_url=pr.pr_url,
                status=RepoPrStatus.OPEN,
            )

    def _is_feedback_for_open_pr(self, feedback: PrReviewFeedbackSignal) -> bool:
        tracked = self._repo_prs.get(feedback.repository_full_name.lower())
        return (
            tracked is not None
            and tracked.pr_number == feedback.pr_number
            and tracked.status == RepoPrStatus.OPEN
        )

    def _pop_open_feedback(self) -> PrReviewFeedbackSignal | None:
        while self._pending_feedback:
            feedback = self._pending_feedback.popleft()
            if self._is_feedback_for_open_pr(feedback):
                return feedback
        return None

    def _has_open_feedback(self) -> bool:
        return any(self._is_feedback_for_open_pr(fb) for fb in self._pending_feedback)

    def _pr_statuses(self) -> list[RepoPrStatus]:
        return [state.status for state in self._repo_prs.values()]

    def _all_prs_closed(self) -> bool:
        return bool(self._repo_prs) and all(
            state.status != RepoPrStatus.OPEN for state in self._repo_prs.values()
        )

    async def _update_status(
        self,
        circular_id: str,
        status: str,
        retry_policy: RetryPolicy,
        *,
        error_message: str | None = None,
    ) -> None:
        await workflow.execute_activity(
            "update_circular_status",
            UpdateCircularStatusInput(
                circular_id=circular_id,
                status=status,
                error_message=error_message,
            ),
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=retry_policy,
        )

    async def _wait_for_pr_review_cycle(
        self,
        payload: CircularWorkflowInput,
        *,
        instance_id: str,
        initial_status: str,
        retry_policy: RetryPolicy,
    ) -> str:
        """Handles PR review feedback and merge/close signals until all PRs close or timeout."""
        review_deadline = workflow.now() + timedelta(
            days=payload.pr_review_timeout_days
        )
        current_db_status = initial_status
        sandbox_stopped = False
        timed_out = False

        while not self._all_prs_closed() and not self._terminate_requested:
            derived_status = derive_circular_status_from_prs(self._pr_statuses())
            if derived_status != current_db_status:
                await self._update_status(
                    payload.circular_id, derived_status, retry_policy
                )
                current_db_status = derived_status

            feedback = self._pop_open_feedback()
            if feedback is None:
                if payload.stop_on_pr_wait and not sandbox_stopped:
                    await workflow.execute_activity(
                        "stop_sandbox_ec2",
                        args=[instance_id, payload.circular_id],
                        start_to_close_timeout=timedelta(minutes=3),
                        retry_policy=retry_policy,
                    )
                    sandbox_stopped = True
                    continue

                remaining = review_deadline - workflow.now()
                if remaining <= timedelta(0):
                    timed_out = True
                    break

                try:
                    await workflow.wait_condition(
                        lambda expected_status=current_db_status: (
                            self._all_prs_closed()
                            or self._has_open_feedback()
                            or self._terminate_requested
                            or derive_circular_status_from_prs(self._pr_statuses())
                            != expected_status
                        ),
                        timeout=remaining,
                    )
                except TimeoutError:
                    timed_out = True
                    break
                continue

            if sandbox_stopped:
                await workflow.execute_activity(
                    "start_sandbox_ec2",
                    args=[instance_id, payload.circular_id],
                    start_to_close_timeout=timedelta(minutes=5),
                    heartbeat_timeout=timedelta(seconds=30),
                    retry_policy=retry_policy,
                )
                sandbox_stopped = False
                if self._all_prs_closed() or self._terminate_requested:
                    break
                if not self._is_feedback_for_open_pr(feedback):
                    continue

            await workflow.execute_activity(
                "apply_pr_feedback",
                ApplyPrFeedbackInput(
                    circular_id=payload.circular_id,
                    team_id=payload.team_id,
                    repository_full_name=feedback.repository_full_name,
                    pr_number=feedback.pr_number,
                    feedback=feedback.body,
                ),
                task_queue=payload.sandbox_task_queue,
                schedule_to_start_timeout=timedelta(
                    seconds=payload.boot_timeout_seconds
                ),
                start_to_close_timeout=timedelta(hours=1),
                heartbeat_timeout=timedelta(minutes=2),
            )

        return derive_circular_status_from_prs(self._pr_statuses(), timed_out=timed_out)

    @workflow.run
    async def run(self, payload: CircularWorkflowInput) -> str:
        default_retry = RetryPolicy(
            initial_interval=timedelta(seconds=2),
            maximum_interval=timedelta(minutes=2),
            maximum_attempts=3,
        )
        sandbox_info: ProvisionSandboxResult | None = None
        final_status = "failed"
        error_message: str | None = None

        try:
            await self._update_status(payload.circular_id, "processing", default_retry)

            sandbox_info = await self._execute_cancellable(
                workflow.execute_activity(
                    "provision_sandbox_ec2",
                    ProvisionSandboxInput(
                        circular_id=payload.circular_id,
                        team_id=payload.team_id,
                        s3_object_key=payload.s3_object_key,
                        sandbox_task_queue=payload.sandbox_task_queue,
                        instance_type=payload.instance_type,
                        sandbox_api_jwt=payload.sandbox_api_jwt,
                    ),
                    result_type=ProvisionSandboxResult,
                    start_to_close_timeout=timedelta(minutes=2),
                    retry_policy=default_retry,
                )
            )

            await self._execute_cancellable(
                workflow.execute_activity(
                    "wait_for_ec2_running",
                    args=[sandbox_info.instance_id, payload.circular_id],
                    start_to_close_timeout=timedelta(
                        seconds=payload.boot_timeout_seconds
                    ),
                    heartbeat_timeout=timedelta(seconds=30),
                    retry_policy=default_retry,
                )
            )

            # Dispatched to circulex-agent-runtime polling `sandbox_task_queue`
            pr_results: list[PullRequestResult] = await self._execute_cancellable(
                workflow.execute_activity(
                    "run_compliance_pipeline",
                    RunCompliancePipelineInput(
                        circular_id=payload.circular_id,
                        s3_object_key=payload.s3_object_key,
                        repositories=payload.repositories,
                    ),
                    result_type=list[PullRequestResult],
                    task_queue=payload.sandbox_task_queue,
                    schedule_to_start_timeout=timedelta(
                        seconds=payload.boot_timeout_seconds
                    ),
                    start_to_close_timeout=timedelta(hours=2),
                    heartbeat_timeout=timedelta(minutes=2),
                    retry_policy=RetryPolicy(maximum_attempts=2),
                )
            )

            if pr_results:
                self._init_repo_prs(payload.repositories, pr_results)
                await workflow.execute_activity(
                    "record_circular_pull_requests",
                    RecordCircularPullRequestsInput(
                        circular_id=payload.circular_id,
                        pull_requests=pr_results,
                    ),
                    start_to_close_timeout=timedelta(seconds=30),
                    retry_policy=default_retry,
                )

            next_status = "pr_open" if pr_results else "awaiting_review"
            await self._update_status(payload.circular_id, next_status, default_retry)

            # If no PRs were opened (e.g. Maker-Checker DB parameter proposals only),
            # terminate the EC2 sandbox immediately instead of waiting for GitHub webhooks.
            if not pr_results:
                final_status = "awaiting_review"
                return final_status

            final_status = await self._wait_for_pr_review_cycle(
                payload,
                instance_id=sandbox_info.instance_id,
                initial_status=next_status,
                retry_policy=default_retry,
            )
            return final_status

        except asyncio.CancelledError:
            if not self._terminate_requested:
                raise
            final_status = "failed"
            return final_status
        except Exception as exc:
            if self._terminate_requested:
                final_status = "failed"
                return final_status
            error_message = str(exc)
            raise
        finally:
            if sandbox_info is not None:
                await workflow.execute_activity(
                    "terminate_sandbox_ec2",
                    args=[sandbox_info.instance_id, payload.circular_id],
                    start_to_close_timeout=timedelta(minutes=5),
                    retry_policy=default_retry,
                )
            await self._update_status(
                payload.circular_id,
                final_status,
                default_retry,
                error_message=error_message,
            )
