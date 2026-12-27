from collections import deque
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import (
    ActivityError,
    CancelledError,
    is_cancelled_exception,
)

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
        RepoErrorDetail,
        RepoPrState,
        RepoPrStatus,
        RunCompliancePipelineInput,
        TargetRepositorySpec,
        UpdateCircularStatusInput,
        derive_circular_status_from_prs,
    )
    from app.workflows.failure_mapper import map_workflow_failure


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
    4. Stop the EC2 sandbox on completion/failure and terminate it after the configured retention period
    """

    def __init__(self) -> None:
        self._pending_feedback: deque[PrReviewFeedbackSignal] = deque()
        self._repo_prs: dict[str, RepoPrState] = {}
        self._terminate_requested: bool = False
        self._sandbox_stopped: bool = False
        self._has_feedback_error: bool = False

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
                branch_name=pr.branch_name,
                status=RepoPrStatus.OPEN,
            )

    def _get_open_pr(self, feedback: PrReviewFeedbackSignal) -> RepoPrState | None:
        tracked = self._repo_prs.get(feedback.repository_full_name.lower())
        if (
            tracked is not None
            and tracked.pr_number == feedback.pr_number
            and tracked.status == RepoPrStatus.OPEN
        ):
            return tracked
        return None

    def _is_feedback_for_open_pr(self, feedback: PrReviewFeedbackSignal) -> bool:
        return self._get_open_pr(feedback) is not None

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
        error_code: str | None = None,
        error_message: str | None = None,
        raw_error: str | None = None,
        clear_error: bool = False,
        repo_errors: list[RepoErrorDetail] | None = None,
        clear_repo_errors: bool = False,
    ) -> None:
        await workflow.execute_activity(
            "update_circular_status",
            UpdateCircularStatusInput(
                circular_id=circular_id,
                status=status,
                error_code=error_code,
                error_message=error_message,
                raw_error=raw_error,
                clear_error=clear_error,
                repo_errors=repo_errors or [],
                clear_repo_errors=clear_repo_errors,
            ),
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=retry_policy,
        )

    async def _run_pr_feedback_activity(
        self,
        payload: CircularWorkflowInput,
        feedback: PrReviewFeedbackSignal,
        branch_name: str,
    ) -> None:
        """
        Runs `apply_pr_feedback` and cancels it promptly if the target PR closes
        or sandbox termination is requested while the activity (or its retry) is in flight.
        """
        activity_handle = workflow.start_activity(
            "apply_pr_feedback",
            ApplyPrFeedbackInput(
                circular_id=payload.circular_id,
                team_id=payload.team_id,
                repository_full_name=feedback.repository_full_name,
                pr_number=feedback.pr_number,
                feedback=feedback.body,
                branch_name=branch_name,
            ),
            task_queue=payload.sandbox_task_queue,
            schedule_to_start_timeout=timedelta(seconds=payload.boot_timeout_seconds),
            start_to_close_timeout=timedelta(hours=1),
            heartbeat_timeout=timedelta(minutes=2),
            retry_policy=RetryPolicy(maximum_attempts=2),
            cancellation_type=workflow.ActivityCancellationType.WAIT_CANCELLATION_COMPLETED,
        )

        def _should_abort() -> bool:
            return (
                not self._is_feedback_for_open_pr(feedback) or self._terminate_requested
            )

        await workflow.wait_condition(lambda: activity_handle.done() or _should_abort())
        if not activity_handle.done():
            activity_handle.cancel()
        try:
            await activity_handle
        except (ActivityError, CancelledError) as exc:
            if is_cancelled_exception(exc) and _should_abort():
                return
            raise

    async def _stop_sandbox(
        self, instance_id: str, circular_id: str, retry_policy: RetryPolicy
    ) -> None:
        if self._sandbox_stopped:
            return
        await workflow.execute_activity(
            "stop_sandbox_ec2",
            args=[instance_id, circular_id],
            start_to_close_timeout=timedelta(minutes=3),
            retry_policy=retry_policy,
        )
        self._sandbox_stopped = True

    async def _start_sandbox(
        self, instance_id: str, circular_id: str, retry_policy: RetryPolicy
    ) -> None:
        if not self._sandbox_stopped:
            return
        await workflow.execute_activity(
            "start_sandbox_ec2",
            args=[instance_id, circular_id],
            start_to_close_timeout=timedelta(minutes=5),
            heartbeat_timeout=timedelta(seconds=30),
            retry_policy=retry_policy,
        )
        self._sandbox_stopped = False

    async def _retire_sandbox(
        self,
        instance_id: str,
        payload: CircularWorkflowInput,
        retry_policy: RetryPolicy,
    ) -> None:
        """Stops the sandbox for the retention window if configured, then always terminates it."""
        try:
            if payload.sandbox_retention_seconds > 0 and not self._terminate_requested:
                try:
                    await self._stop_sandbox(
                        instance_id, payload.circular_id, retry_policy
                    )
                    await workflow.wait_condition(
                        lambda: self._terminate_requested,
                        timeout=timedelta(seconds=payload.sandbox_retention_seconds),
                    )
                except TimeoutError:
                    pass
                except Exception:
                    workflow.logger.warning(
                        "Retention stop/wait failed for circular_id=%s; proceeding to terminate",
                        payload.circular_id,
                        exc_info=True,
                    )
        finally:
            await workflow.execute_activity(
                "terminate_sandbox_ec2",
                args=[instance_id, payload.circular_id],
                start_to_close_timeout=timedelta(minutes=5),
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
        timed_out = False

        while not self._all_prs_closed() and not self._terminate_requested:
            derived_status = derive_circular_status_from_prs(self._pr_statuses())
            if derived_status != current_db_status:
                clear_existing = self._has_feedback_error and derived_status in (
                    "merged",
                    "closed",
                )
                await self._update_status(
                    payload.circular_id,
                    derived_status,
                    retry_policy,
                    clear_error=clear_existing,
                    clear_repo_errors=clear_existing,
                )
                if clear_existing:
                    self._has_feedback_error = False
                current_db_status = derived_status

            feedback = self._pop_open_feedback()
            if feedback is None:
                if payload.stop_on_pr_wait and not self._sandbox_stopped:
                    await self._stop_sandbox(
                        instance_id, payload.circular_id, retry_policy
                    )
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

            tracked = self._get_open_pr(feedback)
            if tracked is None:
                continue

            branch_name = tracked.branch_name.strip()
            if not branch_name:
                safe_msg = (
                    f"Could not apply PR review feedback on {tracked.repository_full_name}: "
                    "pull request branch metadata is unavailable."
                )
                self._has_feedback_error = True
                await self._update_status(
                    payload.circular_id,
                    current_db_status,
                    retry_policy,
                    error_code="pr_feedback_failed",
                    error_message=safe_msg,
                    raw_error=(
                        f"Missing branch_name for open PR "
                        f"{tracked.repository_full_name}#{tracked.pr_number}."
                    ),
                    repo_errors=[
                        RepoErrorDetail(
                            repository_id=tracked.repository_id,
                            error_code="pr_feedback_failed",
                            error_message=safe_msg,
                        )
                    ],
                )
                continue

            try:
                if self._sandbox_stopped:
                    await self._start_sandbox(
                        instance_id, payload.circular_id, retry_policy
                    )
                    if self._all_prs_closed() or self._terminate_requested:
                        break
                    if not self._is_feedback_for_open_pr(feedback):
                        continue

                await self._run_pr_feedback_activity(payload, feedback, branch_name)
                if self._has_feedback_error:
                    await self._update_status(
                        payload.circular_id,
                        current_db_status,
                        retry_policy,
                        clear_error=True,
                        clear_repo_errors=True,
                    )
                    self._has_feedback_error = False
            except Exception as exc:
                if is_cancelled_exception(exc) and (
                    self._all_prs_closed()
                    or self._terminate_requested
                    or not self._is_feedback_for_open_pr(feedback)
                ):
                    continue
                mapped = map_workflow_failure(
                    exc,
                    repositories=payload.repositories,
                    fallback_code="pr_feedback_failed",
                    target_repo=feedback.repository_full_name,
                )
                self._has_feedback_error = True
                await self._update_status(
                    payload.circular_id,
                    current_db_status,
                    retry_policy,
                    error_code=mapped.error_code,
                    error_message=mapped.safe_message,
                    raw_error=mapped.raw_detail,
                    repo_errors=mapped.repo_errors,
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
        error_code: str | None = None
        error_message: str | None = None
        raw_error: str | None = None
        repo_errors: list[RepoErrorDetail] = []

        try:
            await self._update_status(
                payload.circular_id,
                "processing",
                default_retry,
                clear_error=True,
                clear_repo_errors=True,
            )

            provisioned: ProvisionSandboxResult = await workflow.execute_activity(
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
            sandbox_info = provisioned

            await workflow.execute_activity(
                "wait_for_ec2_running",
                args=[provisioned.instance_id, payload.circular_id],
                start_to_close_timeout=timedelta(seconds=payload.boot_timeout_seconds),
                heartbeat_timeout=timedelta(seconds=30),
                retry_policy=default_retry,
            )

            # Dispatched to circulex-agent-runtime polling `sandbox_task_queue`
            pr_results: list[PullRequestResult] = await workflow.execute_activity(
                "run_compliance_pipeline",
                RunCompliancePipelineInput(
                    circular_id=payload.circular_id,
                    s3_object_key=payload.s3_object_key,
                    repositories=payload.repositories,
                    circular_title=payload.circular_title,
                    regulator=payload.regulator,
                    reference_number=payload.reference_number,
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
            await self._update_status(
                payload.circular_id,
                next_status,
                default_retry,
                clear_error=True,
                clear_repo_errors=True,
            )

            # If no PRs were opened (e.g. DB parameter proposals only),
            # skip the GitHub PR review wait.
            if not pr_results:
                final_status = "awaiting_review"
                return final_status

            final_status = await self._wait_for_pr_review_cycle(
                payload,
                instance_id=provisioned.instance_id,
                initial_status=next_status,
                retry_policy=default_retry,
            )
            return final_status

        except Exception as exc:
            mapped = map_workflow_failure(
                exc,
                repositories=payload.repositories,
                fallback_code="processing_failed",
            )
            error_code = mapped.error_code
            error_message = mapped.safe_message
            raw_error = mapped.raw_detail
            repo_errors = mapped.repo_errors
            if mapped.opened_prs:
                try:
                    await workflow.execute_activity(
                        "record_circular_pull_requests",
                        RecordCircularPullRequestsInput(
                            circular_id=payload.circular_id,
                            pull_requests=mapped.opened_prs,
                        ),
                        start_to_close_timeout=timedelta(seconds=30),
                        retry_policy=default_retry,
                    )
                except Exception:
                    workflow.logger.warning(
                        "Failed recording partial PRs after failure for circular_id=%s",
                        payload.circular_id,
                        exc_info=True,
                    )
            raise
        finally:
            try:
                clear_terminal = (
                    final_status
                    in ("merged", "closed", "awaiting_review", "timed_out")
                    and error_message is None
                )
                await self._update_status(
                    payload.circular_id,
                    final_status,
                    default_retry,
                    error_code=error_code,
                    error_message=error_message,
                    raw_error=raw_error,
                    clear_error=clear_terminal,
                    repo_errors=repo_errors,
                    clear_repo_errors=clear_terminal,
                )
            finally:
                if sandbox_info is not None:
                    await self._retire_sandbox(
                        sandbox_info.instance_id, payload, default_retry
                    )
