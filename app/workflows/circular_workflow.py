from collections import deque
from datetime import timedelta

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
        RunCompliancePipelineInput,
        UpdateCircularStatusInput,
    )


@workflow.defn(name="CircularImplementationWorkflow")
class CircularImplementationWorkflow:
    """
    Durable lifecycle workflow for a regulatory circular:
    1. Provision an isolated EC2 sandbox
    2. Dispatch agent pipeline on the sandbox's per-task Temporal queue
    3. Wait for GitHub PR review feedback / merge signals (stopping EC2 while idle)
    4. Always terminate the EC2 sandbox on completion or failure
    """

    def __init__(self) -> None:
        self._pending_feedback: deque[PrReviewFeedbackSignal] = deque()
        self._pr_closed: PrClosedSignal | None = None
        self._terminate_requested: bool = False

    @workflow.signal
    def pr_review_feedback(self, signal: PrReviewFeedbackSignal) -> None:
        self._pending_feedback.append(signal)

    @workflow.signal
    def pr_closed(self, signal: PrClosedSignal) -> None:
        self._pr_closed = signal

    @workflow.signal
    def terminate_sandbox(self) -> None:
        self._terminate_requested = True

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
        is_stopped = False

        try:
            await workflow.execute_activity(
                "update_circular_status",
                UpdateCircularStatusInput(
                    circular_id=payload.circular_id, status="processing"
                ),
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=default_retry,
            )

            sandbox_info = await workflow.execute_activity(
                "provision_sandbox_ec2",
                ProvisionSandboxInput(
                    circular_id=payload.circular_id,
                    team_id=payload.team_id,
                    s3_object_key=payload.s3_object_key,
                    sandbox_task_queue=payload.sandbox_task_queue,
                    instance_type=payload.instance_type,
                ),
                result_type=ProvisionSandboxResult,
                start_to_close_timeout=timedelta(minutes=2),
                retry_policy=default_retry,
            )

            await workflow.execute_activity(
                "wait_for_ec2_running",
                args=[sandbox_info.instance_id, payload.circular_id],
                start_to_close_timeout=timedelta(seconds=payload.boot_timeout_seconds),
                heartbeat_timeout=timedelta(seconds=30),
                retry_policy=default_retry,
            )

            # Dispatched to circulex-agent-runtime polling `sandbox_task_queue`
            await workflow.execute_activity(
                "run_compliance_pipeline",
                RunCompliancePipelineInput(
                    circular_id=payload.circular_id,
                    s3_object_key=payload.s3_object_key,
                    repository_ids=payload.repository_ids,
                ),
                task_queue=payload.sandbox_task_queue,
                schedule_to_start_timeout=timedelta(
                    seconds=payload.boot_timeout_seconds
                ),
                start_to_close_timeout=timedelta(hours=2),
                heartbeat_timeout=timedelta(minutes=2),
                retry_policy=RetryPolicy(maximum_attempts=2),
            )

            await workflow.execute_activity(
                "update_circular_status",
                UpdateCircularStatusInput(
                    circular_id=payload.circular_id, status="pr_open"
                ),
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=default_retry,
            )

            # Human-in-the-loop PR review cycle
            while self._pr_closed is None and not self._terminate_requested:
                if payload.stop_on_pr_wait and not is_stopped:
                    await workflow.execute_activity(
                        "stop_sandbox_ec2",
                        args=[sandbox_info.instance_id, payload.circular_id],
                        start_to_close_timeout=timedelta(minutes=3),
                        retry_policy=default_retry,
                    )
                    is_stopped = True

                await workflow.wait_condition(
                    lambda: (
                        self._pr_closed is not None
                        or len(self._pending_feedback) > 0
                        or self._terminate_requested
                    )
                )

                if self._terminate_requested or self._pr_closed is not None:
                    break

                feedback = self._pending_feedback.popleft()
                if is_stopped:
                    await workflow.execute_activity(
                        "start_sandbox_ec2",
                        args=[sandbox_info.instance_id, payload.circular_id],
                        start_to_close_timeout=timedelta(minutes=5),
                        heartbeat_timeout=timedelta(seconds=30),
                        retry_policy=default_retry,
                    )
                    is_stopped = False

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

            if self._pr_closed is not None and self._pr_closed.merged:
                final_status = "merged"
            return final_status

        except Exception as exc:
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
            await workflow.execute_activity(
                "update_circular_status",
                UpdateCircularStatusInput(
                    circular_id=payload.circular_id,
                    status=final_status,
                    error_message=error_message,
                ),
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=default_retry,
            )
