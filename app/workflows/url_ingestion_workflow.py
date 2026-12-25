from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from app.workflows.contracts import (
        UpdateCircularStatusInput,
        UrlIngestionWorkflowInput,
    )


@workflow.defn(name="CircularUrlIngestionWorkflow")
class CircularUrlIngestionWorkflow:
    """
    Durable pre-ingestion workflow for URL-submitted regulatory circulars:
    1. Download and normalize the public URL into S3 (`StoredFile`)
    2. Start the existing `CircularImplementationWorkflow` EC2 sandbox pipeline
    """

    @workflow.run
    async def run(self, payload: UrlIngestionWorkflowInput) -> str:
        ingest_retry = RetryPolicy(
            initial_interval=timedelta(seconds=2),
            maximum_interval=timedelta(minutes=1),
            maximum_attempts=3,
        )
        try:
            await workflow.execute_activity(
                "ingest_circular_url_and_start_sandbox",
                payload,
                start_to_close_timeout=timedelta(minutes=3),
                retry_policy=ingest_retry,
            )
            return "queued"
        except Exception as exc:
            await workflow.execute_activity(
                "update_circular_status",
                UpdateCircularStatusInput(
                    circular_id=payload.circular_id,
                    status="failed",
                    error_message=str(exc),
                ),
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=RetryPolicy(maximum_attempts=3),
            )
            raise
