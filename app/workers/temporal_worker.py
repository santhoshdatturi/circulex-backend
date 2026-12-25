import asyncio
import logging

from temporalio.worker import Worker

from app.core.config import settings
from app.core.pricing import load_pricing_catalog
from app.core.telemetry import setup_telemetry, shutdown_telemetry
from app.infrastructure.database import async_session_factory, engine
from app.infrastructure.providers.temporal import get_temporal_client
from app.workflows.activities import (
    ingest_circular_url_and_start_sandbox,
    provision_sandbox_ec2,
    record_circular_pull_requests,
    start_sandbox_ec2,
    stop_sandbox_ec2,
    terminate_sandbox_ec2,
    update_circular_status,
    wait_for_ec2_running,
)
from app.workflows.circular_workflow import CircularImplementationWorkflow
from app.workflows.url_ingestion_workflow import CircularUrlIngestionWorkflow

logger = logging.getLogger(__name__)


async def run_worker() -> None:
    """Starts the Temporal control-plane worker for EC2 lifecycle orchestration."""
    setup_telemetry(service_name="circulex-temporal-worker", db_engine=engine)
    logging.basicConfig(level=logging.INFO)
    settings.validate_production()
    async with async_session_factory() as session:
        await load_pricing_catalog(session)
    client = await get_temporal_client()
    worker = Worker(
        client,
        task_queue=settings.TEMPORAL_CONTROL_PLANE_TASK_QUEUE,
        workflows=[CircularImplementationWorkflow, CircularUrlIngestionWorkflow],
        activities=[
            ingest_circular_url_and_start_sandbox,
            provision_sandbox_ec2,
            wait_for_ec2_running,
            stop_sandbox_ec2,
            start_sandbox_ec2,
            terminate_sandbox_ec2,
            update_circular_status,
            record_circular_pull_requests,
        ],
    )
    logger.info(
        "Starting Temporal control-plane worker on task_queue=%s",
        settings.TEMPORAL_CONTROL_PLANE_TASK_QUEUE,
    )
    try:
        await worker.run()
    finally:
        shutdown_telemetry()


if __name__ == "__main__":
    asyncio.run(run_worker())
