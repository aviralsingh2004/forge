from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from forge.scheduler.config import SchedulerConfig
from forge.scheduler.consumer import SchedulerEventConsumer
from forge.scheduler.delivery import AssignmentDeliveryClient
from forge.scheduler.processor import SchedulerEventProcessor
from forge.scheduler.runner import SchedulerRunner
from forge.scheduler.service import Scheduler


def create_scheduler(
    session: AsyncSession,
    redis: Redis,
    config: SchedulerConfig,
    delivery_client: AssignmentDeliveryClient | None = None,
) -> SchedulerRunner:
    if delivery_client is None:
        delivery_client = AssignmentDeliveryClient(
            timeout_seconds=config.delivery_timeout_seconds,
        )

    scheduler = Scheduler(
        session=session,
        heartbeat_timeout_seconds=config.worker_heartbeat_timeout_seconds,
        delivery_client=delivery_client,
        delivery_max_retries=config.delivery_max_retries,
        delivery_retry_delay_seconds=config.delivery_retry_delay_seconds,
    )

    consumer = SchedulerEventConsumer(
        redis=redis,
        stream_name=config.stream_name,
        consumer_group=config.consumer_group,
        consumer_name=config.consumer_name,
        pending_min_idle_ms=config.pending_min_idle_ms,
    )

    processor = SchedulerEventProcessor(scheduler=scheduler)

    return SchedulerRunner(
        consumer=consumer,
        processor=processor,
    )
