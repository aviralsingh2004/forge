import asyncio
from unittest.mock import AsyncMock, Mock, call
from uuid import uuid4

import httpx
import pytest

from forge.scheduler.config import SchedulerConfig
from forge.scheduler.consumer import SchedulerEventConsumer
from forge.scheduler.processor import SchedulerEventProcessor
from forge.scheduler.runner import SchedulerRunner
from forge.scheduler.service import Scheduler


def test_retry_config_defaults_and_zero():
    config = SchedulerConfig()
    assert (config.delivery_max_retries, config.delivery_retry_delay_seconds) == (3, 1.0)
    assert (
        SchedulerConfig(delivery_max_retries=0, delivery_retry_delay_seconds=0).delivery_max_retries
        == 0
    )


def test_retry_config_environment(monkeypatch):
    monkeypatch.setenv("FORGE_SCHEDULER_DELIVERY_MAX_RETRIES", "2")
    monkeypatch.setenv("FORGE_SCHEDULER_DELIVERY_RETRY_DELAY_SECONDS", "0.25")
    config = SchedulerConfig.from_env()
    assert (config.delivery_max_retries, config.delivery_retry_delay_seconds) == (2, 0.25)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"delivery_max_retries": -1},
        {"delivery_max_retries": 1.5},
        {"delivery_retry_delay_seconds": -0.1},
        {"delivery_retry_delay_seconds": float("nan")},
        {"delivery_retry_delay_seconds": float("inf")},
        {"delivery_retry_delay_seconds": float("-inf")},
    ],
)
def test_retry_config_invalid(kwargs):
    with pytest.raises(ValueError):
        SchedulerConfig(**kwargs)


@pytest.mark.parametrize(
    "name,value",
    [
        ("FORGE_SCHEDULER_DELIVERY_MAX_RETRIES", "-1"),
        ("FORGE_SCHEDULER_DELIVERY_MAX_RETRIES", "1.5"),
        ("FORGE_SCHEDULER_DELIVERY_RETRY_DELAY_SECONDS", "-1"),
        ("FORGE_SCHEDULER_DELIVERY_RETRY_DELAY_SECONDS", "nan"),
        ("FORGE_SCHEDULER_DELIVERY_RETRY_DELAY_SECONDS", "inf"),
    ],
)
def test_retry_invalid_environment(monkeypatch, name, value):
    monkeypatch.setenv(name, value)
    with pytest.raises(ValueError):
        SchedulerConfig.from_env()


@pytest.mark.asyncio
@pytest.mark.parametrize("failures,retries", [(0, 3), (1, 3), (2, 3), (0, 0)])
async def test_transient_success_uses_same_arguments(monkeypatch, failures, retries):
    sleep = AsyncMock()
    monkeypatch.setattr("forge.scheduler.service.asyncio.sleep", sleep)
    client = Mock()
    client.deliver = AsyncMock(side_effect=[httpx.ConnectError("offline")] * failures + [None])
    scheduler = Scheduler(AsyncMock(), delivery_client=client, delivery_max_retries=retries)
    assignment, worker = uuid4(), uuid4()
    await scheduler.deliver_with_retry("http://worker:8001", assignment, worker)
    assert client.deliver.await_args_list == [call("http://worker:8001", assignment)] * (
        failures + 1
    )
    assert sleep.await_count == failures


@pytest.mark.asyncio
@pytest.mark.parametrize("retries", [0, 2])
async def test_exhaustion_propagates_without_final_sleep(monkeypatch, retries):
    sleep = AsyncMock()
    monkeypatch.setattr("forge.scheduler.service.asyncio.sleep", sleep)
    error = httpx.ReadTimeout("timeout")
    client = Mock(deliver=AsyncMock(side_effect=error))
    scheduler = Scheduler(
        AsyncMock(),
        delivery_client=client,
        delivery_max_retries=retries,
        delivery_retry_delay_seconds=0,
    )
    with pytest.raises(httpx.ReadTimeout) as exc:
        await scheduler.deliver_with_retry("http://worker", uuid4(), uuid4())
    assert exc.value is error
    assert client.deliver.await_count == retries + 1
    assert sleep.await_args_list == [call(0)] * retries


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [
        ValueError("bad address"),
        RuntimeError("unexpected"),
        asyncio.CancelledError(),
        httpx.HTTPStatusError(
            "bad status",
            request=httpx.Request("POST", "http://worker"),
            response=httpx.Response(503),
        ),
    ],
)
async def test_nonretryable_and_cancellation_propagate(monkeypatch, error):
    sleep = AsyncMock()
    monkeypatch.setattr("forge.scheduler.service.asyncio.sleep", sleep)
    client = Mock(deliver=AsyncMock(side_effect=error))
    scheduler = Scheduler(AsyncMock(), delivery_client=client)
    with pytest.raises(type(error)):
        await scheduler.deliver_with_retry("http://worker", uuid4(), uuid4())
    client.deliver.assert_awaited_once()
    sleep.assert_not_awaited()


@pytest.mark.asyncio
async def test_exhaustion_does_not_acknowledge_pending_event(monkeypatch):
    from forge.db.models import Assignment, AssignmentStatus, Job, JobStatus, Worker

    monkeypatch.setattr("forge.scheduler.service.asyncio.sleep", AsyncMock())
    worker = Worker(id=uuid4(), address="http://worker")
    assignment = Assignment(id=uuid4(), worker_id=worker.id, status=AssignmentStatus.CREATED)
    assignment.worker = worker
    job = Job(id=uuid4(), status=JobStatus.ASSIGNED)
    session = AsyncMock()
    result = Mock()
    result.scalar_one_or_none.return_value = job
    session.execute.return_value = result
    client = Mock(deliver=AsyncMock(side_effect=httpx.ConnectError("offline")))
    scheduler = Scheduler(session, delivery_client=client, delivery_max_retries=2)
    scheduler.get_job_assignment = AsyncMock(return_value=assignment)
    scheduler.reap_expired_workers = AsyncMock(return_value=[])
    consumer = AsyncMock(spec=SchedulerEventConsumer)
    consumer.consume_pending.return_value = [
        ("1-0", {"event_type": "JOB_CREATED", "job_id": str(job.id)})
    ]
    runner = SchedulerRunner(consumer, SchedulerEventProcessor(scheduler))
    with pytest.raises(httpx.ConnectError):
        await runner.run_once()
    assert client.deliver.await_count == 3
    consumer.acknowledge.assert_not_awaited()
    session.add.assert_not_called()


def test_retry_config_wired_to_scheduler_runtime():
    from forge.scheduler.runtime import create_scheduler

    config = SchedulerConfig(delivery_max_retries=7, delivery_retry_delay_seconds=0.25)
    runner = create_scheduler(AsyncMock(), AsyncMock(), config)
    assert runner.processor.scheduler.delivery_max_retries == 7
    assert runner.processor.scheduler.delivery_retry_delay_seconds == 0.25
