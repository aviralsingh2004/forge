from collections.abc import AsyncGenerator
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from forge.db.config import get_settings
from forge.db.models import (
    Assignment,
    AssignmentStatus,
    Attempt,
    AttemptStatus,
    Job,
    JobStatus,
    Reservation,
    ReservationStatus,
    Worker,
    WorkerStatus,
)
from forge.scheduler.consumer import SchedulerEventConsumer
from forge.scheduler.delivery import AssignmentDeliveryClient
from forge.scheduler.processor import SchedulerEventProcessor
from forge.scheduler.runner import SchedulerRunner
from forge.scheduler.service import Scheduler
from forge_test_db import validate_session


def _database_url() -> str:
    return get_settings().async_database_url




@pytest_asyncio.fixture
async def session(migrated_database: str) -> AsyncGenerator[AsyncSession, None]:
    engine = create_async_engine(migrated_database)
    async with async_sessionmaker(engine, expire_on_commit=False)() as db_session:
        yield db_session
    await engine.dispose()


@pytest_asyncio.fixture
async def clean_database(session: AsyncSession) -> AsyncGenerator[None, None]:
    await validate_session(session)
    await session.execute(delete(Assignment))
    await session.execute(delete(Reservation))
    await session.execute(delete(Attempt))
    await session.execute(delete(Job))
    await session.execute(delete(Worker))
    await session.commit()
    yield
    await validate_session(session)
    await session.execute(delete(Assignment))
    await session.execute(delete(Reservation))
    await session.execute(delete(Attempt))
    await session.execute(delete(Job))
    await session.execute(delete(Worker))
    await session.commit()


# ── Test 1 & 2 & 3: Commit before delivery, correct args passed ───────────


@pytest.mark.asyncio
async def test_scheduling_commits_before_delivery_invoked_with_correct_args() -> None:
    """Commit must happen strictly before AssignmentDeliveryClient.deliver is called."""
    call_order: list[str] = []

    mock_session = AsyncMock(spec=AsyncSession)
    mock_session.execute.return_value = Mock(scalar_one=Mock(return_value=None))

    async def record_commit() -> None:
        call_order.append("db_commit")

    mock_session.commit.side_effect = record_commit

    delivery_client = AsyncMock(spec=AssignmentDeliveryClient)

    async def record_deliver(worker_address: str, assignment_id: UUID) -> None:
        call_order.append("http_deliver")

    delivery_client.deliver.side_effect = record_deliver

    worker = Worker(
        id=uuid4(),
        name="test-worker",
        version="0.1.0",
        status=WorkerStatus.READY,
        cpu_capacity=8,
        memory_capacity_mb=16384,
        gpu_capacity=1,
        capabilities=["docker"],
        address="http://worker-node.internal:8001",
    )
    worker.reservations = []

    job = Job(
        id=uuid4(),
        name="test-job",
        image="python:3.12",
        command=["python", "test.py"],
        priority=10,
        cpu_required=2,
        memory_required_mb=1024,
        gpu_required=0,
        required_capabilities=["docker"],
        status=JobStatus.QUEUED,
    )

    scheduler = Scheduler(session=mock_session, delivery_client=delivery_client)
    scheduler.lock_worker = AsyncMock(return_value=worker)  # type: ignore[method-assign]
    mock_session.get.return_value = job

    assignment = await scheduler.schedule_job(job, worker)

    # Observable ordering: commit strictly precedes deliver
    assert call_order == ["db_commit", "http_deliver"]
    delivery_client.deliver.assert_awaited_once_with(
        "http://worker-node.internal:8001",
        assignment.id,
    )


# ── Test 4: Delivery not attempted when DB transaction fails ───────────────


@pytest.mark.asyncio
async def test_delivery_not_attempted_when_db_transaction_fails() -> None:
    """If database transaction commit fails, HTTP delivery must not be attempted."""
    mock_session = AsyncMock(spec=AsyncSession)
    mock_session.execute.return_value = Mock(scalar_one=Mock(return_value=None))
    mock_session.commit.side_effect = RuntimeError("Database connection lost")

    delivery_client = AsyncMock(spec=AssignmentDeliveryClient)

    worker = Worker(
        id=uuid4(),
        name="test-worker",
        version="0.1.0",
        status=WorkerStatus.READY,
        cpu_capacity=8,
        memory_capacity_mb=16384,
        gpu_capacity=1,
        capabilities=["docker"],
        address="http://worker-node.internal:8001",
    )
    worker.reservations = []

    job = Job(
        id=uuid4(),
        name="test-job",
        image="python:3.12",
        command=["python", "test.py"],
        priority=10,
        cpu_required=2,
        memory_required_mb=1024,
        gpu_required=0,
        required_capabilities=["docker"],
        status=JobStatus.QUEUED,
    )

    scheduler = Scheduler(session=mock_session, delivery_client=delivery_client)
    scheduler.lock_worker = AsyncMock(return_value=worker)  # type: ignore[method-assign]
    mock_session.get.return_value = job

    with pytest.raises(RuntimeError, match="Database connection lost"):
        await scheduler.schedule_job(job, worker)

    delivery_client.deliver.assert_not_called()


# ── Test 5: Delivery failure preserves committed database state ────────────


@pytest.mark.asyncio
async def test_delivery_failure_propagates_and_preserves_committed_db_state(
    session: AsyncSession,
    clean_database: None,
) -> None:
    """When HTTP delivery fails, the committed Assignment/Reservation must NOT be rolled back."""
    worker = Worker(
        id=uuid4(),
        name="worker-real-db",
        version="0.1.0",
        status=WorkerStatus.READY,
        cpu_capacity=8,
        memory_capacity_mb=16384,
        gpu_capacity=0,
        capabilities=["docker"],
        address="http://worker-real.internal:8001",
    )
    job = Job(
        id=uuid4(),
        name="job-real-db",
        image="python:3.12",
        command=["python", "test.py"],
        priority=10,
        cpu_required=2,
        memory_required_mb=1024,
        gpu_required=0,
        required_capabilities=["docker"],
        status=JobStatus.QUEUED,
    )
    session.add_all([worker, job])
    await session.commit()

    # Delivery client fails with a network exception
    delivery_client = AsyncMock(spec=AssignmentDeliveryClient)
    request = httpx.Request("POST", "http://worker-real.internal:8001/assignments")
    delivery_client.deliver.side_effect = httpx.ConnectError("Connection refused", request=request)

    scheduler = Scheduler(session=session, delivery_client=delivery_client)

    # Scheduling should commit the DB transaction, then propagate the delivery failure
    with pytest.raises(httpx.ConnectError, match="Connection refused"):
        await scheduler.schedule_job(job, worker)

    # Verify that the committed DB state remains intact in a fresh transaction
    engine = create_async_engine(_database_url())
    async with async_sessionmaker(engine, expire_on_commit=False)() as verify_session:
        verified_job = await verify_session.get(Job, job.id)
        assert verified_job is not None
        assert verified_job.status == JobStatus.ASSIGNED

        res_result = await verify_session.execute(
            select(Reservation).where(Reservation.worker_id == worker.id)
        )
        reservations = list(res_result.scalars().all())
        assert len(reservations) == 1
        assert reservations[0].status == ReservationStatus.ACTIVE
        assert reservations[0].cpu_reserved == 2

        asgn_result = await verify_session.execute(
            select(Assignment).where(Assignment.worker_id == worker.id)
        )
        assignments = list(asgn_result.scalars().all())
        assert len(assignments) == 1
        assert assignments[0].status == AssignmentStatus.CREATED
    await engine.dispose()


# ── Test 6: Redis ACK behavior on delivery success vs failure ──────────────


@pytest.mark.asyncio
async def test_redis_event_acknowledged_on_delivery_success() -> None:
    """When scheduling and delivery succeed, Redis event must be acknowledged."""
    mock_scheduler = AsyncMock(spec=Scheduler)
    assignment = Mock(id=uuid4())
    mock_scheduler.schedule_event_job.return_value = assignment

    processor = SchedulerEventProcessor(scheduler=mock_scheduler)
    consumer = AsyncMock(spec=SchedulerEventConsumer)
    consumer.consume_pending.return_value = []
    consumer.consume_stale_pending.return_value = []
    consumer.consume.return_value = [("msg-1", {"event_type": "JOB_CREATED", "job_id": str(uuid4())})]

    runner = SchedulerRunner(consumer=consumer, processor=processor)
    await runner.run_once()

    consumer.acknowledge.assert_awaited_once_with("msg-1")


@pytest.mark.asyncio
async def test_redis_event_not_acknowledged_on_delivery_failure() -> None:
    """When delivery fails, the exception must propagate and Redis event must NOT be ACKed."""
    mock_scheduler = AsyncMock(spec=Scheduler)
    request = httpx.Request("POST", "http://worker:8001/assignments")
    mock_scheduler.schedule_event_job.side_effect = httpx.ConnectError("Failed", request=request)

    processor = SchedulerEventProcessor(scheduler=mock_scheduler)
    consumer = AsyncMock(spec=SchedulerEventConsumer)
    consumer.consume_pending.return_value = []
    consumer.consume_stale_pending.return_value = []
    consumer.consume.return_value = [("msg-1", {"event_type": "JOB_CREATED", "job_id": str(uuid4())})]

    runner = SchedulerRunner(consumer=consumer, processor=processor)

    with pytest.raises(httpx.ConnectError):
        await runner.run_once()

    consumer.acknowledge.assert_not_called()


# ── Test 7: Obsolete/terminal event behavior preserved with delivery client ──


@pytest.mark.asyncio
async def test_obsolete_terminal_job_event_skips_delivery_and_acks() -> None:
    """An event for a terminal/running job returns None; delivery is not invoked and event is ACKed."""
    delivery_client = AsyncMock(spec=AssignmentDeliveryClient)
    mock_session = AsyncMock(spec=AsyncSession)

    running_job = Job(
        id=uuid4(),
        name="already-running",
        image="python:3.12",
        command=["python"],
        status=JobStatus.RUNNING,  # Case 3: terminal/obsolete state
    )
    result = Mock()
    result.scalar_one_or_none.return_value = running_job
    mock_session.execute.return_value = result

    scheduler = Scheduler(session=mock_session, delivery_client=delivery_client)
    scheduler.reap_expired_workers = AsyncMock(return_value=[])
    res = await scheduler.schedule_event_job(running_job.id)

    assert res is None
    delivery_client.deliver.assert_not_called()

    # And in the processor: obsolete event is safe to ACK
    processor = SchedulerEventProcessor(scheduler=scheduler)
    consumer = AsyncMock(spec=SchedulerEventConsumer)
    consumer.consume_pending.return_value = []
    consumer.consume_stale_pending.return_value = []
    consumer.consume.return_value = [("msg-idemp", {"event_type": "JOB_CREATED", "job_id": str(running_job.id)})]

    runner = SchedulerRunner(consumer=consumer, processor=processor)
    await runner.run_once()

    consumer.acknowledge.assert_awaited_once_with("msg-idemp")


# ── Test 8: Checkpoint 5 — Recovered event for ASSIGNED job redelivers existing assignment ──


@pytest.mark.asyncio
async def test_recovered_assigned_job_redelivers_existing_assignment_to_original_worker() -> None:
    """A recovered event for an ASSIGNED job redelivers the same assignment ID to the original worker."""
    worker_id = uuid4()
    worker = Worker(
        id=worker_id,
        name="orig-worker",
        version="0.1.0",
        status=WorkerStatus.READY,
        cpu_capacity=4,
        memory_capacity_mb=4096,
        gpu_capacity=0,
        capabilities=["docker"],
        address="http://orig-worker.internal:8001",
    )
    job_id = uuid4()
    job = Job(
        id=job_id,
        name="assigned-job",
        image="python:3.12",
        command=["python"],
        status=JobStatus.ASSIGNED,
    )
    attempt_id = uuid4()
    attempt = Attempt(
        id=attempt_id,
        job_id=job_id,
        worker_id=worker_id,
        attempt_number=1,
        status=AttemptStatus.CREATED,
    )
    assignment = Assignment(
        id=uuid4(),
        attempt_id=attempt_id,
        worker_id=worker_id,
        status=AssignmentStatus.CREATED,
    )
    assignment.worker = worker
    assignment.attempt = attempt

    mock_session = AsyncMock(spec=AsyncSession)
    delivery_client = AsyncMock(spec=AssignmentDeliveryClient)

    scheduler = Scheduler(session=mock_session, delivery_client=delivery_client)
    # mock get_job_assignment to return our existing assignment
    scheduler.get_job_assignment = AsyncMock(return_value=assignment)  # type: ignore[method-assign]

    job_result = Mock()
    job_result.scalar_one_or_none.return_value = job
    mock_session.execute.return_value = job_result

    result_assignment = await scheduler.schedule_event_job(job_id)

    # 1. Existing Assignment ID is returned
    assert result_assignment is assignment
    assert result_assignment.id == assignment.id

    # 2. Existing Assignment ID and original worker address passed to delivery client
    delivery_client.deliver.assert_awaited_once_with(
        "http://orig-worker.internal:8001",
        assignment.id,
    )

    # 3. No new objects added to session
    mock_session.add.assert_not_called()
    mock_session.commit.assert_not_called()


# ── Test 9: Checkpoint 5 — Delivery failure leaves Redis event unacknowledged ──


@pytest.mark.asyncio
async def test_recovered_assigned_job_delivery_failure_leaves_redis_unacknowledged() -> None:
    """When redelivery of an existing assignment fails, the exception propagates and Redis is NOT ACKed."""
    worker = Worker(
        id=uuid4(),
        name="orig-worker",
        version="0.1.0",
        status=WorkerStatus.READY,
        cpu_capacity=4,
        memory_capacity_mb=4096,
        gpu_capacity=0,
        capabilities=[],
        address="http://orig-worker.internal:8001",
    )
    job = Job(
        id=uuid4(),
        name="assigned-job",
        image="python:3.12",
        command=["python"],
        status=JobStatus.ASSIGNED,
    )
    assignment = Assignment(
        id=uuid4(),
        attempt_id=uuid4(),
        worker_id=worker.id,
        status=AssignmentStatus.CREATED,
    )
    assignment.worker = worker

    mock_session = AsyncMock(spec=AsyncSession)
    delivery_client = AsyncMock(spec=AssignmentDeliveryClient)
    req = httpx.Request("POST", "http://orig-worker.internal:8001/assignments")
    delivery_client.deliver.side_effect = httpx.ConnectError("Worker down", request=req)

    scheduler = Scheduler(session=mock_session, delivery_client=delivery_client)
    scheduler.get_job_assignment = AsyncMock(return_value=assignment)  # type: ignore[method-assign]
    scheduler.reap_expired_workers = AsyncMock(return_value=[])  # type: ignore[method-assign]

    job_result = Mock()
    job_result.scalar_one_or_none.return_value = job
    mock_session.execute.return_value = job_result

    processor = SchedulerEventProcessor(scheduler=scheduler)
    consumer = AsyncMock(spec=SchedulerEventConsumer)
    consumer.consume_pending.return_value = [("msg-redeliver", {"event_type": "JOB_CREATED", "job_id": str(job.id)})]

    runner = SchedulerRunner(consumer=consumer, processor=processor)

    with pytest.raises(httpx.ConnectError, match="Worker down"):
        await runner.run_once()

    # Consumer acknowledge MUST NOT be called
    consumer.acknowledge.assert_not_called()
    # No DB mutations
    mock_session.add.assert_not_called()
    mock_session.commit.assert_not_called()


# ── Test 10: Checkpoint 5 — Delivery success acknowledges Redis event ──


@pytest.mark.asyncio
async def test_recovered_assigned_job_delivery_success_acknowledges_redis() -> None:
    """When redelivery succeeds, runner acknowledges the Redis event."""
    worker = Worker(
        id=uuid4(),
        name="orig-worker",
        version="0.1.0",
        status=WorkerStatus.READY,
        cpu_capacity=4,
        memory_capacity_mb=4096,
        gpu_capacity=0,
        capabilities=[],
        address="http://orig-worker.internal:8001",
    )
    job = Job(
        id=uuid4(),
        name="assigned-job",
        image="python:3.12",
        command=["python"],
        status=JobStatus.ASSIGNED,
    )
    assignment = Assignment(
        id=uuid4(),
        attempt_id=uuid4(),
        worker_id=worker.id,
        status=AssignmentStatus.CREATED,
    )
    assignment.worker = worker

    mock_session = AsyncMock(spec=AsyncSession)
    delivery_client = AsyncMock(spec=AssignmentDeliveryClient)

    scheduler = Scheduler(session=mock_session, delivery_client=delivery_client)
    scheduler.get_job_assignment = AsyncMock(return_value=assignment)  # type: ignore[method-assign]
    scheduler.reap_expired_workers = AsyncMock(return_value=[])  # type: ignore[method-assign]

    job_result = Mock()
    job_result.scalar_one_or_none.return_value = job
    mock_session.execute.return_value = job_result

    processor = SchedulerEventProcessor(scheduler=scheduler)
    consumer = AsyncMock(spec=SchedulerEventConsumer)
    consumer.consume_pending.return_value = [("msg-redeliver-ok", {"event_type": "JOB_CREATED", "job_id": str(job.id)})]

    runner = SchedulerRunner(consumer=consumer, processor=processor)
    await runner.run_once()

    delivery_client.deliver.assert_awaited_once_with(
        "http://orig-worker.internal:8001",
        assignment.id,
    )
    consumer.acknowledge.assert_awaited_once_with("msg-redeliver-ok")


# ── Test 11: Checkpoint 5 — Already DELIVERED assignment skips HTTP delivery ──


@pytest.mark.asyncio
async def test_recovered_assigned_job_already_delivered_skips_redelivery_and_acks() -> None:
    """If the existing assignment is already DELIVERED (or ACKNOWLEDGED), redelivery is skipped and event is ACKed."""
    worker = Worker(
        id=uuid4(),
        name="orig-worker",
        version="0.1.0",
        status=WorkerStatus.READY,
        cpu_capacity=4,
        memory_capacity_mb=4096,
        gpu_capacity=0,
        capabilities=[],
        address="http://orig-worker.internal:8001",
    )
    job = Job(
        id=uuid4(),
        name="assigned-job",
        image="python:3.12",
        command=["python"],
        status=JobStatus.ASSIGNED,
    )
    assignment = Assignment(
        id=uuid4(),
        attempt_id=uuid4(),
        worker_id=worker.id,
        status=AssignmentStatus.DELIVERED,  # Already delivered!
    )
    assignment.worker = worker

    mock_session = AsyncMock(spec=AsyncSession)
    delivery_client = AsyncMock(spec=AssignmentDeliveryClient)

    scheduler = Scheduler(session=mock_session, delivery_client=delivery_client)
    scheduler.get_job_assignment = AsyncMock(return_value=assignment)  # type: ignore[method-assign]
    scheduler.reap_expired_workers = AsyncMock(return_value=[])  # type: ignore[method-assign]

    job_result = Mock()
    job_result.scalar_one_or_none.return_value = job
    mock_session.execute.return_value = job_result

    processor = SchedulerEventProcessor(scheduler=scheduler)
    consumer = AsyncMock(spec=SchedulerEventConsumer)
    consumer.consume_pending.return_value = [("msg-already-delivered", {"event_type": "JOB_CREATED", "job_id": str(job.id)})]

    runner = SchedulerRunner(consumer=consumer, processor=processor)
    await runner.run_once()

    delivery_client.deliver.assert_not_called()
    consumer.acknowledge.assert_awaited_once_with("msg-already-delivered")


# ── Test 12: Checkpoint 5 — End-to-end DB recovery integration ───────────────


@pytest.mark.asyncio
async def test_recovered_assigned_job_db_integration_redelivers_without_duplicates(
    session: AsyncSession,
    clean_database: None,
) -> None:
    """End-to-end DB test: A previously assigned job redelivers the existing assignment without duplicate records."""
    worker = Worker(
        id=uuid4(),
        name="integration-worker",
        version="0.1.0",
        status=WorkerStatus.READY,
        cpu_capacity=4,
        memory_capacity_mb=4096,
        gpu_capacity=0,
        capabilities=["python"],
        address="http://worker-db.internal:8001",
    )
    job = Job(
        id=uuid4(),
        name="integration-job",
        image="python:3.12",
        command=["python"],
        priority=10,
        cpu_required=1,
        memory_required_mb=512,
        gpu_required=0,
        required_capabilities=["python"],
        status=JobStatus.QUEUED,
    )
    session.add_all([worker, job])
    await session.commit()

    # Step 1: Schedule job with a failing delivery client (simulating crash or delivery failure)
    failing_client = AsyncMock(spec=AssignmentDeliveryClient)
    req = httpx.Request("POST", "http://worker-db.internal:8001/assignments")
    failing_client.deliver.side_effect = httpx.ConnectError("Connection refused", request=req)

    scheduler1 = Scheduler(session=session, delivery_client=failing_client)
    with pytest.raises(httpx.ConnectError):
        await scheduler1.schedule_job(job, worker)

    # Verify initial committed state: Job ASSIGNED, 1 Attempt, 1 Reservation, 1 Assignment
    persisted_job = await session.get(Job, job.id)
    assert persisted_job is not None
    assert persisted_job.status == JobStatus.ASSIGNED

    attempts = list((await session.execute(select(Attempt).where(Attempt.job_id == job.id))).scalars())
    assert len(attempts) == 1
    existing_attempt = attempts[0]

    reservations = list((await session.execute(select(Reservation).where(Reservation.attempt_id == existing_attempt.id))).scalars())
    assert len(reservations) == 1

    assignments = list((await session.execute(select(Assignment).where(Assignment.attempt_id == existing_attempt.id))).scalars())
    assert len(assignments) == 1
    existing_assignment = assignments[0]
    assert existing_assignment.status == AssignmentStatus.CREATED

    # Step 2: A recovered scheduler processes the pending event for this job
    working_client = AsyncMock(spec=AssignmentDeliveryClient)
    scheduler2 = Scheduler(session=session, delivery_client=working_client)

    recovered_assignment = await scheduler2.schedule_event_job(job.id)

    # Assert redelivery passed existing Assignment ID and persisted Worker address
    assert recovered_assignment is not None
    assert recovered_assignment.id == existing_assignment.id
    working_client.deliver.assert_awaited_once_with(
        "http://worker-db.internal:8001",
        existing_assignment.id,
    )

    # Assert NO duplicate Attempt, Reservation, or Assignment created in DB
    attempts_after = list((await session.execute(select(Attempt).where(Attempt.job_id == job.id))).scalars())
    assert len(attempts_after) == 1

    reservations_after = list((await session.execute(select(Reservation).where(Reservation.attempt_id == existing_attempt.id))).scalars())
    assert len(reservations_after) == 1

    assignments_after = list((await session.execute(select(Assignment).where(Assignment.attempt_id == existing_attempt.id))).scalars())
    assert len(assignments_after) == 1


@pytest.mark.asyncio
async def test_retry_delivery_and_replay_preserve_database_entities(
    session: AsyncSession, clean_database: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    sleep = AsyncMock()
    monkeypatch.setattr("forge.scheduler.service.asyncio.sleep", sleep)
    worker = Worker(
        id=uuid4(),
        name="retry-worker",
        version="1",
        status=WorkerStatus.READY,
        cpu_capacity=4,
        memory_capacity_mb=4096,
        gpu_capacity=0,
        capabilities=["python"],
        address="http://worker:8001",
    )
    job = Job(
        id=uuid4(),
        name="retry-job",
        image="python:3.12",
        command=["python"],
        cpu_required=1,
        memory_required_mb=128,
        gpu_required=0,
        required_capabilities=["python"],
        status=JobStatus.QUEUED,
    )
    session.add_all([worker, job])
    await session.commit()
    observations = []

    async def deliver(address, assignment_id):
        observations.append((address, assignment_id, session.in_transaction()))
        if len(observations) <= 2:
            raise httpx.ConnectError("temporary")

    client = Mock(deliver=AsyncMock(side_effect=deliver))
    scheduler = Scheduler(
        session, delivery_client=client, delivery_max_retries=2, delivery_retry_delay_seconds=0
    )
    assignment = await scheduler.schedule_job(job, worker)
    assert len(observations) == 3
    assert all(entry == ("http://worker:8001", assignment.id, False) for entry in observations)
    assert sleep.await_count == 2

    attempts = list(
        (await session.execute(select(Attempt).where(Attempt.job_id == job.id))).scalars()
    )
    reservations = list(
        (
            await session.execute(
                select(Reservation).where(Reservation.attempt_id == attempts[0].id)
            )
        ).scalars()
    )
    assignments = list(
        (
            await session.execute(select(Assignment).where(Assignment.attempt_id == attempts[0].id))
        ).scalars()
    )
    assert len(attempts) == len(reservations) == len(assignments) == 1

    client.deliver.side_effect = [httpx.ReadTimeout("temporary"), None]
    client.deliver.reset_mock()
    replayed = await scheduler.schedule_event_job(job.id)
    assert replayed.id == assignment.id
    assert [entry.args for entry in client.deliver.await_args_list] == [
        (worker.address, assignment.id),
        (worker.address, assignment.id),
    ]
    assert (
        len(
            list((await session.execute(select(Attempt).where(Attempt.job_id == job.id))).scalars())
        )
        == 1
    )
    assert (
        len(
            list(
                (
                    await session.execute(
                        select(Reservation).where(Reservation.attempt_id == attempts[0].id)
                    )
                ).scalars()
            )
        )
        == 1
    )
    assert (
        len(
            list(
                (
                    await session.execute(
                        select(Assignment).where(Assignment.attempt_id == attempts[0].id)
                    )
                ).scalars()
            )
        )
        == 1
    )
