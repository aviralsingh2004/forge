import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import HTTPException
from sqlalchemy import select, text

import test_worker_reaper as reaper_fixtures
from forge.api.attempts import update_attempt_status
from forge.api.schemas.workers import (
    AssignmentRequest,
    AttemptStatusRequest,
    WorkerHeartbeatRequest,
)
from forge.api.workers import acknowledge_assignment, deliver_assignment, worker_heartbeat
from forge.db.models import (
    Assignment,
    AssignmentStatus,
    Attempt,
    AttemptStatus,
    Job,
    JobEvent,
    JobStatus,
    Reservation,
    ReservationStatus,
    Worker,
    WorkerStatus,
)
from forge.db.session import AsyncSessionFactory
from forge.scheduler.service import Scheduler

clean_database = reaper_fixtures.clean_database
session = reaper_fixtures.session


async def make_records():
    now = datetime.now(UTC)
    worker = Worker(
        id=uuid4(),
        name=f"race-{uuid4()}",
        version="1",
        cpu_capacity=4,
        memory_capacity_mb=1024,
        gpu_capacity=0,
        capabilities=[],
        status=WorkerStatus.READY,
        last_heartbeat_at=now - timedelta(seconds=90),
    )
    job = Job(
        id=uuid4(),
        name="race-job",
        image="alpine",
        command=["true"],
        priority=1,
        cpu_required=1,
        memory_required_mb=32,
        gpu_required=0,
        required_capabilities=[],
        status=JobStatus.ASSIGNED,
    )
    attempt = Attempt(
        id=uuid4(),
        job_id=job.id,
        worker_id=worker.id,
        attempt_number=1,
        status=AttemptStatus.RUNNING,
    )
    assignment = Assignment(
        id=uuid4(), attempt_id=attempt.id, worker_id=worker.id, status=AssignmentStatus.CREATED
    )
    reservation = Reservation(
        id=uuid4(),
        worker_id=worker.id,
        attempt_id=attempt.id,
        cpu_reserved=1,
        memory_reserved_mb=32,
        gpu_reserved=0,
        status=ReservationStatus.ACTIVE,
    )
    async with AsyncSessionFactory() as db:
        db.add_all([worker, job, attempt, assignment, reservation])
        await db.commit()
    return worker.id, job.id, attempt.id, assignment.id, reservation.id


async def wait_for_blocker(observer, waiter_pid, blocker_pid):
    async def poll():
        while True:
            blockers = await observer.scalar(
                text("SELECT pg_blocking_pids(:pid)"), {"pid": waiter_pid}
            )
            if blocker_pid in blockers:
                return
            await asyncio.sleep(0.01)

    await asyncio.wait_for(poll(), timeout=10)


async def cancel_task(task):
    if not task.done():
        task.cancel()
    await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("winner", ["reaper", "heartbeat"])
async def test_heartbeat_and_reaper_serialize(clean_database, winner):
    worker_id, _, attempt_id, assignment_id, reservation_id = await make_records()
    heartbeat = WorkerHeartbeatRequest(cpu_usage=0, memory_usage_mb=0, gpu_usage=0)
    async with (
        AsyncSessionFactory() as owner,
        AsyncSessionFactory() as waiter,
        AsyncSessionFactory() as observer,
    ):
        owner_pid = await owner.scalar(text("SELECT pg_backend_pid()"))
        waiter_pid = await waiter.scalar(text("SELECT pg_backend_pid()"))
        await owner.execute(select(Worker).where(Worker.id == worker_id).with_for_update())
        if winner == "reaper":
            task = asyncio.create_task(worker_heartbeat(worker_id, heartbeat, waiter))
        else:
            task = asyncio.create_task(Scheduler(waiter).reap_expired_workers())
        try:
            await wait_for_blocker(observer, waiter_pid, owner_pid)
            if winner == "reaper":
                await Scheduler(owner).reap_expired_workers()
            else:
                await worker_heartbeat(worker_id, heartbeat, owner)
            await asyncio.wait_for(task, timeout=10)
        finally:
            await cancel_task(task)
    async with AsyncSessionFactory() as fresh:
        worker = await fresh.get(Worker, worker_id)
        attempt = await fresh.get(Attempt, attempt_id)
        assignment = await fresh.get(Assignment, assignment_id)
        reservation = await fresh.get(Reservation, reservation_id)
        if winner == "reaper":
            assert worker.status == WorkerStatus.OFFLINE
            assert attempt.status == AttemptStatus.FAILED
            assert assignment.status == AssignmentStatus.FAILED
            assert reservation.status == ReservationStatus.RELEASED
        else:
            assert worker.status == WorkerStatus.READY
            assert attempt.status == AttemptStatus.RUNNING
            assert assignment.status == AssignmentStatus.CREATED
            assert reservation.status == ReservationStatus.ACTIVE


@pytest.mark.asyncio
@pytest.mark.parametrize("winner", ["reaper", "status"])
async def test_attempt_status_and_reaper_serialize(clean_database, winner):
    worker_id, _, attempt_id, _, reservation_id = await make_records()
    request = AttemptStatusRequest(
        status=AttemptStatus.SUCCEEDED, exit_code=0, error_message="late"
    )
    recovered_at = datetime.now(UTC)
    preserved_finish = None
    preserved_release = None
    async with (
        AsyncSessionFactory() as owner,
        AsyncSessionFactory() as waiter,
        AsyncSessionFactory() as observer,
    ):
        owner_pid = await owner.scalar(text("SELECT pg_backend_pid()"))
        waiter_pid = await waiter.scalar(text("SELECT pg_backend_pid()"))
        if winner == "reaper":
            await owner.execute(select(Worker).where(Worker.id == worker_id).with_for_update())
        await owner.execute(select(Attempt).where(Attempt.id == attempt_id).with_for_update())
        if winner == "reaper":
            task = asyncio.create_task(update_attempt_status(attempt_id, request, waiter))
        else:
            task = asyncio.create_task(Scheduler(waiter).reap_expired_workers())
        try:
            await wait_for_blocker(observer, waiter_pid, owner_pid)
            if winner == "reaper":
                await Scheduler(owner).reap_expired_workers(now=recovered_at)
                with pytest.raises(HTTPException) as exc:
                    await asyncio.wait_for(task, timeout=10)
                assert exc.value.status_code == 409
            else:
                response = await update_attempt_status(attempt_id, request, owner)
                preserved_finish = response.finished_at
                preserved_release = (await owner.get(Reservation, reservation_id)).released_at
                await owner.rollback()
                await asyncio.wait_for(task, timeout=10)
        finally:
            await cancel_task(task)
    async with AsyncSessionFactory() as fresh:
        attempt = await fresh.get(Attempt, attempt_id)
        reservation = await fresh.get(Reservation, reservation_id)
        assert attempt.status == (
            AttemptStatus.FAILED if winner == "reaper" else AttemptStatus.SUCCEEDED
        )
        assert attempt.exit_code == (None if winner == "reaper" else 0)
        assert attempt.error_message == (None if winner == "reaper" else "late")
        assert attempt.finished_at == (recovered_at if winner == "reaper" else preserved_finish)
        assert reservation.status == ReservationStatus.RELEASED
        if winner == "status":
            assert reservation.released_at == preserved_release


@pytest.mark.asyncio
@pytest.mark.parametrize("winner", ["reaper", "endpoint"])
@pytest.mark.parametrize("operation", ["deliver", "acknowledge"])
async def test_assignment_and_reaper_serialize(clean_database, winner, operation):
    worker_id, _, attempt_id, assignment_id, _ = await make_records()
    if operation == "acknowledge":
        async with AsyncSessionFactory() as setup:
            assignment = await setup.get(Assignment, assignment_id)
            assignment.status = AssignmentStatus.DELIVERED
            await setup.commit()

    async def endpoint(db):
        if operation == "deliver":
            return await deliver_assignment(
                worker_id, AssignmentRequest(assignment_id=assignment_id), db
            )
        return await acknowledge_assignment(worker_id, assignment_id, db)

    async with (
        AsyncSessionFactory() as owner,
        AsyncSessionFactory() as waiter,
        AsyncSessionFactory() as observer,
    ):
        owner_pid = await owner.scalar(text("SELECT pg_backend_pid()"))
        waiter_pid = await waiter.scalar(text("SELECT pg_backend_pid()"))
        await owner.execute(select(Worker).where(Worker.id == worker_id).with_for_update())
        task = asyncio.create_task(
            endpoint(waiter) if winner == "reaper" else Scheduler(waiter).reap_expired_workers()
        )
        try:
            await wait_for_blocker(observer, waiter_pid, owner_pid)
            if winner == "reaper":
                await Scheduler(owner).reap_expired_workers()
                with pytest.raises(HTTPException) as exc:
                    await asyncio.wait_for(task, timeout=10)
                assert exc.value.status_code == 409
            else:
                await endpoint(owner)
                await asyncio.wait_for(task, timeout=10)
        finally:
            await cancel_task(task)
    async with AsyncSessionFactory() as fresh:
        assert (await fresh.get(Assignment, assignment_id)).status == AssignmentStatus.FAILED
        assert (await fresh.get(Attempt, attempt_id)).status == AttemptStatus.FAILED


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["exception", "cancellation"])
async def test_batch_recovery_failure_rolls_back_all_workers(clean_database, failure):
    records = [await make_records(), await make_records()]
    async with AsyncSessionFactory() as db:
        original_execute = db.execute
        attempt_queries = 0

        async def fail_second_attempt_query(statement, *args, **kwargs):
            nonlocal attempt_queries
            if "FROM attempts" in str(statement):
                attempt_queries += 1
                if attempt_queries == 2:
                    if failure == "cancellation":
                        raise asyncio.CancelledError()
                    raise RuntimeError("injected recovery failure")
            return await original_execute(statement, *args, **kwargs)

        db.execute = fail_second_attempt_query
        expected = asyncio.CancelledError if failure == "cancellation" else RuntimeError
        with pytest.raises(expected):
            await Scheduler(db).reap_expired_workers()
        assert not db.in_transaction()
    async with AsyncSessionFactory() as fresh:
        for worker_id, _, attempt_id, assignment_id, reservation_id in records:
            assert (await fresh.get(Worker, worker_id)).status == WorkerStatus.READY
            assert (await fresh.get(Attempt, attempt_id)).status == AttemptStatus.RUNNING
            assert (await fresh.get(Assignment, assignment_id)).status == AssignmentStatus.CREATED
            assert (await fresh.get(Reservation, reservation_id)).status == ReservationStatus.ACTIVE


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "state", [AssignmentStatus.COMPLETED, AssignmentStatus.FAILED, AssignmentStatus.CANCELLED]
)
async def test_terminal_assignment_preserved_when_attempt_recovers(clean_database, state):
    _, job_id, attempt_id, assignment_id, reservation_id = await make_records()
    timestamp = datetime.now(UTC) - timedelta(minutes=1)
    async with AsyncSessionFactory() as setup:
        assignment = await setup.get(Assignment, assignment_id)
        assignment.status = state
        assignment.completed_at = timestamp
        await setup.commit()
    async with AsyncSessionFactory() as db:
        await Scheduler(db).reap_expired_workers()
    async with AsyncSessionFactory() as fresh:
        assignment = await fresh.get(Assignment, assignment_id)
        assert (assignment.status, assignment.completed_at) == (state, timestamp)
        assert (await fresh.get(Attempt, attempt_id)).status == AttemptStatus.FAILED
        assert (await fresh.get(Reservation, reservation_id)).status == ReservationStatus.RELEASED
        assert (await fresh.get(Job, job_id)).status == JobStatus.ASSIGNED


@pytest.mark.asyncio
async def test_missing_assignment_and_expiry_boundary(clean_database):
    now = datetime.now(UTC)
    worker_id, _, attempt_id, assignment_id, _ = await make_records()
    async with AsyncSessionFactory() as setup:
        await setup.delete(await setup.get(Assignment, assignment_id))
        worker = await setup.get(Worker, worker_id)
        worker.last_heartbeat_at = now - timedelta(seconds=30)
        await setup.commit()
    async with AsyncSessionFactory() as db:
        assert await Scheduler(db).reap_expired_workers(now=now) == []
        assert not db.in_transaction()
        await Scheduler(db).reap_expired_workers(now=now + timedelta(microseconds=1))
    async with AsyncSessionFactory() as fresh:
        assert (await fresh.get(Worker, worker_id)).status == WorkerStatus.OFFLINE
        assert (await fresh.get(Attempt, attempt_id)).status == AttemptStatus.FAILED


@pytest.mark.asyncio
async def test_assignment_owned_by_other_worker_is_untouched(clean_database):
    _, _, attempt_id, assignment_id, _ = await make_records()
    other_id = uuid4()
    async with AsyncSessionFactory() as setup:
        setup.add(
            Worker(
                id=other_id,
                name=f"other-{other_id}",
                version="1",
                cpu_capacity=1,
                memory_capacity_mb=100,
                gpu_capacity=0,
                capabilities=[],
                status=WorkerStatus.READY,
                last_heartbeat_at=datetime.now(UTC),
            )
        )
        assignment = await setup.get(Assignment, assignment_id)
        assignment.worker_id = other_id
        await setup.commit()
    async with AsyncSessionFactory() as db:
        await Scheduler(db).reap_expired_workers()
    async with AsyncSessionFactory() as fresh:
        assert (await fresh.get(Worker, other_id)).status == WorkerStatus.READY
        assert (await fresh.get(Assignment, assignment_id)).status == AssignmentStatus.CREATED
        assert (await fresh.get(Attempt, attempt_id)).status == AttemptStatus.FAILED


@pytest.mark.asyncio
async def test_stale_ready_allocation_rejected_after_offline_commit(clean_database):
    worker_id, job_id = uuid4(), uuid4()
    async with AsyncSessionFactory() as setup:
        setup.add(
            Worker(
                id=worker_id,
                name=f"stale-{worker_id}",
                version="1",
                cpu_capacity=4,
                memory_capacity_mb=1024,
                gpu_capacity=0,
                capabilities=[],
                status=WorkerStatus.READY,
            )
        )
        setup.add(
            Job(
                id=job_id,
                name="stale-job",
                image="alpine",
                command=["true"],
                priority=1,
                cpu_required=1,
                memory_required_mb=32,
                gpu_required=0,
                required_capabilities=[],
                status=JobStatus.QUEUED,
            )
        )
        await setup.commit()
    async with (
        AsyncSessionFactory() as owner,
        AsyncSessionFactory() as allocator,
        AsyncSessionFactory() as observer,
    ):
        worker = await allocator.get(Worker, worker_id)
        job = await allocator.get(Job, job_id)
        owner_pid = await owner.scalar(text("SELECT pg_backend_pid()"))
        allocator_pid = await allocator.scalar(text("SELECT pg_backend_pid()"))
        locked = await owner.scalar(select(Worker).where(Worker.id == worker_id).with_for_update())
        locked.status = WorkerStatus.OFFLINE
        delivery = AsyncMock()
        task = asyncio.create_task(
            Scheduler(allocator, delivery_client=delivery).schedule_job(job, worker)
        )
        try:
            await wait_for_blocker(observer, allocator_pid, owner_pid)
            await owner.commit()
            with pytest.raises(ValueError, match="Worker is no longer ready"):
                await asyncio.wait_for(task, timeout=10)
            assert not allocator.in_transaction()
            delivery.deliver.assert_not_awaited()
        finally:
            await cancel_task(task)
    async with AsyncSessionFactory() as fresh:
        assert (await fresh.get(Job, job_id)).status == JobStatus.QUEUED
        assert not (await fresh.scalars(select(Attempt).where(Attempt.job_id == job_id))).all()
        assert not (
            await fresh.scalars(select(Reservation).where(Reservation.worker_id == worker_id))
        ).all()
        assert not (
            await fresh.scalars(select(Assignment).where(Assignment.worker_id == worker_id))
        ).all()
        assert not (await fresh.scalars(select(JobEvent).where(JobEvent.job_id == job_id))).all()


@pytest.mark.asyncio
async def test_concurrent_heartbeats_timestamp_after_lock(clean_database, monkeypatch):
    from unittest.mock import Mock

    from forge.db.models import WorkerHeartbeat

    worker_id, _, _, _, _ = await make_records()
    earlier = datetime.now(UTC)
    later = earlier + timedelta(seconds=1)
    clock = Mock(wraps=datetime)
    clock.now.side_effect = [earlier, later]
    monkeypatch.setattr("forge.api.workers.datetime", clock)
    request = WorkerHeartbeatRequest(cpu_usage=0, memory_usage_mb=0, gpu_usage=0)
    async with (
        AsyncSessionFactory() as owner,
        AsyncSessionFactory() as waiter,
        AsyncSessionFactory() as observer,
    ):
        owner_pid = await owner.scalar(text("SELECT pg_backend_pid()"))
        waiter_pid = await waiter.scalar(text("SELECT pg_backend_pid()"))
        await owner.execute(select(Worker).where(Worker.id == worker_id).with_for_update())
        task = asyncio.create_task(worker_heartbeat(worker_id, request, waiter))
        try:
            await wait_for_blocker(observer, waiter_pid, owner_pid)
            assert clock.now.call_count == 0
            await worker_heartbeat(worker_id, request, owner)
            await asyncio.wait_for(task, timeout=10)
        finally:
            await cancel_task(task)
    async with AsyncSessionFactory() as fresh:
        assert (await fresh.get(Worker, worker_id)).last_heartbeat_at == later
        timestamps = list(
            (
                await fresh.scalars(
                    select(WorkerHeartbeat.timestamp)
                    .where(WorkerHeartbeat.worker_id == worker_id)
                    .order_by(WorkerHeartbeat.timestamp)
                )
            ).all()
        )
        assert timestamps == [earlier, later]


@pytest.mark.asyncio
async def test_multiple_expired_workers_recover_atomically_and_repeat_is_idempotent(clean_database):
    from forge.db.models import OutboxEvent

    records = [await make_records(), await make_records()]
    now = datetime.now(UTC)
    async with AsyncSessionFactory() as db:
        before_outbox = len(list((await db.scalars(select(OutboxEvent))).all()))
        result = await Scheduler(db).reap_expired_workers(now=now)
        assert {item.id for item in result} == {item[0] for item in records}
        assert await Scheduler(db).reap_expired_workers(now=now + timedelta(seconds=1)) == []
    async with AsyncSessionFactory() as fresh:
        assert len(list((await fresh.scalars(select(OutboxEvent))).all())) == before_outbox
        for worker_id, job_id, attempt_id, assignment_id, reservation_id in records:
            assert (await fresh.get(Worker, worker_id)).status == WorkerStatus.OFFLINE
            assert (await fresh.get(Job, job_id)).status == JobStatus.ASSIGNED
            attempt = await fresh.get(Attempt, attempt_id)
            reservation = await fresh.get(Reservation, reservation_id)
            assert (attempt.status, attempt.finished_at) == (AttemptStatus.FAILED, now)
            assert (await fresh.get(Assignment, assignment_id)).status == AssignmentStatus.FAILED
            assert (reservation.status, reservation.released_at) == (
                ReservationStatus.RELEASED,
                now,
            )
            assert (
                len((await fresh.scalars(select(Attempt).where(Attempt.job_id == job_id))).all())
                == 1
            )
            assert (
                len(
                    (
                        await fresh.scalars(
                            select(Assignment).where(Assignment.attempt_id == attempt_id)
                        )
                    ).all()
                )
                == 1
            )


@pytest.mark.asyncio
async def test_terminal_attempt_keeps_nonterminal_assignment_unchanged(clean_database):
    _, _, attempt_id, assignment_id, _ = await make_records()
    async with AsyncSessionFactory() as setup:
        attempt = await setup.get(Attempt, attempt_id)
        attempt.status = AttemptStatus.SUCCEEDED
        await setup.commit()
    async with AsyncSessionFactory() as db:
        await Scheduler(db).reap_expired_workers()
    async with AsyncSessionFactory() as fresh:
        assert (await fresh.get(Attempt, attempt_id)).status == AttemptStatus.SUCCEEDED
        assert (await fresh.get(Assignment, assignment_id)).status == AssignmentStatus.CREATED


@pytest.mark.asyncio
async def test_two_reapers_serialize_and_preserve_release_time(clean_database):
    worker_id, _, _, _, reservation_id = await make_records()
    first_time = datetime.now(UTC)
    async with (
        AsyncSessionFactory() as owner,
        AsyncSessionFactory() as waiter,
        AsyncSessionFactory() as observer,
    ):
        owner_pid = await owner.scalar(text("SELECT pg_backend_pid()"))
        waiter_pid = await waiter.scalar(text("SELECT pg_backend_pid()"))
        await owner.execute(select(Worker).where(Worker.id == worker_id).with_for_update())
        task = asyncio.create_task(
            Scheduler(waiter).reap_expired_workers(now=first_time + timedelta(seconds=1))
        )
        try:
            await wait_for_blocker(observer, waiter_pid, owner_pid)
            await Scheduler(owner).reap_expired_workers(now=first_time)
            assert await asyncio.wait_for(task, timeout=10) == []
        finally:
            await cancel_task(task)
    async with AsyncSessionFactory() as fresh:
        assert (await fresh.get(Reservation, reservation_id)).released_at == first_time


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "worker_status",
    [WorkerStatus.REGISTERING, WorkerStatus.BUSY, WorkerStatus.DRAINING, WorkerStatus.OFFLINE],
)
async def test_allocation_rejects_nonready_workers(clean_database, worker_status):
    worker_id, job_id = uuid4(), uuid4()
    async with AsyncSessionFactory() as setup:
        setup.add(
            Worker(
                id=worker_id,
                name=f"reject-{worker_id}",
                version="1",
                cpu_capacity=4,
                memory_capacity_mb=1024,
                gpu_capacity=0,
                capabilities=[],
                status=worker_status,
            )
        )
        setup.add(
            Job(
                id=job_id,
                name="reject-job",
                image="alpine",
                command=["true"],
                priority=1,
                cpu_required=1,
                memory_required_mb=32,
                gpu_required=0,
                required_capabilities=[],
                status=JobStatus.QUEUED,
            )
        )
        await setup.commit()
    async with AsyncSessionFactory() as db:
        worker, job = await db.get(Worker, worker_id), await db.get(Job, job_id)
        with pytest.raises(ValueError, match="Worker is no longer ready"):
            await Scheduler(db).schedule_job(job, worker)
        assert not db.in_transaction()


@pytest.mark.asyncio
async def test_allocation_failure_after_partial_writes_rolls_back(clean_database, monkeypatch):
    worker_id, job_id = uuid4(), uuid4()
    async with AsyncSessionFactory() as setup:
        setup.add(
            Worker(
                id=worker_id,
                name=f"partial-{worker_id}",
                version="1",
                cpu_capacity=4,
                memory_capacity_mb=1024,
                gpu_capacity=0,
                capabilities=[],
                status=WorkerStatus.READY,
            )
        )
        setup.add(
            Job(
                id=job_id,
                name="partial-job",
                image="alpine",
                command=["true"],
                priority=1,
                cpu_required=1,
                memory_required_mb=32,
                gpu_required=0,
                required_capabilities=[],
                status=JobStatus.QUEUED,
            )
        )
        await setup.commit()
    async with AsyncSessionFactory() as db:
        scheduler = Scheduler(db)

        async def fail(*args):
            raise RuntimeError("injected assignment failure")

        monkeypatch.setattr(scheduler, "create_assignment", fail)
        with pytest.raises(RuntimeError, match="injected"):
            await scheduler.schedule_job(await db.get(Job, job_id), await db.get(Worker, worker_id))
        assert not db.in_transaction()
    async with AsyncSessionFactory() as fresh:
        assert (await fresh.get(Job, job_id)).status == JobStatus.QUEUED
        assert not (await fresh.scalars(select(Attempt).where(Attempt.job_id == job_id))).all()
        assert not (
            await fresh.scalars(select(Reservation).where(Reservation.worker_id == worker_id))
        ).all()


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["deliver", "acknowledge"])
async def test_duplicate_assignment_endpoints_serialize(clean_database, operation):
    worker_id, _, _, assignment_id, _ = await make_records()
    if operation == "acknowledge":
        async with AsyncSessionFactory() as setup:
            assignment = await setup.get(Assignment, assignment_id)
            assignment.status = AssignmentStatus.DELIVERED
            await setup.commit()

    async def endpoint(db):
        if operation == "deliver":
            return await deliver_assignment(
                worker_id, AssignmentRequest(assignment_id=assignment_id), db
            )
        return await acknowledge_assignment(worker_id, assignment_id, db)

    async with (
        AsyncSessionFactory() as owner,
        AsyncSessionFactory() as waiter,
        AsyncSessionFactory() as observer,
    ):
        owner_pid = await owner.scalar(text("SELECT pg_backend_pid()"))
        waiter_pid = await waiter.scalar(text("SELECT pg_backend_pid()"))
        await owner.execute(select(Worker).where(Worker.id == worker_id).with_for_update())
        task = asyncio.create_task(endpoint(waiter))
        try:
            await wait_for_blocker(observer, waiter_pid, owner_pid)
            first = await endpoint(owner)
            first_time = first.delivered_at if operation == "deliver" else first.acknowledged_at
            with pytest.raises(HTTPException) as exc:
                await asyncio.wait_for(task, timeout=10)
            assert exc.value.status_code == 409
            assert not waiter.in_transaction()
        finally:
            await cancel_task(task)
    async with AsyncSessionFactory() as fresh:
        saved = await fresh.get(Assignment, assignment_id)
        assert saved.status == (
            AssignmentStatus.DELIVERED if operation == "deliver" else AssignmentStatus.ACKNOWLEDGED
        )
        assert (
            saved.delivered_at if operation == "deliver" else saved.acknowledged_at
        ) == first_time


@pytest.mark.asyncio
async def test_single_worker_recovers_multiple_attempts_assignments_and_reservations(
    clean_database,
):
    first, second = await make_records(), await make_records()
    worker_id = first[0]
    async with AsyncSessionFactory() as setup:
        other = await setup.get(Worker, second[0])
        other.last_heartbeat_at = datetime.now(UTC)
        (await setup.get(Attempt, second[2])).worker_id = worker_id
        (await setup.get(Assignment, second[3])).worker_id = worker_id
        (await setup.get(Reservation, second[4])).worker_id = worker_id
        await setup.commit()
    async with AsyncSessionFactory() as db:
        await Scheduler(db).reap_expired_workers()
    async with AsyncSessionFactory() as fresh:
        for _, _, attempt_id, assignment_id, reservation_id in [first, second]:
            assert (await fresh.get(Attempt, attempt_id)).status == AttemptStatus.FAILED
            assert (await fresh.get(Assignment, assignment_id)).status == AssignmentStatus.FAILED
            assert (
                await fresh.get(Reservation, reservation_id)
            ).status == ReservationStatus.RELEASED
        assert (await fresh.get(Worker, second[0])).status == WorkerStatus.READY
