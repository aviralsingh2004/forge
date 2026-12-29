import asyncio
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError

import test_scheduler_concurrency as concurrency_fixtures
from forge.db.models import (
    Assignment,
    AssignmentStatus,
    Attempt,
    AttemptStatus,
    Job,
    JobStatus,
    Worker,
)
from forge.scheduler.service import Scheduler

db_engine = concurrency_fixtures.db_engine
session_factory = concurrency_fixtures.session_factory
clean_database = concurrency_fixtures.clean_database


async def create_job_and_worker(session, prefix):
    worker = concurrency_fixtures._make_worker(name=f"{prefix}-worker-{uuid4().hex}")
    job = concurrency_fixtures._make_job(name=f"{prefix}-job-{uuid4().hex}", cpu_required=1)
    session.add_all([worker, job])
    await session.commit()
    return job, worker


async def add_attempts(session, job, worker, numbers):
    for number in numbers:
        session.add(
            Attempt(
                id=uuid4(),
                job_id=job.id,
                worker_id=worker.id,
                attempt_number=number,
                status=AttemptStatus.FAILED,
            )
        )
    await session.commit()


@pytest.mark.asyncio
@pytest.mark.parametrize("previous,expected", [([], 1), ([1], 2), ([1, 2], 3), ([1, 3], 4)])
async def test_next_attempt_uses_maximum_terminal_attempt(
    session_factory,
    clean_database,
    previous,
    expected,
):
    async with session_factory() as db:
        job, worker = await create_job_and_worker(db, "number")
        await add_attempts(db, job, worker, previous)
        assignment = await Scheduler(db).schedule_job(job, worker)
        attempt_id = assignment.attempt_id
    async with session_factory() as fresh:
        attempt = await fresh.get(Attempt, attempt_id)
        assert attempt.attempt_number == expected
        assert attempt.job_id == job.id


@pytest.mark.asyncio
async def test_attempt_numbering_is_scoped_to_job(session_factory, clean_database):
    async with session_factory() as db:
        first, worker = await create_job_and_worker(db, "first")
        second = concurrency_fixtures._make_job(name=f"second-{uuid4().hex}", cpu_required=1)
        db.add(second)
        await db.commit()
        await add_attempts(db, first, worker, [1, 2, 3])
        await add_attempts(db, second, worker, [1])
        assignment = await Scheduler(db).schedule_job(second, worker)
        attempt_id = assignment.attempt_id
    async with session_factory() as fresh:
        assert (await fresh.get(Attempt, attempt_id)).attempt_number == 2


@pytest.mark.asyncio
async def test_allocation_failure_rolls_back_new_attempt(session_factory, clean_database):
    async with session_factory() as db:
        job, worker = await create_job_and_worker(db, "rollback")
        await add_attempts(db, job, worker, [1])
        job_id = job.id
        scheduler = Scheduler(db)
        scheduler.create_assignment = AsyncMock(side_effect=RuntimeError("injected"))
        with pytest.raises(RuntimeError, match="injected"):
            await scheduler.schedule_job(job, worker)
        assert not db.in_transaction()
    async with session_factory() as fresh:
        numbers = list(
            (
                await fresh.scalars(select(Attempt.attempt_number).where(Attempt.job_id == job_id))
            ).all()
        )
        assert numbers == [1]
        assert (await fresh.get(Job, job_id)).status == JobStatus.QUEUED


@pytest.mark.asyncio
async def test_attempt_number_unique_constraint(session_factory, clean_database):
    async with session_factory() as db:
        job, worker = await create_job_and_worker(db, "unique")
        await add_attempts(db, job, worker, [1])
        db.add(
            Attempt(
                id=uuid4(),
                job_id=job.id,
                worker_id=worker.id,
                attempt_number=1,
                status=AttemptStatus.FAILED,
            )
        )
        with pytest.raises(IntegrityError):
            await db.flush()
        await db.rollback()


@pytest.mark.asyncio
async def test_assignment_recovery_uses_highest_attempt_number(session_factory, clean_database):
    async with session_factory() as db:
        job, worker = await create_job_and_worker(db, "replay")
        await add_attempts(db, job, worker, [1, 3])
        attempts = list((await db.scalars(select(Attempt).where(Attempt.job_id == job.id))).all())
        assignments = []
        for attempt in attempts:
            assignment = Assignment(
                id=uuid4(),
                attempt_id=attempt.id,
                worker_id=worker.id,
                status=AssignmentStatus.CREATED,
            )
            db.add(assignment)
            assignments.append((attempt.attempt_number, assignment.id))
        job.status = JobStatus.ASSIGNED
        worker.address = "http://worker:8001"
        await db.commit()
        delivery = AsyncMock()
        scheduler = Scheduler(db, delivery_client=delivery)
        selected = await scheduler.schedule_event_job(job.id)
        assert selected.id == max(assignments)[1]
        delivery.deliver.assert_awaited_once_with(worker.address, selected.id)


@pytest.mark.asyncio
async def test_competing_schedulers_on_same_job_are_serialized(session_factory, clean_database):
    async with session_factory() as setup:
        job, worker1 = await create_job_and_worker(setup, "race")
        worker2 = concurrency_fixtures._make_worker(name=f"race-other-{uuid4().hex}")
        setup.add(worker2)
        await setup.commit()
        await add_attempts(setup, job, worker1, [1])
        job_id, worker1_id, worker2_id = job.id, worker1.id, worker2.id
    async with (
        session_factory() as gate,
        session_factory() as first,
        session_factory() as second,
        session_factory() as observer,
    ):
        assert await gate.scalar(text("SHOW transaction_isolation")) == "read committed"
        gate_pid = await gate.scalar(text("SELECT pg_backend_pid()"))
        first_pid = await first.scalar(text("SELECT pg_backend_pid()"))
        second_pid = await second.scalar(text("SELECT pg_backend_pid()"))
        await gate.execute(select(Job).where(Job.id == job_id).with_for_update())
        job1, job2 = await first.get(Job, job_id), await second.get(Job, job_id)
        w1, w2 = await first.get(Worker, worker1_id), await second.get(Worker, worker2_id)
        tasks = [
            asyncio.create_task(Scheduler(first).schedule_job(job1, w1)),
            asyncio.create_task(Scheduler(second).schedule_job(job2, w2)),
        ]
        try:

            async def wait_for_both():
                while True:
                    one = await observer.scalar(
                        text("SELECT pg_blocking_pids(:pid)"), {"pid": first_pid}
                    )
                    two = await observer.scalar(
                        text("SELECT pg_blocking_pids(:pid)"), {"pid": second_pid}
                    )
                    if one and two and gate_pid in set(one + two):
                        return
                    if any(task.done() for task in tasks):
                        raise AssertionError(
                            "A scheduler ended before both lock waits were observed"
                        )
                    await asyncio.sleep(0.01)

            await asyncio.wait_for(wait_for_both(), timeout=10)
            await gate.commit()
            results = await asyncio.wait_for(
                asyncio.gather(*tasks, return_exceptions=True), timeout=10
            )
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        assert sum(isinstance(result, Assignment) for result in results) == 1
        failures = [result for result in results if isinstance(result, Exception)]
        assert len(failures) == 1
        assert isinstance(failures[0], ValueError)
        assert "no longer queued" in str(failures[0])
    async with session_factory() as fresh:
        numbers = list(
            (
                await fresh.scalars(
                    select(Attempt.attempt_number)
                    .where(Attempt.job_id == job_id)
                    .order_by(Attempt.attempt_number)
                )
            ).all()
        )
        assert numbers == [1, 2]
        assert (await fresh.get(Job, job_id)).status == JobStatus.ASSIGNED
