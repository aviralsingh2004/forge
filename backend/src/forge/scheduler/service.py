from datetime import UTC, datetime, timedelta
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import joinedload, selectinload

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
from forge.scheduler.delivery import AssignmentDeliveryClient


class Scheduler:
    def __init__(
        self,
        session: AsyncSession,
        heartbeat_timeout_seconds: int = 30,
        delivery_client: AssignmentDeliveryClient | None = None,
    ) -> None:
        self.session = session
        self.heartbeat_timeout_seconds = heartbeat_timeout_seconds
        self.delivery_client = delivery_client

    async def get_next_job(self) -> Job | None:
        result = await self.session.execute(
            select(Job)
            .where(Job.status == JobStatus.QUEUED)
            .order_by(
                Job.priority.desc(),
                Job.created_at.asc(),
            )
            .limit(1)
        )
        return result.scalar_one_or_none()

    async def get_ready_workers(self) -> list[Worker]:
        result = await self.session.execute(
            select(Worker)
            .where(Worker.status == WorkerStatus.READY)
            .options(selectinload(Worker.reservations))
        )
        return list(result.scalars().all())

    def filter_workers(
        self,
        job: Job,
        workers: list[Worker],
    ) -> list[Worker]:
        eligible_workers = []

        for worker in workers:
            available_cpu, available_memory_mb, available_gpu = self.get_available_resources(worker)

            if (
                available_cpu < job.cpu_required
                or available_memory_mb < job.memory_required_mb
                or available_gpu < job.gpu_required
            ):
                continue

            if not set(job.required_capabilities).issubset(worker.capabilities):
                continue

            eligible_workers.append(worker)

        return eligible_workers

    def score_worker(self, job: Job, worker: Worker) -> tuple[int, int, int]:
        available_cpu, available_memory_mb, available_gpu = self.get_available_resources(worker)

        return (
            available_cpu - job.cpu_required,
            available_memory_mb - job.memory_required_mb,
            available_gpu - job.gpu_required,
        )

    def select_worker(
        self,
        job: Job,
        workers: list[Worker],
    ) -> Worker | None:
        if not workers:
            return None

        return min(
            workers,
            key=lambda worker: self.score_worker(job, worker),
        )

    def get_available_resources(
        self,
        worker: Worker,
    ) -> tuple[int, int, int]:
        reserved_cpu = 0
        reserved_memory_mb = 0
        reserved_gpu = 0

        for reservation in worker.reservations:
            if reservation.status == ReservationStatus.ACTIVE:
                reserved_cpu += reservation.cpu_reserved
                reserved_memory_mb += reservation.memory_reserved_mb
                reserved_gpu += reservation.gpu_reserved

        return (
            worker.cpu_capacity - reserved_cpu,
            worker.memory_capacity_mb - reserved_memory_mb,
            worker.gpu_capacity - reserved_gpu,
        )

    async def create_attempt(self, job: Job, worker: Worker) -> Attempt:
        attempt = Attempt(
            job_id=job.id,
            worker_id=worker.id,
            attempt_number=1,
            status=AttemptStatus.CREATED,
        )

        self.session.add(attempt)
        await self.session.flush()

        return attempt

    async def create_reservation(
        self,
        job: Job,
        worker: Worker,
        attempt: Attempt,
    ) -> Reservation:
        reservation = Reservation(
            worker_id=worker.id,
            attempt_id=attempt.id,
            cpu_reserved=job.cpu_required,
            memory_reserved_mb=job.memory_required_mb,
            gpu_reserved=job.gpu_required,
            status=ReservationStatus.ACTIVE,
        )

        self.session.add(reservation)
        await self.session.flush()

        return reservation

    async def create_assignment(
        self,
        attempt: Attempt,
        worker: Worker,
    ) -> Assignment:
        assignment = Assignment(
            attempt_id=attempt.id,
            worker_id=worker.id,
            status=AssignmentStatus.CREATED,
        )

        self.session.add(assignment)
        await self.session.flush()

        return assignment

    def mark_job_assigned(self, job: Job) -> None:
        job.status = JobStatus.ASSIGNED

    async def lock_worker(self, worker: Worker) -> Worker:
        result = await self.session.execute(
            select(Worker)
            .where(Worker.id == worker.id)
            .options(selectinload(Worker.reservations))
            .execution_options(populate_existing=True)
            .with_for_update()
        )
        return result.scalar_one()

    def validate_worker_resources(self, job: Job, worker: Worker) -> bool:
        available_cpu, available_memory_mb, available_gpu = self.get_available_resources(worker)

        return (
            available_cpu >= job.cpu_required
            and available_memory_mb >= job.memory_required_mb
            and available_gpu >= job.gpu_required
            and set(job.required_capabilities).issubset(worker.capabilities)
        )

    async def schedule_job(self, job: Job, worker: Worker) -> Assignment:
        # Lock in a consistent order: Worker -> Job
        locked_worker = await self.lock_worker(worker)

        locked_job = await self.session.get(
            Job,
            job.id,
            with_for_update=True,
            populate_existing=True,
        )

        if locked_job is None:
            raise ValueError("Job not found")

        if locked_job.status != JobStatus.QUEUED:
            raise ValueError("Job is no longer queued")

        # Recalculate from active reservations after acquiring the Worker lock.
        if not self.validate_worker_resources(locked_job, locked_worker):
            raise ValueError("Worker no longer has sufficient resources")

        attempt = await self.create_attempt(
            locked_job,
            locked_worker,
        )

        await self.create_reservation(
            locked_job,
            locked_worker,
            attempt,
        )

        assignment = await self.create_assignment(
            attempt,
            locked_worker,
        )

        self.mark_job_assigned(locked_job)

        job_event = JobEvent(
            job_id=locked_job.id,
            attempt_id=attempt.id,
            event_type="JOB_ASSIGNED",
        )
        self.session.add(job_event)

        worker_address = locked_worker.address
        assignment_id = assignment.id

        await self.session.commit()

        if self.delivery_client is not None:
            await self.delivery_client.deliver(
                worker_address,
                assignment_id,
            )

        return assignment

    async def schedule_next_job(self) -> Assignment | None:
        job = await self.get_next_job()

        if job is None:
            return None

        workers = await self.get_ready_workers()
        eligible_workers = self.filter_workers(job, workers)
        worker = self.select_worker(job, eligible_workers)

        if worker is None:
            return None

        return await self.schedule_job(job, worker)

    async def get_job_assignment(self, job_id: UUID) -> Assignment | None:
        result = await self.session.execute(
            select(Assignment)
            .join(Attempt, Assignment.attempt_id == Attempt.id)
            .where(Attempt.job_id == job_id)
            .options(joinedload(Assignment.worker))
            .order_by(Attempt.attempt_number.desc())
            .limit(1)
        )
        return result.scalar_one_or_none()

    async def schedule_event_job(self, job_id: UUID) -> Assignment | None:
        """Schedule the specific job referenced by a Redis scheduling event.

        Returns:
            Assignment   — job was QUEUED and a worker was found; scheduling completed.
                           Or job was already ASSIGNED and existing assignment was redelivered
                           (or already delivered).
            None         — job is in a terminal or obsolete state (or QUEUED with no eligible worker);
                           caller may ACK the event safely.

        Raises:
            ValueError   — job_id does not exist in the database.
            RuntimeError — job is QUEUED but no eligible worker could be found.
        """
        result = await self.session.execute(select(Job).where(Job.id == job_id))
        job = result.scalar_one_or_none()

        if job is None:
            raise ValueError(f"Job {job_id} not found")

        if job.status == JobStatus.ASSIGNED:
            # Case 2: Job is already ASSIGNED because a previous scheduler committed.
            # Locate existing committed Assignment and redeliver if delivery has not completed.
            existing_assignment = await self.get_job_assignment(job.id)
            if existing_assignment is not None and isinstance(existing_assignment, Assignment):
                if existing_assignment.status == AssignmentStatus.CREATED:
                    worker_address = (
                        existing_assignment.worker.address
                        if existing_assignment.worker is not None
                        else None
                    )
                    assignment_id = existing_assignment.id
                    if self.delivery_client is not None:
                        await self.delivery_client.deliver(
                            worker_address,
                            assignment_id,
                        )
                return existing_assignment
            return None

        if job.status != JobStatus.QUEUED:
            # Case 3: Job is in a terminal or obsolete state (e.g. RUNNING, SUCCEEDED, FAILED, CANCELLED).
            # Event is obsolete — return None so caller can ACK the Redis message safely.
            return None

        # Case 1: Job is QUEUED — normal scheduling.
        workers = await self.get_ready_workers()
        eligible_workers = self.filter_workers(job, workers)
        worker = self.select_worker(job, eligible_workers)

        if worker is None:
            return None

        return await self.schedule_job(job, worker)

    async def reap_expired_workers(
        self,
        now: datetime | None = None,
        timeout_seconds: int | None = None,
    ) -> list[Worker]:
        """Detect workers whose heartbeat has expired, mark them OFFLINE, and release their ACTIVE reservations.

        Returns:
            list[Worker] — list of expired Worker instances that were reaped.
        """
        current_time = now if now is not None else datetime.now(UTC)
        timeout = (
            timeout_seconds
            if timeout_seconds is not None
            else self.heartbeat_timeout_seconds
        )
        cutoff = current_time - timedelta(seconds=timeout)

        result = await self.session.execute(
            select(Worker)
            .where(
                Worker.status != WorkerStatus.OFFLINE,
                func.coalesce(Worker.last_heartbeat_at, Worker.created_at) < cutoff,
            )
            .with_for_update()
        )
        expired_workers = list(result.scalars().all())

        if not expired_workers:
            return []

        for worker in expired_workers:
            worker.status = WorkerStatus.OFFLINE

            res_result = await self.session.execute(
                select(Reservation).where(
                    Reservation.worker_id == worker.id,
                    Reservation.status == ReservationStatus.ACTIVE,
                )
            )
            active_reservations = list(res_result.scalars().all())
            for reservation in active_reservations:
                reservation.status = ReservationStatus.RELEASED
                reservation.released_at = current_time

        try:
            await self.session.commit()
        except Exception:
            await self.session.rollback()
            raise

        return expired_workers
