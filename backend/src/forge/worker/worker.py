import asyncio
from uuid import UUID

from forge.worker.assignment_execution import AssignmentExecutor
from forge.worker.executor.base import ExecutionResult
from forge.worker.heartbeat import HeartbeatLoop
from forge.worker.registration import WorkerRegistrar, WorkerRegistration


class Worker:
    def __init__(
        self,
        registration: WorkerRegistration,
        registrar: WorkerRegistrar,
    ) -> None:
        self.registration = registration
        self.registrar = registrar
        self.assignment_executor: AssignmentExecutor | None = None
        self.heartbeat_loop: HeartbeatLoop | None = None
        self.id: UUID | None = None
        self._running_assignments: set[UUID] = set()
        self._completed_assignments: set[UUID] = set()
        self._assignment_lock = asyncio.Lock()

    async def register(self) -> None:
        response = await self.registrar.register(self.registration)
        self.id = UUID(response["id"])

    def initialize_runtime(
        self,
        assignment_executor: AssignmentExecutor,
        heartbeat_loop: HeartbeatLoop,
    ) -> None:
        if self.id is None:
            raise RuntimeError("Worker must be registered before runtime initialization")

        self.assignment_executor = assignment_executor
        self.heartbeat_loop = heartbeat_loop

    async def claim_assignment(self, assignment_id: UUID) -> bool:
        async with self._assignment_lock:
            if assignment_id in self._running_assignments:
                return False
            if assignment_id in self._completed_assignments:
                return False
            self._running_assignments.add(assignment_id)
            return True

    async def complete_assignment(self, assignment_id: UUID) -> None:
        async with self._assignment_lock:
            self._running_assignments.discard(assignment_id)
            self._completed_assignments.add(assignment_id)

    async def execute_assignment(self, assignment_id: UUID) -> ExecutionResult | None:
        if self.assignment_executor is None:
            raise RuntimeError("Worker runtime is not initialized")

        claimed = await self.claim_assignment(assignment_id)
        if not claimed:
            return None

        try:
            return await self.assignment_executor.execute(assignment_id)
        finally:
            await self.complete_assignment(assignment_id)

    async def run_heartbeat(self) -> None:
        if self.heartbeat_loop is None:
            raise RuntimeError("Worker runtime is not initialized")

        await self.heartbeat_loop.run()

    def stop(self) -> None:
        if self.heartbeat_loop is not None:
            self.heartbeat_loop.stop()
