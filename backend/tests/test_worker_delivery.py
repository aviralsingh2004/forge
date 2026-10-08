import asyncio
from unittest.mock import AsyncMock, Mock
from uuid import UUID

import httpx
import pytest

from forge.worker.assignment_details import AssignmentDetails
from forge.worker.assignment_execution import AssignmentExecutor
from forge.worker.executor.base import ExecutionRequest, ExecutionResult
from forge.worker.registration import WorkerRegistrar, WorkerRegistration
from forge.worker.server import create_worker_app
from forge.worker.worker import Worker

ASSIGNMENT_ID = UUID("00000000-0000-0000-0000-000000000001")
ATTEMPT_ID = UUID("00000000-0000-0000-0000-000000000002")
WORKER_ID = UUID("00000000-0000-0000-0000-000000000003")


def _registration() -> WorkerRegistration:
    return WorkerRegistration(
        name="test-worker",
        version="0.1.0",
        cpu_capacity=4,
        memory_capacity_mb=8192,
        gpu_capacity=0,
        capabilities=["docker"],
    )


def _worker() -> Worker:
    registrar = Mock(spec=WorkerRegistrar)
    return Worker(registration=_registration(), registrar=registrar)


def _details() -> AssignmentDetails:
    return AssignmentDetails(
        id=ASSIGNMENT_ID,
        attempt_id=ATTEMPT_ID,
        worker_id=WORKER_ID,
        image="python:3.12",
        command=["python", "script.py"],
        cpu_required=2,
        memory_required_mb=1024,
        gpu_required=0,
        timeout_seconds=None,
    )


def _request() -> ExecutionRequest:
    return ExecutionRequest(
        image="python:3.12",
        command=["python", "script.py"],
        cpu_required=2,
        memory_required_mb=1024,
        gpu_required=0,
        timeout_seconds=None,
    )


def _mock_assignment_executor(
    execute_side_effect: object = None,
) -> AssignmentExecutor:
    """Create an AssignmentExecutor with mocked internals."""
    details_client = Mock()
    request_builder = Mock()
    assignment_handler = Mock()
    lifecycle = Mock()
    details_client.get = AsyncMock(return_value=_details())
    request_builder.build = Mock(return_value=_request())
    assignment_handler.acknowledge = AsyncMock()
    if execute_side_effect is not None:
        lifecycle.execute = AsyncMock(side_effect=execute_side_effect)
    else:
        lifecycle.execute = AsyncMock(return_value=ExecutionResult(exit_code=0))
    executor = AssignmentExecutor(
        details_client, request_builder, assignment_handler, lifecycle
    )
    return executor


def _worker_with_executor(
    execute_side_effect: object = None,
) -> tuple[Worker, AssignmentExecutor]:
    """Create a Worker with a mocked AssignmentExecutor ready for use."""
    worker = _worker()
    worker.id = WORKER_ID
    executor = _mock_assignment_executor(execute_side_effect)
    heartbeat_loop = Mock()
    heartbeat_loop.run = AsyncMock()
    worker.initialize_runtime(executor, heartbeat_loop)
    return worker, executor


# ── Test 1: Sequential duplicate delivery ────────────────────────────────


@pytest.mark.asyncio
async def test_sequential_duplicate_delivery_executes_once() -> None:
    """A second sequential delivery of the same assignment should not execute again."""
    worker, executor = _worker_with_executor()

    result1 = await worker.execute_assignment(ASSIGNMENT_ID)
    result2 = await worker.execute_assignment(ASSIGNMENT_ID)

    assert result1 is not None
    assert result1.exit_code == 0
    assert result2 is None
    executor.lifecycle.execute.assert_awaited_once()


# ── Test 2: Concurrent duplicate delivery ────────────────────────────────


@pytest.mark.asyncio
async def test_concurrent_duplicate_delivery_executes_once() -> None:
    """Two concurrent deliveries of the same assignment should only execute once."""
    started = asyncio.Event()
    finish = asyncio.Event()

    async def slow_execute(*, attempt_id: UUID, request: ExecutionRequest) -> ExecutionResult:
        started.set()
        await finish.wait()
        return ExecutionResult(exit_code=0)

    worker, executor = _worker_with_executor()
    executor.lifecycle.execute = AsyncMock(side_effect=slow_execute)

    task1 = asyncio.create_task(worker.execute_assignment(ASSIGNMENT_ID))

    # Wait until the first execution has actually started.
    await started.wait()

    # Now deliver the same assignment concurrently — should be rejected.
    result2 = await worker.execute_assignment(ASSIGNMENT_ID)

    # Let the first execution finish.
    finish.set()
    result1 = await task1

    assert result1 is not None
    assert result1.exit_code == 0
    assert result2 is None
    executor.lifecycle.execute.assert_awaited_once()


# ── Test 3: Non-blocking POST /assignments ───────────────────────────────


@pytest.mark.asyncio
async def test_post_assignments_returns_before_execution_completes() -> None:
    """POST /assignments should return immediately without waiting for execution."""
    started = asyncio.Event()
    finish = asyncio.Event()

    async def slow_execute(*, attempt_id: UUID, request: ExecutionRequest) -> ExecutionResult:
        started.set()
        await finish.wait()
        return ExecutionResult(exit_code=0)

    worker, executor = _worker_with_executor()
    executor.lifecycle.execute = AsyncMock(side_effect=slow_execute)

    app = create_worker_app(worker)

    from httpx import ASGITransport, AsyncClient

    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.post(
            "/assignments",
            json={"assignment_id": str(ASSIGNMENT_ID)},
        )

    assert response.status_code == 200
    assert response.json() == {"status": "accepted"}

    # The background task may or may not have started yet. Let it finish cleanly.
    finish.set()
    # Give the event loop a chance to run the background task.
    await asyncio.sleep(0.05)


# ── Test 4: Completed assignment deduplication ───────────────────────────


@pytest.mark.asyncio
async def test_completed_assignment_not_executed_again() -> None:
    """After an assignment completes, a duplicate delivery should not re-execute."""
    worker, executor = _worker_with_executor()

    result1 = await worker.execute_assignment(ASSIGNMENT_ID)
    assert result1 is not None

    # Assignment is now completed.
    assert ASSIGNMENT_ID in worker._completed_assignments

    result2 = await worker.execute_assignment(ASSIGNMENT_ID)
    assert result2 is None
    executor.lifecycle.execute.assert_awaited_once()


# ── Test 5: HTTP 409 from acknowledge is tolerated ───────────────────────


@pytest.mark.asyncio
async def test_acknowledge_409_is_tolerated() -> None:
    """HTTP 409 from the acknowledge endpoint should be swallowed."""
    details_client = Mock()
    request_builder = Mock()
    assignment_handler = Mock()
    lifecycle = Mock()

    details_client.get = AsyncMock(return_value=_details())
    request_builder.build = Mock(return_value=_request())

    request = httpx.Request("POST", "http://forge.test/acknowledge")
    response = httpx.Response(409, request=request)
    assignment_handler.acknowledge = AsyncMock(
        side_effect=httpx.HTTPStatusError(
            "Conflict", request=request, response=response
        )
    )
    lifecycle.execute = AsyncMock(return_value=ExecutionResult(exit_code=0))

    executor = AssignmentExecutor(
        details_client, request_builder, assignment_handler, lifecycle
    )

    result = await executor.execute(ASSIGNMENT_ID)

    assert result.exit_code == 0
    lifecycle.execute.assert_awaited_once()


# ── Test 6: Non-409 acknowledge HTTP error propagates ────────────────────


@pytest.mark.asyncio
async def test_acknowledge_non_409_error_propagates() -> None:
    """HTTP errors other than 409 from the acknowledge endpoint should propagate."""
    details_client = Mock()
    request_builder = Mock()
    assignment_handler = Mock()
    lifecycle = Mock()

    details_client.get = AsyncMock(return_value=_details())
    request_builder.build = Mock(return_value=_request())

    request = httpx.Request("POST", "http://forge.test/acknowledge")
    response = httpx.Response(500, request=request)
    assignment_handler.acknowledge = AsyncMock(
        side_effect=httpx.HTTPStatusError(
            "Internal Server Error", request=request, response=response
        )
    )
    lifecycle.execute = AsyncMock()

    executor = AssignmentExecutor(
        details_client, request_builder, assignment_handler, lifecycle
    )

    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        await executor.execute(ASSIGNMENT_ID)

    assert exc_info.value.response.status_code == 500
    lifecycle.execute.assert_not_awaited()

