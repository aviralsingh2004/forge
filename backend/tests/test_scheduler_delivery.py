from unittest.mock import AsyncMock, Mock
from uuid import UUID

import httpx
import pytest

from forge.scheduler.delivery import AssignmentDeliveryClient

ASSIGNMENT_ID = UUID("00000000-0000-0000-0000-000000000001")


class FakeResponse:
    def __init__(self, status_code: int = 200) -> None:
        self.status_code = status_code
        self.raise_for_status = Mock()
        if status_code >= 400:
            request = httpx.Request("POST", "http://worker:9000/assignments")
            response = httpx.Response(status_code, request=request)
            self.raise_for_status.side_effect = httpx.HTTPStatusError(
                f"HTTP {status_code}", request=request, response=response
            )


class AsyncClientContext:
    def __init__(self, response: FakeResponse | None = None, side_effect: Exception | None = None) -> None:
        self.entered = False
        self.exited = False
        if side_effect is not None:
            self.post = AsyncMock(side_effect=side_effect)
        else:
            self.post = AsyncMock(return_value=response or FakeResponse())

    async def __aenter__(self) -> "AsyncClientContext":
        self.entered = True
        return self

    async def __aexit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.exited = True


# ── Test 1: Successful delivery ───────────────────────────────────────────


@pytest.mark.asyncio
async def test_deliver_posts_to_correct_url_with_json_payload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    response = FakeResponse(200)
    client_ctx = AsyncClientContext(response)
    monkeypatch.setattr("forge.scheduler.delivery.httpx.AsyncClient", lambda **kwargs: client_ctx)

    delivery_client = AssignmentDeliveryClient()
    await delivery_client.deliver("http://worker:9000", ASSIGNMENT_ID)

    client_ctx.post.assert_awaited_once_with(
        "http://worker:9000/assignments",
        json={"assignment_id": str(ASSIGNMENT_ID)},
    )
    response.raise_for_status.assert_called_once()
    assert client_ctx.entered is True
    assert client_ctx.exited is True


# ── Test 2: Trailing slash normalization ──────────────────────────────────


@pytest.mark.asyncio
async def test_deliver_normalizes_trailing_slash(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    response = FakeResponse(200)
    client_ctx = AsyncClientContext(response)
    monkeypatch.setattr("forge.scheduler.delivery.httpx.AsyncClient", lambda **kwargs: client_ctx)

    delivery_client = AssignmentDeliveryClient()
    await delivery_client.deliver("http://worker:9000/", ASSIGNMENT_ID)

    client_ctx.post.assert_awaited_once_with(
        "http://worker:9000/assignments",
        json={"assignment_id": str(ASSIGNMENT_ID)},
    )


# ── Test 3: HTTP failure ──────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_deliver_raises_on_http_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    response = FakeResponse(500)
    client_ctx = AsyncClientContext(response)
    monkeypatch.setattr("forge.scheduler.delivery.httpx.AsyncClient", lambda **kwargs: client_ctx)

    delivery_client = AssignmentDeliveryClient()
    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        await delivery_client.deliver("http://worker:9000", ASSIGNMENT_ID)

    assert exc_info.value.response.status_code == 500


# ── Test 4: Connection/transport failure ───────────────────────────────────


@pytest.mark.asyncio
async def test_deliver_propagates_transport_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    request = httpx.Request("POST", "http://worker:9000/assignments")
    connect_error = httpx.ConnectError("Connection refused", request=request)
    client_ctx = AsyncClientContext(side_effect=connect_error)
    monkeypatch.setattr("forge.scheduler.delivery.httpx.AsyncClient", lambda **kwargs: client_ctx)

    delivery_client = AssignmentDeliveryClient()
    with pytest.raises(httpx.ConnectError):
        await delivery_client.deliver("http://worker:9000", ASSIGNMENT_ID)


# ── Test 5: Timeout configuration ─────────────────────────────────────────


@pytest.mark.asyncio
async def test_deliver_passes_configured_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured_kwargs: dict[str, object] = {}

    def mock_async_client(**kwargs: object) -> AsyncClientContext:
        captured_kwargs.update(kwargs)
        return AsyncClientContext(FakeResponse(200))

    monkeypatch.setattr("forge.scheduler.delivery.httpx.AsyncClient", mock_async_client)

    delivery_client = AssignmentDeliveryClient(timeout_seconds=25.0)
    await delivery_client.deliver("http://worker:9000", ASSIGNMENT_ID)

    assert captured_kwargs.get("timeout") == 25.0


# ── Test 6: Missing/invalid worker address ─────────────────────────────────


@pytest.mark.asyncio
async def test_deliver_rejects_missing_or_invalid_address() -> None:
    delivery_client = AssignmentDeliveryClient()

    with pytest.raises(ValueError, match="Worker address must not be empty or None"):
        await delivery_client.deliver(None, ASSIGNMENT_ID)

    with pytest.raises(ValueError, match="Worker address must not be empty or None"):
        await delivery_client.deliver("", ASSIGNMENT_ID)

    with pytest.raises(ValueError, match="Worker address must not be empty or None"):
        await delivery_client.deliver("   ", ASSIGNMENT_ID)

    with pytest.raises(ValueError, match="Invalid worker address"):
        await delivery_client.deliver("not-a-valid-url", ASSIGNMENT_ID)

    with pytest.raises(ValueError, match="Invalid worker address"):
        await delivery_client.deliver("ftp://worker:9000", ASSIGNMENT_ID)

