from uuid import UUID

import httpx


class AssignmentDeliveryClient:
    def __init__(
        self,
        timeout_seconds: float = 10.0,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.timeout_seconds = timeout_seconds
        self._client = client

    async def deliver(
        self,
        worker_address: str | None,
        assignment_id: UUID,
    ) -> None:
        if worker_address is None or not worker_address.strip():
            raise ValueError("Worker address must not be empty or None")

        base_url = worker_address.strip().rstrip("/")
        if not (base_url.startswith("http://") or base_url.startswith("https://")):
            raise ValueError(
                f"Invalid worker address: '{worker_address}'. Must start with http:// or https://"
            )

        url = f"{base_url}/assignments"
        payload = {"assignment_id": str(assignment_id)}

        if self._client is not None:
            response = await self._client.post(url, json=payload)
            response.raise_for_status()
            return

        async with httpx.AsyncClient(timeout=self.timeout_seconds) as client:
            response = await client.post(url, json=payload)
            response.raise_for_status()

