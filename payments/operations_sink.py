"""Send durable, sanitized payment events to the private operations API."""

import httpx
from sqlalchemy.engine import RowMapping

OUTCOMES = {
    "create_started": ("mcp_call", "started"),
    "pending": ("mcp_call", "pending"),
    "issued": ("mcp_call", "succeeded"),
    "canceled": ("mcp_call", "cancelled"),
    "review": ("mcp_error", "pending"),
}


class OperationsSink:
    """Publish only fields accepted by the operations telemetry contract."""

    def __init__(
        self, client: httpx.AsyncClient, service_url: str, peer_token: str
    ) -> None:
        """Use a server-configured base URL and peer credential."""
        self.client = client
        self.url = service_url.rstrip("/") + "/events"
        self.headers = {"Authorization": f"Bearer {peer_token}"}

    async def publish(self, event: RowMapping) -> None:
        """Post a stable event ID so retries are deduplicated by operations."""
        kind, outcome = OUTCOMES[event["status"]]
        response = await self.client.post(
            self.url,
            headers=self.headers,
            timeout=10,
            json={
                "id": event["event_id"],
                "business_id": event["business"],
                "project_id": event["project"],
                "trace_id": event["trace_id"],
                "order_id": event["order_id"],
                "call_id": event["call_id"],
                "occurred_at": event["recorded_at"],
                "type": kind,
                "outcome": outcome,
            },
        )
        response.raise_for_status()
