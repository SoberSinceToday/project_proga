"""Authenticated, scoped interfaces to host execution and the orchestration API."""

import json
from typing import Literal
from uuid import UUID

import httpx
from pydantic import BaseModel, ValidationError

from infrastructure.spec import Command, Health, Scope
from orchestrator.models import ExecutionResult


class PeerError(Exception):
    """A retryable transport or validation failure from a peer."""


class RemoteTask(BaseModel):
    """Only identifiers and state are consumed from the orchestrator snapshot."""

    id: UUID
    status: str


class Decision(BaseModel):
    """A typed advisory action from the incident model."""

    action: Literal["restart", "escalate"]


class DiagnosticModel:
    """Optional OpenRouter-compatible classifier using technical observations only."""

    def __init__(
        self, client: httpx.AsyncClient, endpoint: str, key: str, model: str
    ) -> None:
        """Configure the replaceable model independently of operational commands."""
        self.client = client
        self.url = endpoint.rstrip("/") + "/chat/completions"
        self.headers = {"Authorization": f"Bearer {key}"}
        self.model = model

    async def assess(self, health: Health, attempts: int) -> Decision:
        """Inspect categorical runtime, HTTPS, and log observations."""
        try:
            response = await self.client.post(
                self.url,
                headers=self.headers,
                json={
                    "model": self.model,
                    "response_format": {"type": "json_object"},
                    "messages": [
                        {
                            "role": "system",
                            "content": (
                                'Return {"action":"restart"} or {"action":"escalate"}. '
                                "Restart stopped runtimes. Escalate repeated HTTPS outages while the runtime stays running."
                            ),
                        },
                        {
                            "role": "user",
                            "content": json.dumps(
                                {
                                    "running": health.running,
                                    "healthy": health.healthy,
                                    "error_lines": health.error_lines,
                                    "attempts": attempts,
                                }
                            ),
                        },
                    ],
                },
            )
            response.raise_for_status()
            return Decision.model_validate_json(
                response.json()["choices"][0]["message"]["content"]
            )
        except (httpx.HTTPError, ValueError, KeyError, IndexError, TypeError) as error:
            raise PeerError("Diagnostic model unavailable") from error


class Peers:
    """Keep remote addresses fixed in configuration and scope each request."""

    def __init__(
        self,
        client: httpx.AsyncClient,
        host: str,
        orchestrator: str,
        worker_token: str,
        gateway_token: str,
    ) -> None:
        """Initialize separate peer and cabinet-gateway credentials."""
        self.client = client
        self.host = host.rstrip("/")
        self.orchestrator = orchestrator.rstrip("/")
        self.host_auth = {"Authorization": f"Bearer {worker_token}"}
        self.gateway_auth = {"Authorization": f"Bearer {gateway_token}"}

    async def health(self, scope: Scope) -> Health:
        """Obtain sanitized runtime, HTTPS and log observations."""
        try:
            response = await self.client.get(
                f"{self.host}/projects/{scope.business_id}/{scope.project_id}/health",
                headers=self.host_auth,
            )
            response.raise_for_status()
            return Health.model_validate(response.json())
        except (httpx.HTTPError, ValidationError, ValueError) as error:
            raise PeerError("Host diagnostics unavailable") from error

    async def execute(self, operation: UUID, command: Command) -> ExecutionResult:
        """Reconcile a scoped host command by ID before sending the original request."""
        path = f"{self.host}/operations/{operation}"
        try:
            response = await self.client.get(path, headers=self.host_auth)
            if response.status_code == 404:
                response = await self.client.put(
                    path, headers=self.host_auth, json=command.model_dump(mode="json")
                )
            response.raise_for_status()
            return ExecutionResult.model_validate(response.json())
        except (httpx.HTTPError, ValueError) as error:
            raise PeerError("Host command outcome unavailable") from error

    async def agent_task(
        self,
        operation: UUID,
        scope: Scope,
        actor: str,
        request: str,
        task_id: UUID | None,
    ) -> RemoteTask:
        """Start once through the existing task API and query an already submitted task."""
        headers = self.gateway_auth | {
            "X-Business-Id": scope.business_id,
            "X-Actor-Id": actor,
            "Idempotency-Key": operation.hex,
        }
        try:
            if task_id:
                response = await self.client.get(
                    f"{self.orchestrator}/tasks/{task_id}", headers=headers
                )
            else:
                response = await self.client.post(
                    f"{self.orchestrator}/tasks",
                    headers=headers,
                    json={
                        "project_id": scope.project_id,
                        "request": request,
                    },
                )
            response.raise_for_status()
            return RemoteTask.model_validate(response.json())
        except (httpx.HTTPError, ValueError) as error:
            raise PeerError("Agent task unavailable") from error

    async def events(
        self, scope: Scope, task_id: UUID, after: int
    ) -> list[dict[str, object]]:
        """Fetch a bounded page from the verified release's originating task."""
        try:
            response = await self.client.get(
                f"{self.orchestrator}/tasks/{task_id}/events",
                headers=self.gateway_auth | {"X-Business-Id": scope.business_id},
                params={"after": after, "limit": 100},
            )
            response.raise_for_status()
            return [dict(item) for item in response.json()]
        except (httpx.HTTPError, ValueError, TypeError) as error:
            raise PeerError("Task event stream unavailable") from error
