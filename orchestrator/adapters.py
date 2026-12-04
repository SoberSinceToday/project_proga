"""Replaceable infrastructure, business-context, and OpenClaw integration adapters."""

import asyncio
import json
from pathlib import Path
from typing import Protocol
from uuid import UUID

import httpx

from .models import Action, BusinessContext, ExecutionResult, Role, Task


class Unavailable(Exception):
    """An external outcome is uncertain and must be reconciled."""


class Rejected(Exception):
    """An external request failed definitively or returned invalid output."""


class ContextProvider(Protocol):
    """Load only authorized and model-ready data for the task."""

    async def load(self, task: Task) -> BusinessContext:
        """Return the context provided by the cabinet service."""
        ...


class RoleRuntime(Protocol):
    """Isolate the orchestration logic from its language-model provider."""

    async def run(self, role: Role, operation: UUID, prompt: str, recover: bool) -> str:
        """Return the role's structured reply for the identified operation."""
        ...

    async def cancel(self, role: Role, operation: UUID) -> None:
        """Abort a preexisting role turn for this operation."""
        ...


class Executor(Protocol):
    """Perform infrastructure operations under stable identities."""

    async def run(
        self,
        action: Action,
        operation: UUID,
        payload: dict[str, object],
        recover: bool,
    ) -> ExecutionResult:
        """Start or reconcile an infrastructure operation."""
        ...

    async def cancel(self, operation: UUID) -> ExecutionResult:
        """Cancel an operation idempotently and report its latest state."""
        ...


class CabinetHTTP:
    """Read documents, catalogue, rules, and connection references from the cabinet."""

    def __init__(self, client: httpx.AsyncClient, endpoint: str, token: str) -> None:
        """Use a dedicated authenticated cabinet-service URL."""
        self.client = client
        self.endpoint = endpoint.rstrip("/")
        self.headers = {"Authorization": f"Bearer {token}"}

    async def load(self, task: Task) -> BusinessContext:
        """Resolve the actor's authorized context before running the planner."""
        params = {
            "business_id": task.business_id,
            "project_id": task.request.project_id,
            "actor_id": task.actor_id,
        }
        try:
            response = await self.client.get(
                f"{self.endpoint}/context", params=params, headers=self.headers
            )
            if response.status_code in (401, 403, 404):
                raise Rejected("Cabinet refused task context")
            response.raise_for_status()
            return BusinessContext.model_validate(response.json())
        except (httpx.HTTPError, ValueError) as error:
            raise Unavailable("Cabinet context unavailable") from error


class ExecutorHTTP:
    """Reconcile operations with developers 4 and 5 over private HTTP endpoints."""

    def __init__(
        self, client: httpx.AsyncClient, endpoint: str, monitoring: str, token: str
    ) -> None:
        """Route project execution and monitoring to their respective services."""
        self.client = client
        self.endpoint = endpoint.rstrip("/")
        self.monitoring = monitoring.rstrip("/")
        self.headers = {"Authorization": f"Bearer {token}"}

    async def run(
        self,
        action: Action,
        operation: UUID,
        payload: dict[str, object],
        recover: bool,
    ) -> ExecutionResult:
        """Look up a sent operation before submitting or replaying it with the same ID."""
        root = self.monitoring if action == "monitor" else self.endpoint
        path = f"{root}/operations/{operation}"
        try:
            # A confirmed 404 permits the initial submission after a crash before sending.
            if recover:
                observed = await self.client.get(path, headers=self.headers)
                if observed.status_code != 404:
                    observed.raise_for_status()
                    return ExecutionResult.model_validate(observed.json())
            response = await self.client.put(
                path, headers=self.headers, json={"action": action, **payload}
            )
            response.raise_for_status()
            return ExecutionResult.model_validate(response.json())
        except (httpx.HTTPError, ValueError) as error:
            raise Unavailable(f"{action} outcome is unavailable") from error

    async def cancel(self, operation: UUID) -> ExecutionResult:
        """Cancel the matching operation on whichever service owns it."""
        try:
            for root in dict.fromkeys((self.endpoint, self.monitoring)):
                response = await self.client.delete(
                    f"{root}/operations/{operation}", headers=self.headers
                )
                if response.status_code != 404:
                    response.raise_for_status()
                    return ExecutionResult.model_validate(response.json())
            return ExecutionResult(status="cancelled")
        except (httpx.HTTPError, ValueError) as error:
            raise Unavailable("Cancellation outcome is unavailable") from error


ROLE_INSTRUCTIONS: dict[Role, str] = {
    "planner": (
        "ReAct planner: observe the supplied business context and prior outcomes, choose the next action, "
        "verify its relevance, and revise the plan. Return only conclusions, criteria, sources and a brief rationale. "
        "Plan at least two independent branches when practical. Use opaque access keys for missing connections. "
        "For model or test shop connections, set the access request kind to model or shop respectively. "
        "Reuse the same access key when a revised plan still requires the same connection."
    ),
    "architect": (
        "Write implementable specifications, interfaces, error cases and validation for the assigned stage. "
        "For deployable projects coordinate the committed Dockerfile and .ukassa.json manifest, including a test "
        "command, health path, and an HTTPS probe for each delivery criterion."
    ),
    "developer": (
        "Implement the specification in the isolated project workspace assigned to this role. "
        "Use a branch per stage and an operation marker to recognize completed work. Return the actual revision."
    ),
    "tester": "Test the supplied revision. Report every criterion with actual results and retrievable evidence.",
    "auditor": "Check the specification, revision and evidence independently. Give concrete corrections on rejection.",
}


class OpenClawRuntime:
    """Dispatch five isolated role sessions through a configured OpenClaw Gateway."""

    def __init__(
        self,
        command: tuple[str, ...],
        agents: dict[Role, str],
        provider: str = "openrouter",
        model: str | None = None,
        timeout: int = 180,
        full_input_budget: int = 25_000,
    ) -> None:
        """Configure CLI entry point, agents, provider, model, and bounds."""
        if not command or Path(command[0]).suffix.lower() in {".cmd", ".bat"}:
            raise ValueError("Use the native CLI or node plus openclaw.mjs")
        self.command = command
        self.agents = agents
        self.provider = provider
        self.model = model
        self.timeout = timeout
        self.input_budget = full_input_budget

    async def _rpc(
        self, method: str, params: dict[str, object], *, final: bool = False
    ) -> dict[str, object]:
        """Call Gateway RPC asynchronously without interpolating user data into a shell."""
        # Bounding the RPC body keeps process invocation safe and predictable.
        arguments = json.dumps(params, ensure_ascii=False)
        if len(arguments.encode("utf-8")) > self.input_budget:
            raise Rejected("OpenClaw input exceeds the configured transport budget")
        flags = ("--expect-final",) if final else ()
        try:
            process = await asyncio.create_subprocess_exec(
                *self.command,
                "gateway",
                "call",
                method,
                "--json",
                "--timeout",
                str(self.timeout * 1000),
                "--params",
                arguments,
                *flags,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
            )
            try:
                stdout, _ = await asyncio.wait_for(
                    process.communicate(), timeout=self.timeout + 3
                )
            except (TimeoutError, asyncio.CancelledError):
                # The remote turn may outlive this CLI process and will be reconciled later.
                if process.returncode is None:
                    process.kill()
                await process.wait()
                raise
            body = json.loads(stdout)
            if process.returncode or not isinstance(body, dict):
                raise Unavailable("OpenClaw Gateway did not confirm the RPC")
            return body
        except (OSError, ValueError, TimeoutError) as error:
            raise Unavailable("OpenClaw Gateway is unavailable") from error

    async def run(self, role: Role, operation: UUID, prompt: str, recover: bool) -> str:
        """Use one stable session and idempotency key for this exact role handoff."""
        agent = self.agents[role]
        run_id = str(operation)
        key = f"agent:{agent}:orchestrator-{run_id}"
        if recover:
            # A successful wait permits reading that isolated operation's final reply.
            result = await self._rpc("agent.wait", {"runId": run_id, "timeoutMs": 2000})
            if result.get("status") == "ok":
                history = await self._rpc(
                    "chat.history", {"sessionKey": key, "limit": 10}
                )
                messages = history.get("messages")
                if isinstance(messages, list):
                    for message in reversed(messages):
                        if (
                            not isinstance(message, dict)
                            or message.get("role") != "assistant"
                        ):
                            continue
                        content = message.get("content")
                        if isinstance(content, list):
                            text = "\n".join(
                                item["text"]
                                for item in content
                                if isinstance(item, dict)
                                and isinstance(item.get("text"), str)
                            )
                            if text:
                                return text
                raise Unavailable("Completed OpenClaw turn has no retrievable reply")
            if result.get("status") in {"error", "aborted"}:
                raise Rejected("OpenClaw role turn failed")
            # When Gateway cannot prove the outcome, keep the old operation pending.
            raise Unavailable("OpenClaw turn outcome remains uncertain")
        params: dict[str, object] = {
            "agentId": agent,
            "sessionKey": key,
            "idempotencyKey": run_id,
            "message": prompt,
            "extraSystemPrompt": ROLE_INSTRUCTIONS[role],
            "deliver": False,
            "timeout": self.timeout,
            "provider": self.provider,
        }
        if self.model:
            params["model"] = self.model
        body = await self._rpc("agent", params, final=True)
        if body.get("status") == "error":
            raise Rejected("OpenClaw role turn failed")
        final_result = body.get("result", body)
        payloads = (
            final_result.get("payloads") if isinstance(final_result, dict) else None
        )
        if isinstance(payloads, list):
            reply = "\n".join(
                item["text"]
                for item in payloads
                if isinstance(item, dict) and isinstance(item.get("text"), str)
            )
            if reply:
                return reply
        raise Rejected("OpenClaw returned no role reply")

    async def cancel(self, role: Role, operation: UUID) -> None:
        """Ask Gateway to abort only the selected role session and turn."""
        key = f"agent:{self.agents[role]}:orchestrator-{operation}"
        await self._rpc("chat.abort", {"sessionKey": key, "runId": str(operation)})
