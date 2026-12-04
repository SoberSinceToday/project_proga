"""Private FastAPI entry point for cabinet and integration services."""

import asyncio
import os
import secrets
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated, cast
from uuid import NAMESPACE_URL, UUID, uuid5

import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse

from .adapters import CabinetHTTP, ExecutorHTTP, OpenClawRuntime
from .memory import ChatMessage, Fact, Memory, MemoryQuery, MemoryView, OpenRouterMemoryModel, SourceCorrection
from .models import (
    Clarification,
    ConnectionProvided,
    CreateTask,
    Event,
    Key,
    Role,
    Task,
)
from .resources import Registry, Resource
from .store import Conflict, MissingTask, Store, event
from .worker import Worker
from .workflow import Snapshot, snapshot


class Service:
    """Authorize requests at the gateway boundary and record task commands."""

    def __init__(self, store: Store) -> None:
        """Use a shared durable snapshot and event store."""
        self.store = store

    async def clarify(self, task_id: UUID, business: str, note: Clarification) -> Task:
        """Queue a new plan version after the current role effects settle."""

        def amend(task: Task) -> Event | None:
            """Protect a public deployment from plan changes during publication."""
            command = str(note.command_id) if note.command_id else None
            if command is not None and command in task.clarification_commands:
                if task.clarification_commands[command] != note.text:
                    raise Conflict("Clarification ID already used for another message")
                return None
            if (
                task.status == "stopped"
                or task.planning
                or (task.delivery and not task.delivery.done)
            ):
                raise Conflict("Cannot revise while planning, delivering or stopped")
            if any(
                stage.operation and stage.operation.exhausted
                for stage in task.stages.values()
            ):
                raise Conflict("Reconcile pending operations before revising")
            task.notes.append(note.text)
            if command is not None:
                task.clarification_commands[command] = note.text
            task.replanning = True
            task.error = None
            task.status = "working"
            return event(task, "clarification_added")

        return await self.store.change(task_id, business, amend)

    async def connection(
        self, task_id: UUID, business: str, value: ConnectionProvided
    ) -> Task:
        """Associate a protected input reference without recording the secret itself."""

        def resume(task: Task) -> Event | None:
            """Accept a notification once and unblock any newly eligible stages."""
            event_id = str(value.event_id)
            previous = task.input_events.get(event_id)
            if previous:
                if previous != value:
                    raise Conflict("Event ID already used for another input")
                return None
            if task.status not in {"waiting_input", "working"} or not task.plan:
                raise Conflict("Task is not waiting for an input")
            if not any(item.key == value.key for item in task.plan.inputs):
                raise Conflict("Unknown input key")
            task.provided[value.key] = value.reference
            task.input_events[event_id] = value
            task.status = "working"
            return event(
                task, "input_provided", {"key": value.key, "event_id": event_id}
            )

        return await self.store.change(task_id, business, resume)

    async def stop(self, task_id: UUID, business: str) -> Task:
        """Prevent new work and queue cancellation of existing operations."""

        def stop_current(task: Task) -> Event | None:
            """Store cancellation intent exactly once."""
            if task.status == "stopped":
                return None
            if task.status == "accepted":
                raise Conflict("The task has already been accepted")
            task.status = "stopped"
            checkpoints = [
                task.planning,
                *(stage.operation for stage in task.stages.values()),
            ]
            if task.delivery:
                checkpoints.append(task.delivery.operation)
            for checkpoint in checkpoints:
                if checkpoint:
                    checkpoint.polls = 0
                    checkpoint.exhausted = False
            return event(task, "task_stopped")

        return await self.store.change(task_id, business, stop_current)

    async def retry(self, task_id: UUID, business: str) -> Task:
        """Restart verification or reconcile an unfinished external operation."""

        def retry_current(task: Task) -> Event:
            """Keep the original ID for an uncertain external effect."""
            if task.status not in {"accepted", "failed"}:
                raise Conflict("Only accepted or failed tasks can be checked again")
            checkpoints = [
                task.planning,
                *(stage.operation for stage in task.stages.values()),
            ]
            if task.delivery:
                checkpoints.append(task.delivery.operation)
            outstanding = [
                operation for operation in checkpoints if operation is not None
            ]
            for operation in outstanding:
                operation.exhausted = False
                operation.polls = 0
            if not outstanding:
                if task.delivery:
                    # A checked release is re-verified in place. Sandbox results can be regenerated.
                    if task.delivery.done or (
                        task.delivery.release and task.delivery.action == "monitor"
                    ):
                        task.delivery.action = (
                            "verify" if task.delivery.release else "sandbox"
                        )
                        task.delivery.done = False
                else:
                    for stage in task.stages.values():
                        if stage.phase == "failed":
                            stage.attempt += 1
                            stage.phase = "tester" if stage.revision else "repair"
            task.error = None
            task.status = "working"
            return event(task, "verification_requested")

        return await self.store.change(task_id, business, retry_current)


@asynccontextmanager
async def lifecycle(app: FastAPI) -> AsyncIterator[None]:
    """Start the dispatcher under the database lock and dispose it on shutdown."""
    store: Store = app.state.store
    worker: Worker = app.state.worker
    await store.start()
    try:
        async with store.dispatcher_lock():
            dispatch = asyncio.create_task(worker.run())
            app.state.dispatch = dispatch
            memory_loop = (
                asyncio.create_task(process_memory(worker.memory))
                if worker.memory
                else None
            )
            try:
                yield
            finally:
                dispatch.cancel()
                await asyncio.gather(dispatch, return_exceptions=True)
                if memory_loop:
                    memory_loop.cancel()
                    await asyncio.gather(memory_loop, return_exceptions=True)
    finally:
        await store.engine.dispose()
        if app.state.http is not None:
            await app.state.http.aclose()


async def process_memory(memory: Memory) -> None:
    """Drain durable memory extraction independently of task dispatch."""
    while True:
        await memory.process()
        await asyncio.sleep(2)


def make_app(
    store: Store, worker: Worker, token: str, client: httpx.AsyncClient | None = None
) -> FastAPI:
    """Build the app using injected integration adapters."""
    if not token:
        raise ValueError("An integration token is required")
    app = FastAPI(title="Business task orchestrator", lifespan=lifecycle)
    app.state.store = store
    app.state.worker = worker
    app.state.http = client
    service = Service(store)

    async def authenticate(
        authorization: Annotated[str | None, Header()] = None,
    ) -> None:
        """Check the private token before trusting scope assertions from the cabinet."""
        expected = f"Bearer {token}".encode()
        if not secrets.compare_digest((authorization or "").encode(), expected):
            raise HTTPException(
                status_code=401, detail="Invalid integration credentials"
            )

    @app.exception_handler(MissingTask)
    async def missing(_: Request, error: MissingTask) -> JSONResponse:
        """Hide whether a task belongs to another business."""
        return JSONResponse(status_code=404, content={"detail": "Task not found"})

    @app.exception_handler(Conflict)
    async def conflict(_: Request, error: Conflict) -> JSONResponse:
        """Report an incompatible state transition."""
        return JSONResponse(status_code=409, content={"detail": str(error)})

    @app.get("/health")
    async def health() -> dict[str, str]:
        """Check that the background dispatch loop is available."""
        if app.state.dispatch.done():
            raise HTTPException(status_code=503, detail="Dispatcher not running")
        return {"status": "ok"}

    @app.post("/tasks", status_code=202, dependencies=[Depends(authenticate)])
    async def create(
        request: CreateTask,
        x_business_id: Annotated[Key, Header()],
        x_actor_id: Annotated[Key, Header()],
        idempotency_key: Annotated[Key | None, Header()] = None,
    ) -> Snapshot:
        """Start a background task for the authorized business and actor."""
        task = Task(business_id=x_business_id, actor_id=x_actor_id, request=request)
        if idempotency_key:
            task.id = uuid5(
                NAMESPACE_URL,
                f"orchestrator/{x_business_id}/{x_actor_id}/{idempotency_key}",
            )
            try:
                existing = await store.get(task.id, x_business_id)
            except MissingTask:
                pass
            else:
                if existing.request != request:
                    raise Conflict("Task idempotency key was used with different input")
                return snapshot(existing)
        if request.chat_id and worker.memory is not None:
            # A cabinet may track a thread even when optional model memory is disabled.
            await worker.memory.append(
                request.chat_id,
                x_business_id,
                request.client_id,
                ChatMessage(id=task.id, role="user", content=request.request),
            )
        return snapshot(await store.create(task))

    @app.get("/tasks/{task_id}", dependencies=[Depends(authenticate)])
    async def read(task_id: UUID, x_business_id: Annotated[Key, Header()]) -> Snapshot:
        """Return a task and its latest committed cursor."""
        return snapshot(await store.get(task_id, x_business_id))

    @app.get("/tasks/{task_id}/events", dependencies=[Depends(authenticate)])
    async def stream(
        task_id: UUID,
        x_business_id: Annotated[Key, Header()],
        after: Annotated[int, Query(ge=0)] = 0,
        limit: Annotated[int, Query(ge=1, le=200)] = 100,
    ) -> list[Event]:
        """Return an ordered page of events after the selected cursor."""
        return await store.stream(task_id, x_business_id, after, limit)

    @app.post("/tasks/{task_id}/clarify", dependencies=[Depends(authenticate)])
    async def clarify(
        task_id: UUID, note: Clarification, x_business_id: Annotated[Key, Header()]
    ) -> Snapshot:
        """Queue a specification revision."""
        task = await service.clarify(task_id, x_business_id, note)
        if worker.memory is not None and task.request.chat_id and note.command_id:
            await worker.memory.append(task.request.chat_id, task.business_id, task.request.client_id,
                                       ChatMessage(id=note.command_id, role="user", content=note.text))
        return snapshot(task)

    @app.post("/tasks/{task_id}/connections", dependencies=[Depends(authenticate)])
    async def connection(
        task_id: UUID,
        value: ConnectionProvided,
        x_business_id: Annotated[Key, Header()],
    ) -> Snapshot:
        """Resume waiting work from an authorized cabinet notification."""
        return snapshot(await service.connection(task_id, x_business_id, value))

    @app.post("/tasks/{task_id}/stop", dependencies=[Depends(authenticate)])
    async def stop(task_id: UUID, x_business_id: Annotated[Key, Header()]) -> Snapshot:
        """Stop dispatch and cancel local waits for the selected task."""
        task = await service.stop(task_id, x_business_id)
        for unit, job in worker.jobs.items():
            if unit[0] == task_id and unit[1] == x_business_id:
                job.cancel()
        return snapshot(task)

    @app.post("/tasks/{task_id}/verify", dependencies=[Depends(authenticate)])
    async def retry(task_id: UUID, x_business_id: Annotated[Key, Header()]) -> Snapshot:
        """Recheck the published revision or resume a recoverable failure."""
        return snapshot(await service.retry(task_id, x_business_id))

    def require_memory() -> Memory:
        """Report an unavailable optional memory backend explicitly."""
        if worker.memory is None:
            raise HTTPException(
                status_code=503, detail="Memory backend is not configured"
            )
        return worker.memory

    @app.put(
        "/chats/{chat_id}/messages",
        status_code=204,
        dependencies=[Depends(authenticate)],
    )
    async def append(
        chat_id: UUID,
        message: ChatMessage,
        x_business_id: Annotated[Key, Header()],
        x_client_id: Annotated[Key | None, Header()] = None,
    ) -> None:
        """Append an idempotent chat message in the authorized scope."""
        await require_memory().append(chat_id, x_business_id, x_client_id, message)

    @app.post(
        "/chats/{chat_id}/finish", status_code=204, dependencies=[Depends(authenticate)]
    )
    async def finish(
        chat_id: UUID,
        x_business_id: Annotated[Key, Header()],
        x_client_id: Annotated[Key | None, Header()] = None,
    ) -> None:
        """Queue the remaining chat for long-term extraction."""
        await require_memory().finish(chat_id, x_business_id, x_client_id)

    @app.delete(
        "/chats/{chat_id}/messages/{message_id}",
        status_code=204,
        dependencies=[Depends(authenticate)],
    )
    async def delete_message(
        chat_id: UUID,
        message_id: UUID,
        x_business_id: Annotated[Key, Header()],
        x_client_id: Annotated[Key | None, Header()] = None,
    ) -> None:
        """Delete one source and its derived chat memory."""
        await require_memory().delete(chat_id, x_business_id, x_client_id, message_id)

    @app.patch(
        "/chats/{chat_id}/messages/{message_id}",
        status_code=204,
        dependencies=[Depends(authenticate)],
    )
    async def correct_message(
        chat_id: UUID,
        message_id: UUID,
        correction: SourceCorrection,
        x_business_id: Annotated[Key, Header()],
        x_client_id: Annotated[Key | None, Header()] = None,
    ) -> None:
        """Correct a chat message and invalidate derived facts before re-extraction."""
        await require_memory().correct(
            chat_id, x_business_id, x_client_id, message_id, correction
        )

    @app.get("/chats/{chat_id}/memory", dependencies=[Depends(authenticate)])
    async def facts(
        chat_id: UUID,
        x_business_id: Annotated[Key, Header()],
        query: Annotated[str, Query(max_length=500)] = "",
        x_client_id: Annotated[Key | None, Header()] = None,
    ) -> list[Fact]:
        """Read authorized reusable memory for this chat."""
        memory = require_memory()
        await memory.get(chat_id, x_business_id, x_client_id)
        return await memory.lookup(x_business_id, x_client_id, query, chat_id)

    @app.get("/chats/{chat_id}/memory/manage", dependencies=[Depends(authenticate)])
    async def memory_view(
        chat_id: UUID, x_business_id: Annotated[Key, Header()],
        x_client_id: Annotated[Key | None, Header()] = None,
    ) -> MemoryView:
        """Inspect sources and editable facts for an explicitly authorized chat."""
        return await require_memory().inspect(chat_id, x_business_id, x_client_id)

    @app.post("/chats/{chat_id}/memory/manage", dependencies=[Depends(authenticate)])
    async def memory_search(
        chat_id: UUID, query: MemoryQuery, x_business_id: Annotated[Key, Header()],
        x_client_id: Annotated[Key | None, Header()] = None,
    ) -> MemoryView:
        """Search associated facts using a body instead of a logged query string."""
        return await require_memory().inspect(chat_id, x_business_id, x_client_id, query.query)

    @app.patch("/chats/{chat_id}/memory/facts/{fact_id}", status_code=204, dependencies=[Depends(authenticate)])
    async def correct_fact(
        chat_id: UUID, fact_id: UUID, correction: SourceCorrection,
        x_business_id: Annotated[Key, Header()], x_client_id: Annotated[Key | None, Header()] = None,
    ) -> None:
        """Apply a scoped correction to a reusable fact."""
        await require_memory().revise_fact(chat_id, x_business_id, x_client_id, fact_id, correction)

    @app.delete("/chats/{chat_id}/memory/facts/{fact_id}", status_code=204, dependencies=[Depends(authenticate)])
    async def delete_fact(
        chat_id: UUID, fact_id: UUID,
        x_business_id: Annotated[Key, Header()], x_client_id: Annotated[Key | None, Header()] = None,
    ) -> None:
        """Suppress a scoped fact without changing the historical transcript."""
        await require_memory().revise_fact(chat_id, x_business_id, x_client_id, fact_id, None)

    def require_registry() -> Registry:
        """Return the project capability registry."""
        if worker.registry is None:
            raise HTTPException(
                status_code=503, detail="Resource registry is not configured"
            )
        return worker.registry

    @app.get("/projects/{project_id}/resources", dependencies=[Depends(authenticate)])
    async def resources(
        project_id: Key, x_business_id: Annotated[Key, Header()]
    ) -> list[Resource]:
        """List previously proposed resources within this project."""
        return await require_registry().list(x_business_id, project_id)

    @app.put(
        "/projects/{project_id}/resources/{resource_id}/enabled",
        dependencies=[Depends(authenticate)],
    )
    async def resource_enabled(
        project_id: Key,
        resource_id: UUID,
        enabled: bool,
        x_business_id: Annotated[Key, Header()],
    ) -> Resource:
        """Enable a verified version or disable a current resource."""
        return await require_registry().set_enabled(
            resource_id, x_business_id, project_id, enabled
        )

    return app


def application() -> FastAPI:
    """Read process configuration and create the production service."""
    # Production selects PostgreSQL explicitly and keeps provider secrets in the Gateway.
    store = Store(os.environ["ORCHESTRATOR_DATABASE_URL"])
    client = httpx.AsyncClient(timeout=15.0)
    peer_token = os.environ["ORCHESTRATOR_PEER_TOKEN"]
    roles = ("planner", "architect", "developer", "tester", "auditor")
    agents = {
        cast(Role, role): os.getenv(f"OPENCLAW_AGENT_{role.upper()}", role)
        for role in roles
    }
    entry = os.getenv("OPENCLAW_MJS")
    command = (os.getenv("OPENCLAW_NODE", "node"), entry) if entry else ("openclaw",)
    runtime = OpenClawRuntime(
        command,
        agents,
        os.getenv("ORCHESTRATOR_LLM_PROVIDER", "openrouter"),
        os.getenv("ORCHESTRATOR_LLM_MODEL"),
        full_input_budget=int(
            os.getenv(
                "ORCHESTRATOR_ROLE_RPC_BYTES", "25000" if os.name == "nt" else "100000"
            )
        ),
    )
    context = CabinetHTTP(client, os.environ["ORCHESTRATOR_CABINET_URL"], peer_token)
    executor = ExecutorHTTP(
        client,
        os.environ["ORCHESTRATOR_EXECUTOR_URL"],
        os.environ["ORCHESTRATOR_MONITORING_URL"],
        peer_token,
    )
    memory = None
    if key := os.getenv("ORCHESTRATOR_LLM_API_KEY") or os.getenv("OPENROUTER_API_KEY"):
        import tiktoken

        # Separate tokenizer configuration covers OpenRouter models with different encodings.
        encoding = tiktoken.get_encoding(
            os.getenv("ORCHESTRATOR_TOKEN_ENCODING", "o200k_base")
        )
        memory = Memory(
            store,
            OpenRouterMemoryModel(
                client,
                os.getenv("ORCHESTRATOR_LLM_URL", "https://openrouter.ai/api/v1"),
                os.environ["ORCHESTRATOR_MEMORY_MODEL"],
                key,
            ),
            lambda text: len(encoding.encode_ordinary(text)),
            int(os.getenv("ORCHESTRATOR_CONTEXT_WINDOW", "16384")),
            int(os.getenv("ORCHESTRATOR_OUTPUT_RESERVE", "2048")),
            int(os.getenv("ORCHESTRATOR_MEMORY_RETENTION_DAYS", "90")),
        )
    worker = Worker(
        store,
        context,
        runtime,
        executor,
        parallel=int(os.getenv("ORCHESTRATOR_PARALLEL", "8")),
        memory=memory,
        registry=Registry(store, executor),
    )
    return make_app(store, worker, os.environ["ORCHESTRATOR_GATEWAY_TOKEN"], client)
