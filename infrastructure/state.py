"""Small persistent state and authenticated operation API shared by platform services."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from secrets import compare_digest
from typing import Annotated, Generic, TypeVar
from uuid import UUID

from fastapi import FastAPI, Header, HTTPException, Response
from filelock import AsyncFileLock
from pydantic import BaseModel
from sqlalchemy import (
    JSON,
    Column,
    MetaData,
    String,
    Table,
    delete,
    insert,
    select,
    text,
    update,
)
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import create_async_engine

from orchestrator.models import ExecutionResult

from .spec import Command, Scope

T = TypeVar("T", bound=BaseModel)
metadata = MetaData()
records = Table(
    "platform_control_records",
    metadata,
    Column("group", String(80), primary_key=True),
    Column("key", String(230), primary_key=True),
    Column("data", JSON, nullable=False),
)


class State:
    """Share persistence while keeping infrastructure and operations namespaces distinct."""

    def __init__(self, url: str, name: str, advisory_id: int) -> None:
        """Prepare an async database and a single-writer service lock."""
        self.engine = create_async_engine(url)
        self.name = name
        self.advisory_id = advisory_id

    @asynccontextmanager
    async def open(self) -> AsyncIterator[None]:
        """Initialize schema under a service lock and release it on shutdown."""
        try:
            async with self._lock():
                async with self.engine.begin() as connection:
                    # Serialize first-time schema creation when two services start together.
                    if self.engine.dialect.name == "postgresql":
                        await connection.execute(
                            text("SELECT pg_advisory_xact_lock(850594230)")
                        )
                    else:
                        await connection.execute(text("PRAGMA journal_mode=WAL"))
                    await connection.run_sync(metadata.create_all)
                yield
        finally:
            await self.engine.dispose()

    @asynccontextmanager
    async def _lock(self) -> AsyncIterator[None]:
        """Keep only one background processor per service and database."""
        if self.engine.dialect.name == "sqlite":
            path = Path(self.engine.url.database or "")
            async with AsyncFileLock(f"{path.resolve()}.{self.name}.lock", timeout=0):
                yield
            return
        async with self.engine.connect() as connection:
            locked = await connection.scalar(
                text("SELECT pg_try_advisory_lock(:key)"),
                {"key": self.advisory_id},
            )
            if not locked:
                raise RuntimeError(f"{self.name}: another processor owns the database")
            try:
                yield
            finally:
                await connection.execute(
                    text("SELECT pg_advisory_unlock(:key)"),
                    {"key": self.advisory_id},
                )

    def table(self, name: str, model: type[T]) -> "Collection[T]":
        """Create typed access to one namespace."""
        return Collection(self, f"{self.name}.{name}", model)


class Collection(Generic[T]):
    """Access a bounded set of typed records in the owning service's namespace."""

    def __init__(self, state: State, group: str, model: type[T]) -> None:
        """Bind the collection to its model and storage group."""
        self.state = state
        self.group = group
        self.model = model

    async def get(self, key: str) -> T | None:
        """Fetch one durable record."""
        async with self.state.engine.connect() as connection:
            data = await connection.scalar(
                select(records.c.data).where(
                    records.c.group == self.group, records.c.key == key
                ),
            )
        return self.model.model_validate(data) if data is not None else None

    async def all(self) -> list[tuple[str, T]]:
        """Read records in a stable order."""
        async with self.state.engine.connect() as connection:
            rows = await connection.execute(
                select(records.c.key, records.c.data)
                .where(records.c.group == self.group)
                .order_by(records.c.key),
            )
            return [(row.key, self.model.model_validate(row.data)) for row in rows]

    async def create(self, key: str, value: T) -> bool:
        """Insert once without overwriting an existing operation."""
        try:
            async with self.state.engine.begin() as connection:
                await connection.execute(
                    insert(records).values(
                        group=self.group,
                        key=key,
                        data=value.model_dump(mode="json"),
                    )
                )
        except IntegrityError:
            return False
        return True

    async def save(self, key: str, value: T) -> None:
        """Update a known record or create it if absent."""
        async with self.state.engine.begin() as connection:
            cursor = await connection.execute(
                update(records)
                .where(
                    records.c.group == self.group,
                    records.c.key == key,
                )
                .values(data=value.model_dump(mode="json"))
            )
            if cursor.rowcount:
                return
        if not await self.create(key, value):
            raise RuntimeError("Record changed concurrently")

    async def remove(self, key: str) -> None:
        """Remove the requested record."""
        async with self.state.engine.begin() as connection:
            await connection.execute(
                delete(records).where(
                    records.c.group == self.group, records.c.key == key
                )
            )


class Job(BaseModel):
    """Durable command receipt with a resume cursor and stop request."""

    command: Command
    receipt: ExecutionResult = ExecutionResult(status="pending")
    cancel: bool = False


Handler = Callable[[UUID, Command], Awaitable[ExecutionResult]]
Abort = Callable[[UUID, Command], Awaitable[ExecutionResult]]


class Rejected(Exception):
    """A checked operation failed with a safe reason."""


class Queue:
    """Persist commands before dispatch and serialize all effects within each project."""

    def __init__(
        self,
        state: State,
        handle: Handler,
        abort: Abort | None = None,
        parallel: int = 6,
    ) -> None:
        """Bind storage and strongly typed handlers."""
        self.jobs = state.table("jobs", Job)
        self.handle = handle
        self.abort = abort
        self.parallel = parallel
        self.running: dict[str, tuple[str, asyncio.Task[None]]] = {}
        self.guard = asyncio.Lock()

    async def submit(self, operation: UUID, command: Command) -> ExecutionResult:
        """Admit an operation exactly once and reject changed payloads under its ID."""
        key = str(operation)
        async with self.guard:
            await self.jobs.create(key, Job(command=command))
            prior = await self.jobs.get(key)
            assert prior is not None
            if prior.command != command:
                raise HTTPException(status_code=409, detail="Operation payload changed")
            return prior.receipt

    async def stop(self, operation: UUID) -> ExecutionResult:
        """Mark durable cancellation and interrupt a locally waiting command."""
        async with self.guard:
            key = str(operation)
            prior = await self.jobs.get(key)
            if prior is None:
                raise HTTPException(status_code=404)
            if prior.receipt.status == "pending" and not prior.cancel:
                prior.cancel = True
                await self.jobs.save(key, prior)
                if key in self.running:
                    self.running[key][1].cancel()
            return prior.receipt

    async def run(self) -> None:
        """Resume pending jobs in the background and join local operations on shutdown."""
        try:
            while True:
                await self.tick()
                await asyncio.sleep(0.4)
        finally:
            for _, task in self.running.values():
                task.cancel()
            await asyncio.gather(
                *(task for _, task in self.running.values()), return_exceptions=True
            )

    async def tick(self) -> None:
        """Start pending jobs, at most one per project and up to the global limit."""
        self.running = {
            key: job for key, job in self.running.items() if not job[1].done()
        }
        projects = {project for project, _ in self.running.values()}
        for key, job in await self.jobs.all():
            project = job.command.scope.key
            if len(self.running) >= self.parallel:
                break
            if (
                job.receipt.status != "pending"
                or key in self.running
                or project in projects
            ):
                continue
            self.running[key] = (project, asyncio.create_task(self._run(key, job)))
            projects.add(project)

    async def _run(self, key: str, job: Job) -> None:
        """Apply one checked command and commit its observed state."""
        current = await self.jobs.get(key)
        if current is None or current.receipt.status != "pending":
            return
        job = current
        try:
            if job.cancel:
                result = (
                    await self.abort(UUID(key), job.command)
                    if self.abort
                    else ExecutionResult(status="cancelled")
                )
            else:
                result = await self.handle(UUID(key), job.command)
        except Rejected as error:
            result = ExecutionResult(status="failed", reason=str(error)[:500])
        except (OSError, ValueError, TimeoutError):
            # Raw command and HTTP errors may contain secrets.
            result = ExecutionResult(
                status="failed", reason="Execution or validation failed"
            )
        async with self.guard:
            latest = await self.jobs.get(key)
            if latest is not None:
                latest.receipt = result
                await self.jobs.save(key, latest)


def authorize(authorization: str | None, token: str) -> None:
    """Check a dedicated peer token without exposing either value."""
    if not token or not compare_digest(
        (authorization or "").encode(), f"Bearer {token}".encode()
    ):
        raise HTTPException(status_code=401, detail="Invalid service credentials")


def mount_queue(
    app: FastAPI,
    queue: Queue,
    token: str,
    allowed: set[str],
    admit: Callable[[Scope], None],
) -> None:
    """Mount the operation wire protocol already used by the orchestrator."""

    @app.put("/operations/{operation}", response_model=ExecutionResult)
    async def put(
        operation: UUID,
        command: Command,
        response: Response,
        authorization: Annotated[str | None, Header()] = None,
    ) -> ExecutionResult:
        """Enqueue work after authorization and scope validation."""
        authorize(authorization, token)
        if command.action not in allowed:
            raise HTTPException(status_code=422, detail="Unsupported action")
        admit(command.scope)
        receipt = await queue.submit(operation, command)
        if receipt.status == "pending":
            response.status_code = 202
        return receipt

    @app.get("/operations/{operation}", response_model=ExecutionResult)
    async def get(
        operation: UUID, authorization: Annotated[str | None, Header()] = None
    ) -> ExecutionResult:
        """Return a previously admitted operation receipt."""
        authorize(authorization, token)
        job = await queue.jobs.get(str(operation))
        if job is None:
            raise HTTPException(status_code=404)
        admit(job.command.scope)
        return job.receipt

    @app.delete("/operations/{operation}", response_model=ExecutionResult)
    async def stop(
        operation: UUID, authorization: Annotated[str | None, Header()] = None
    ) -> ExecutionResult:
        """Request cancellation using the durable operation ID."""
        authorize(authorization, token)
        job = await queue.jobs.get(str(operation))
        if job is None:
            raise HTTPException(status_code=404)
        admit(job.command.scope)
        return await queue.stop(operation)
