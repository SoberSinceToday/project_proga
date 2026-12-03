"""Asynchronous PostgreSQL persistence with SQLite for local contract tests."""

from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import UUID

from filelock import AsyncFileLock
from sqlalchemy import (
    JSON,
    Boolean,
    Column,
    ForeignKey,
    Integer,
    MetaData,
    String,
    Table,
    insert,
    select,
    text,
    update,
)
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine

from .models import Event, Operation, Stage, Task

# Keep the mutable snapshot separate from the append-only, cursor-addressable stream.
schema = MetaData()
tasks = Table(
    "orchestrator_tasks",
    schema,
    Column("id", String(36), primary_key=True),
    Column("business_id", String(80), nullable=False),
    Column("sequence", Integer, nullable=False),
    Column("active", Boolean, nullable=False, index=True),
    Column("body", JSON, nullable=False),
)
events = Table(
    "orchestrator_events",
    schema,
    Column("task_id", ForeignKey(tasks.c.id), primary_key=True),
    Column("sequence", Integer, primary_key=True),
    Column("body", JSON, nullable=False),
)


class MissingTask(Exception):
    """The task is absent or outside the caller's business."""


class Conflict(Exception):
    """The requested transition is incompatible with current state."""


def active(task: Task) -> bool:
    """Index only tasks with background work or stopped operations to clean up."""
    # An input waiting task is reactivated by the transactional input event.
    if task.status == "working":
        return True
    if task.status != "stopped":
        return False
    checkpoints = [task.planning, *(stage.operation for stage in task.stages.values())]
    if task.delivery:
        checkpoints.append(task.delivery.operation)
    return any(item is not None and not item.exhausted for item in checkpoints)


def event(
    task: Task,
    kind: str,
    data: dict[str, object] | None = None,
    stage: Stage | None = None,
    operation: Operation | None = None,
) -> Event:
    """Build a new event using the aggregate's next sequence number."""
    # Derive scope from the task instead of accepting scope from a model or adapter.
    return Event(
        sequence=task.last_event + 1,
        type=kind,
        business_id=task.business_id,
        project_id=task.request.project_id,
        task_id=task.id,
        actor_id=task.actor_id,
        trace_id=task.trace_id,
        stage_id=stage.spec.id if stage else None,
        attempt=stage.attempt if stage else None,
        operation_id=operation.id if operation else None,
        data=data or {},
    )


class Store:
    """Persist a transition and its event together using optimistic concurrency."""

    def __init__(self, url: str) -> None:
        """Open an asynchronous engine for PostgreSQL or a persistent SQLite file."""
        # Use SQLAlchemy's async drivers for both production and local runs.
        self.engine = create_async_engine(url)
        self.sqlite = self.engine.url.get_backend_name() == "sqlite"
        if self.sqlite and self.engine.url.database in (None, "", ":memory:"):
            raise ValueError("SQLite requires a persistent database file")

    async def start(self) -> None:
        """Create the initial, namespaced schema if absent."""
        async with self.engine.begin() as connection:
            if self.sqlite:
                # WAL allows diagnostic and API readers to continue during worker writes.
                await connection.execute(text("PRAGMA journal_mode=WAL"))
            await connection.run_sync(schema.create_all)

    @asynccontextmanager
    async def dispatcher_lock(self) -> AsyncIterator[None]:
        """Allow one active dispatcher per store while API writes remain concurrent."""
        if self.sqlite:
            # The file lock is automatically released on process exit.
            filename = str(Path(self.engine.url.database or "").resolve())
            async with AsyncFileLock(filename + ".dispatcher.lock", timeout=0):
                yield
            return
        # Keep the advisory lock on a dedicated connection for the dispatcher lifetime.
        async with self.engine.connect() as connection:
            acquired = await connection.scalar(
                text("SELECT pg_try_advisory_lock(850594221)")
            )
            if not acquired:
                raise RuntimeError(
                    "An orchestrator dispatcher already holds this database lock"
                )
            try:
                yield
            finally:
                await connection.execute(text("SELECT pg_advisory_unlock(850594221)"))

    async def create(self, task: Task) -> Task:
        """Persist a task with its creation event in one transaction."""
        created = event(task, "task_created")
        task.last_event = created.sequence
        try:
            async with self.engine.begin() as connection:
                await connection.execute(
                    insert(tasks).values(
                        id=str(task.id),
                        business_id=task.business_id,
                        sequence=created.sequence,
                        active=True,
                        body=task.model_dump(mode="json"),
                    )
                )
                await connection.execute(
                    insert(events).values(
                        task_id=str(task.id),
                        sequence=created.sequence,
                        body=created.model_dump(mode="json"),
                    )
                )
        except IntegrityError:
            # An identical idempotency key returns the existing task and its current cursor.
            original = await self.get(task.id, task.business_id)
            if original.actor_id != task.actor_id or original.request != task.request:
                raise Conflict(
                    "Task idempotency key was used with different input"
                ) from None
            return original
        return task

    async def get(self, task_id: UUID, business_id: str) -> Task:
        """Return a consistent snapshot constrained to the business."""
        async with self.engine.connect() as connection:
            body = await connection.scalar(
                select(tasks.c.body).where(
                    tasks.c.id == str(task_id),
                    tasks.c.business_id == business_id,
                )
            )
        if body is None:
            raise MissingTask
        return Task.model_validate(body)

    async def work(self, limit: int = 64, after: str = "") -> list[tuple[UUID, str]]:
        """Return a bounded batch of tasks eligible for a background pass."""
        async with self.engine.connect() as connection:
            rows = await connection.execute(
                select(tasks.c.id, tasks.c.business_id)
                .where(tasks.c.active, tasks.c.id > after)
                .order_by(tasks.c.id)
                .limit(limit)
            )
            return [(UUID(row.id), row.business_id) for row in rows]

    async def stream(
        self, task_id: UUID, business_id: str, after: int, limit: int
    ) -> list[Event]:
        """Read events in sequence order after the client's cursor."""
        await self.get(task_id, business_id)
        async with self.engine.connect() as connection:
            rows = await connection.scalars(
                select(events.c.body)
                .where(
                    events.c.task_id == str(task_id),
                    events.c.sequence > after,
                )
                .order_by(events.c.sequence)
                .limit(limit)
            )
            return [Event.model_validate(row) for row in rows]

    async def change(
        self,
        task_id: UUID,
        business_id: str,
        transition: Callable[[Task], Event | None],
        record: Callable[[AsyncConnection], Awaitable[None]] | None = None,
    ) -> Task:
        """Retry a pure transition if a concurrent write advances the cursor."""
        for _ in range(20):
            task = await self.get(task_id, business_id)
            before = task.last_event
            emitted = transition(task)
            if emitted is None:
                return task
            # Compare-and-swap makes the state/event pair atomic across workers and API calls.
            task.last_event = emitted.sequence
            async with self.engine.begin() as connection:
                cursor = await connection.execute(
                    update(tasks)
                    .where(
                        tasks.c.id == str(task_id),
                        tasks.c.sequence == before,
                    )
                    .values(
                        sequence=emitted.sequence,
                        active=active(task),
                        body=task.model_dump(mode="json"),
                    )
                )
                if cursor.rowcount == 1:
                    if record:
                        await record(connection)
                    await connection.execute(
                        insert(events).values(
                            task_id=str(task_id),
                            sequence=emitted.sequence,
                            body=emitted.model_dump(mode="json"),
                        )
                    )
                    return task
        raise Conflict("Too many concurrent changes; retry the request")
