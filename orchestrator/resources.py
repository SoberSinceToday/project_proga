"""Project-scoped registry for agent-created storage, skills, and tools."""

import asyncio
import hashlib
from typing import Literal
from uuid import UUID, uuid5

from pydantic import Field
from sqlalchemy import JSON, Column, String, Table, insert, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection

from .adapters import Executor, Unavailable
from .models import Contract, Event, ExecutionResult, Key, Operation, ResourceSpec, Task
from .store import Conflict, Store, event, schema

# A version's content identity makes repeated requests from any branch reconcile to one resource.
RESOURCE_NAMESPACE = UUID("244626cc-6dc4-49c9-8a86-9b97f7fb7014")
resources = Table(
    "orchestrator_resources",
    schema,
    Column("id", String(36), primary_key=True),
    Column("business_id", String(80), nullable=False, index=True),
    Column("project_id", String(80), nullable=False, index=True),
    Column("body", JSON, nullable=False),
)


class Resource(Contract):
    """Proposed or verified version of a capability available to a single project."""

    id: UUID
    business_id: Key
    project_id: Key
    owner: UUID
    spec: ResourceSpec
    state: Literal[
        "proposed", "testing", "activating", "active", "disabling", "disabled", "failed"
    ] = "proposed"
    checks: list[str] = Field(default_factory=list)
    artifact: str | None = None
    capability_id: Key | None = None
    receipt: ExecutionResult | None = None
    operation: Operation | None = None


class Registry:
    """Persist registry state before executing any remote resource lifecycle action."""

    def __init__(self, store: Store, executor: Executor) -> None:
        """Allow registry I/O through the same authenticated executor contract."""
        self.store = store
        self.executor = executor
        self.locks = tuple(asyncio.Lock() for _ in range(64))

    @staticmethod
    def identity(task: Task, spec: ResourceSpec) -> UUID:
        """Derive one durable identity from project scope and the exact specification."""
        digest = hashlib.sha256(spec.model_dump_json().encode()).hexdigest()
        return uuid5(
            RESOURCE_NAMESPACE, f"{task.business_id}/{task.request.project_id}/{digest}"
        )

    async def list(self, business: str, project: str) -> list[Resource]:
        """Return only resource versions visible to the trusted project gateway."""
        async with self.store.engine.connect() as connection:
            rows = await connection.scalars(
                select(resources.c.body).where(
                    resources.c.business_id == business,
                    resources.c.project_id == project,
                )
            )
            return [Resource.model_validate(row) for row in rows]

    async def _read(self, resource_id: UUID) -> Resource | None:
        """Read registry state by its internal scoped identity."""
        async with self.store.engine.connect() as connection:
            body = await connection.scalar(
                select(resources.c.body).where(resources.c.id == str(resource_id))
            )
        return Resource.model_validate(body) if body is not None else None

    async def _save(self, value: Resource) -> None:
        """Store the operation cursor or new version state."""
        async with self.store.engine.begin() as connection:
            await connection.execute(
                update(resources)
                .where(resources.c.id == str(value.id))
                .values(
                    body=value.model_dump(mode="json"),
                )
            )

    async def _observe(self, task: Task, resource: Resource) -> None:
        """Commit the registry change atomically with the task audit event."""

        def changed(current: Task) -> Event:
            """Emit the resource ID and state without payload or credentials."""
            return event(
                current,
                "resource_changed",
                {"resource_id": str(resource.id), "state": resource.state},
            )

        async def save(connection: AsyncConnection) -> None:
            """Write the resource version in the event transaction."""
            await connection.execute(
                update(resources)
                .where(resources.c.id == str(resource.id))
                .values(body=resource.model_dump(mode="json"))
            )

        await self.store.change(task.id, task.business_id, changed, record=save)

    async def ensure(self, task: Task, spec: ResourceSpec) -> Resource:
        """Advance creation and activation for one version, reusing prior effect IDs."""
        resource_id = self.identity(task, spec)
        async with self.locks[resource_id.int % len(self.locks)]:
            value = await self._read(resource_id)
            if value is None:
                value = Resource(
                    id=resource_id,
                    business_id=task.business_id,
                    project_id=task.request.project_id,
                    owner=task.id,
                    spec=spec,
                )
                try:
                    async with self.store.engine.begin() as connection:
                        await connection.execute(
                            insert(resources).values(
                                id=str(resource_id),
                                business_id=value.business_id,
                                project_id=value.project_id,
                                body=value.model_dump(mode="json"),
                            )
                        )
                except IntegrityError:
                    value = await self._read(resource_id)
                    assert value is not None
            if value.state == "proposed":
                value.state = "testing"
                await self._observe(task, value)
            if value.state in {"testing", "activating"}:
                return await self._advance(task, value)
            return value

    async def _advance(self, task: Task, value: Resource) -> Resource:
        """Perform an isolated preparation, activation or deactivation step."""
        action: Literal["prepare_resource", "activate_resource", "disable_resource"]
        if value.state == "testing":
            action = "prepare_resource"
        elif value.state == "activating":
            action = "activate_resource"
        else:
            action = "disable_resource"
        recover = value.operation is not None
        if value.operation is None:
            value.operation = Operation()
            await self._save(value)
        try:
            result = await self.executor.run(
                action,
                value.operation.id,
                {
                    "resource_id": str(value.id),
                    "business_id": value.business_id,
                    "project_id": value.project_id,
                    "task_id": str(task.id),
                    "trace_id": str(task.trace_id),
                    "specification": value.spec.model_dump(mode="json"),
                    "artifact": value.artifact,
                    "capability_id": value.capability_id,
                },
                recover,
            )
        except Unavailable:
            return value
        if result.status == "pending":
            return value
        value.operation = None
        value.receipt = result
        if result.status != "succeeded":
            value.state = "active" if action == "disable_resource" else "failed"
        elif action == "prepare_resource":
            # A referenced artifact and passing tests are necessary for activation.
            expected = set(value.spec.criteria)
            passed = {check.criterion_id for check in result.checks if check.passed}
            if (
                result.artifact
                and passed == expected
                and len(result.checks) == len(expected)
            ):
                value.artifact = result.artifact
                value.checks = [check.reference for check in result.checks]
                value.state = "activating"
            else:
                value.state = "failed"
        elif action == "activate_resource" and result.capability_id:
            value.capability_id = result.capability_id
            value.state = "active"
        elif action == "disable_resource":
            value.state = "disabled"
        else:
            value.state = "failed"
        await self._observe(task, value)
        return value

    async def set_enabled(
        self, resource_id: UUID, business: str, project: str, enabled: bool
    ) -> Resource:
        """Re-enable a previously tested revision or disable an active capability."""
        async with self.locks[resource_id.int % len(self.locks)]:
            value = await self._read(resource_id)
            if (
                not value
                or value.business_id != business
                or value.project_id != project
            ):
                raise Conflict("Unknown project resource")
            if (
                enabled
                and value.state == "disabled"
                and value.artifact
                and value.checks
            ):
                value.state = "activating"
            elif not enabled and value.state == "active":
                value.state = "disabling"
            elif value.state == ("active" if enabled else "disabled"):
                return value
            elif value.state != ("activating" if enabled else "disabling"):
                raise Conflict("Resource is not in an eligible state")
            await self._save(value)
            task = await self.store.get(value.owner, business)
            return await self._advance(task, value)
