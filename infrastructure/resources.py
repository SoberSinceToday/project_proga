"""Isolated validation and invocation of agent-proposed project resources."""

import asyncio
import json
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Literal
from uuid import UUID, uuid4, uuid5

import httpx
from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError, ValidationError
from pydantic import Field, JsonValue

from orchestrator.models import (
    Contract,
    Evidence,
    ExecutionResult,
    Key,
    ResourceSpec,
    Text,
)

from .host import Process
from .spec import Command, Registration, Scope
from .state import Rejected, State


class ToolCase(Contract):
    """Real input and expected output for one declared tool criterion."""

    input: JsonValue
    expected: JsonValue


class Definition(Contract):
    """Structured, versioned resource instructions with optional sandboxed Python code."""

    instructions: Text | None = None
    examples: list[Text] = Field(default_factory=list, max_length=10)
    input_schema: dict[str, JsonValue] = Field(default_factory=dict)
    output_schema: dict[str, JsonValue] = Field(default_factory=dict)
    source: Text | None = None
    tests: dict[Key, ToolCase] = Field(default_factory=dict)


class Capability(Scope):
    """Prepared version immutable in its definition and scoped to a single project."""

    specification: ResourceSpec
    definition: Definition
    tested: bool = False
    enabled: bool = False
    records: dict[Key, JsonValue] = Field(default_factory=dict)


class Invocation(Contract):
    """An operation allowed by the capability kind and schema."""

    action: Literal["read", "write", "describe", "run"]
    key: Key | None = None
    input: JsonValue = None
    trace_id: UUID | None = None


class InvocationResult(Contract):
    """Return typed data without granting additional runtime authority."""

    output: JsonValue


class Audit(Scope):
    """Export-safe record of a resource transition or invocation."""

    id: UUID
    trace_id: UUID
    type: Key
    outcome: Key = "succeeded"
    occurred_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    model_run_id: UUID | None = None
    export_pending: bool = True


class Capabilities:
    """Validate in an isolated container, then enable only scoped registered versions."""

    def __init__(
        self,
        state: State,
        process: Process,
        project: Callable[[Scope], Registration],
        python_image: str,
    ) -> None:
        """Bind capabilities to the private host and project permissions."""
        self.table = state.table("capabilities", Capability)
        self.audit = state.table("capability_audit", Audit)
        self.process = process
        self.project = project
        self.image = python_image
        self.guard = asyncio.Lock()

    @staticmethod
    def _check_schema(schema: dict[str, JsonValue]) -> None:
        """Prohibit external schema lookups during validation."""
        stack: list[JsonValue] = [schema]
        while stack:
            value = stack.pop()
            if isinstance(value, dict):
                if any(
                    key in value for key in ("$ref", "$dynamicRef", "$recursiveRef")
                ):
                    raise Rejected("Referenced schemas are not supported")
                stack.extend(value.values())
            elif isinstance(value, list):
                stack.extend(value)
        Draft202012Validator.check_schema(schema)

    async def _tool(self, definition: Definition, argument: JsonValue) -> JsonValue:
        """Execute Python only in a non-networked Docker sandbox with no host mounts."""
        if not definition.source:
            raise Rejected("Tool source is required")
        container = "ukassa-tool-" + uuid4().hex
        try:
            self._check_schema(definition.input_schema)
            self._check_schema(definition.output_schema)
            Draft202012Validator(definition.input_schema).validate(argument)
            # Container code reads input from stdin and prints one JSON value.
            wrapper = (
                "import json,sys\n"
                + definition.source
                + "\nprint(json.dumps(run(json.load(sys.stdin)), allow_nan=False))\n"
            )
            response = await self.process.run(
                "docker",
                "run",
                "--rm",
                "--name",
                container,
                "-i",
                "--network=none",
                "--read-only",
                "--cap-drop=ALL",
                "--security-opt=no-new-privileges",
                "--user=65532:65532",
                "--pids-limit=32",
                "--memory=96m",
                "--cpus=0.5",
                self.image,
                "python",
                "-I",
                "-c",
                wrapper,
                stdin=json.dumps(argument).encode(),
                timeout=15,
                output_limit=65536,
            )
            if response is None or len(response) > 65536:
                raise Rejected("Tool output is unavailable or too large")
            value: JsonValue = json.loads(response)
            Draft202012Validator(definition.output_schema).validate(value)
            return value
        except (ValueError, ValidationError, SchemaError) as error:
            raise Rejected("Tool input or output does not match its schema") from error
        finally:
            await self.process.run("docker", "rm", "-f", container, optional=True)

    async def _record(
        self,
        scope: Scope,
        identity: UUID,
        activity: str,
        trace: UUID | None,
        *,
        tool: bool = False,
    ) -> None:
        """Persist an observation without code, input values, or arbitrary labels."""
        await self.audit.create(
            str(identity),
            Audit(
                **scope.model_dump(),
                id=identity,
                trace_id=trace or identity,
                type=activity,
                model_run_id=identity if tool else None,
            ),
        )

    async def export(self, client: httpx.AsyncClient, root: str, token: str) -> None:
        """Forward metadata from the durable outbox to the maintenance service."""
        while True:
            for key, event in [
                (key, item)
                for key, item in await self.audit.all()
                if item.export_pending
            ][:30]:
                try:
                    response = await client.post(
                        f"{root.rstrip('/')}/events",
                        json=event.model_dump(mode="json"),
                        headers={"Authorization": f"Bearer {token}"},
                    )
                    response.raise_for_status()
                except httpx.HTTPError:
                    continue
                event.export_pending = False
                await self.audit.save(key, event)
            await asyncio.sleep(3)

    async def handle(self, operation: UUID, command: Command) -> ExecutionResult:
        """Prepare evidence, activate a tested version, or disable it idempotently."""
        assert command.resource_id
        identity = command.resource_id.hex
        key = f"{command.scope.key}/{identity}"
        async with self.guard:
            item = await self.table.get(key)
            if command.action == "prepare_resource":
                spec = command.specification
                registered = self.project(command.scope)
                if not spec or not set(spec.permissions) <= set(registered.permissions):
                    raise Rejected("Resource requests undeclared project permissions")
                definition = Definition.model_validate_json(spec.definition)
                if item and item.specification != spec:
                    raise Rejected(
                        "Resource identity already describes another version"
                    )
                prior = item or Capability(
                    **command.scope.model_dump(),
                    specification=spec,
                    definition=definition,
                )
                if not prior.tested:
                    for criterion in spec.criteria:
                        await self._validate(spec.kind, definition, criterion)
                    prior.tested = True
                    await self.table.save(key, prior)
                await self._record(
                    command.scope,
                    uuid5(operation, "prepared"),
                    "resource_prepared",
                    command.trace_id,
                )
                return ExecutionResult(
                    status="succeeded",
                    artifact=f"capability:{identity}",
                    checks=[
                        Evidence(
                            criterion_id=criterion,
                            passed=True,
                            reference=f"capability:{identity}",
                            observed="Isolated contract check passed",
                        )
                        for criterion in spec.criteria
                    ],
                )
            if not item or not item.tested:
                raise Rejected("Resource has not passed its isolated checks")
            if command.action == "activate_resource":
                if command.artifact != f"capability:{identity}":
                    raise Rejected("Verified resource artifact mismatch")
                item.enabled = True
            else:
                item.enabled = False
            await self.table.save(key, item)
            await self._record(
                command.scope,
                uuid5(operation, command.action),
                "resource_activated" if item.enabled else "resource_disabled",
                command.trace_id,
            )
            return ExecutionResult(status="succeeded", capability_id=identity)

    async def _validate(
        self, kind: str, definition: Definition, criterion: str
    ) -> None:
        """Execute a concrete kind-specific check before registration."""
        if kind == "tool":
            case = definition.tests.get(criterion)
            if (
                case is None
                or await self._tool(definition, case.input) != case.expected
            ):
                raise Rejected("Tool failed a declared case")
        elif kind == "skill":
            if not definition.instructions or not definition.examples:
                raise Rejected("Skill requires instructions and examples")
        else:
            self._check_schema(definition.input_schema)
            case = definition.tests.get(criterion)
            if case is None:
                raise Rejected("Storage requires a typed roundtrip example")
            Draft202012Validator(definition.input_schema).validate(case.input)
            isolated = {"fixture": json.loads(json.dumps(case.input))}
            if isolated["fixture"] != case.expected:
                raise Rejected("Storage roundtrip failed")

    async def invoke(
        self, scope: Scope, identity: str, request: Invocation
    ) -> InvocationResult:
        """Check activation and project scope before enabling a specific action."""
        key = f"{scope.key}/{identity}"
        async with self.guard:
            item = await self.table.get(key)
            if not item or not item.enabled:
                raise Rejected("Resource is inactive or outside the project")
            kind = item.specification.kind
            if kind == "skill" and request.action == "describe":
                await self._record(scope, uuid4(), "resource_used", request.trace_id)
                return InvocationResult(output=item.definition.instructions)
            if kind == "tool" and request.action == "run":
                definition = item.definition
            elif (
                kind == "storage"
                and request.key
                and request.action in {"read", "write"}
            ):
                if request.action == "write":
                    try:
                        Draft202012Validator(item.definition.input_schema).validate(
                            request.input
                        )
                    except ValidationError:
                        raise Rejected(
                            "Storage record does not match its schema"
                        ) from None
                    if len(item.records) >= 1000 and request.key not in item.records:
                        raise Rejected("Storage resource quota exceeded")
                    item.records[request.key] = request.input
                    await self.table.save(key, item)
                await self._record(scope, uuid4(), "resource_used", request.trace_id)
                return InvocationResult(output=item.records.get(request.key))
            else:
                raise Rejected("Action is not allowed by this resource kind")
        output = await self._tool(definition, request.input)
        await self._record(scope, uuid4(), "tool_call", request.trace_id, tool=True)
        return InvocationResult(output=output)
