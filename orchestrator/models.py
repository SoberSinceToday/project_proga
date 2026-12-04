"""Typed and validated task state, commands, and role handoff contracts."""

from datetime import UTC, datetime
from graphlib import CycleError, TopologicalSorter
from typing import Annotated, Literal
from uuid import UUID, uuid4

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    HttpUrl,
    StringConstraints,
    model_validator,
)

Key = Annotated[str, StringConstraints(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,79}$")]
Text = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=8000)
]
Role = Literal["planner", "architect", "developer", "tester", "auditor"]
Phase = Literal[
    "repair", "architect", "developer", "tester", "auditor", "accepted", "failed"
]
Action = Literal[
    "sandbox",
    "assemble",
    "publish",
    "verify",
    "rollback",
    "monitor",
    "prepare_resource",
    "activate_resource",
    "disable_resource",
]
Mode = Literal["release", "sandbox"]
Status = Literal["working", "waiting_input", "failed", "accepted", "stopped"]


class Contract(BaseModel):
    """Reject unknown fields at input and adapter boundaries."""

    model_config = ConfigDict(extra="forbid")


class CreateTask(Contract):
    """Trusted cabinet request and the requested delivery mode."""

    project_id: Key
    request: Text
    mode: Mode = "release"
    chat_id: UUID | None = None
    client_id: Key | None = None


class Source(Contract):
    """A business document, catalogue entry, or rule ready for model use."""

    id: Key
    kind: Literal["document", "catalogue", "rule"]
    reference: Text
    content: Text


class BusinessContext(Contract):
    """Sanitized business profile and available, opaque connection references."""

    sources: list[Source] = Field(max_length=40)
    connections: dict[Key, UUID] = Field(default_factory=dict)
    resource_permissions: list[Key] = Field(default_factory=list, max_length=80)


class Clarification(Contract):
    """A revision request from the owner."""

    text: Text
    command_id: UUID | None = None


class ConnectionProvided(Contract):
    """Cabinet notification pointing to a secret stored outside orchestration."""

    event_id: UUID
    key: Key
    reference: UUID


class AccessRequest(Contract):
    """A protected connection field to display to the owner."""

    key: Key
    prompt: Text
    kind: Literal["model", "shop"] | None = None


class Criterion(Contract):
    """An independently verifiable specification requirement."""

    id: Key
    expected: Text
    check: Text


class ResourceSpec(Contract):
    """Agent proposal to prepare one explicitly described project resource."""

    name: Key
    kind: Literal["storage", "skill", "tool"]
    purpose: Text
    definition: Text
    permissions: list[Key] = Field(default_factory=list, max_length=12)
    criteria: list[Key] = Field(min_length=1, max_length=12)


class StageSpec(Contract):
    """A branch specification with its prerequisites and executor profile."""

    id: Key
    goal: Text
    executor: Key
    requires: list[Key] = Field(default_factory=list)
    access: list[Key] = Field(default_factory=list)
    criteria: list[Criterion] = Field(min_length=1, max_length=20)
    resources: list[ResourceSpec] = Field(default_factory=list, max_length=8)


class Plan(Contract):
    """A complete acyclic, versionable specification proposed by the planner."""

    goal: Text
    rationale: Text
    sources: list[Key] = Field(default_factory=list)
    inputs: list[AccessRequest] = Field(default_factory=list, max_length=20)
    stages: list[StageSpec] = Field(min_length=1, max_length=30)

    @model_validator(mode="after")
    def validate_graph(self) -> "Plan":
        """Require globally addressable criteria and declared prerequisites."""
        # Index stage, criterion, and access keys before validating references.
        graph = {stage.id: stage.requires for stage in self.stages}
        criteria = [item.id for stage in self.stages for item in stage.criteria]
        inputs = {item.key for item in self.inputs}
        if len(graph) != len(self.stages) or len(criteria) != len(set(criteria)):
            raise ValueError("Stage and criterion IDs must be unique")
        if len(inputs) != len(self.inputs):
            raise ValueError("Access keys must be unique")
        for stage in self.stages:
            # Missing predecessors would otherwise become implicit graph nodes.
            if set(stage.requires) - graph.keys() or set(stage.access) - inputs:
                raise ValueError("Unknown stage or access dependency")
            if len({resource.name for resource in stage.resources}) != len(
                stage.resources
            ):
                raise ValueError("Resource names in a stage must be unique")
            if any(
                len(item.criteria) != len(set(item.criteria))
                for item in stage.resources
            ):
                raise ValueError("Resource criteria must be unique")
        try:
            # Materialize the ordering to force explicit cycle detection.
            tuple(TopologicalSorter(graph).static_order())
        except CycleError as error:
            raise ValueError("Stage dependency cycle") from error
        return self


class Repair(Contract):
    """Planner's proposed changes for one rejected branch."""

    goal: Text
    rationale: Text


class Design(Contract):
    """Architect's specification for the assigned stage."""

    specification: Text
    rationale: Text


class Revision(Contract):
    """Development output from the isolated project workspace."""

    revision: Key
    summary: Text


class Evidence(Contract):
    """A real, externally retrievable result for one criterion."""

    criterion_id: Key
    passed: bool
    reference: Text
    observed: Text


class TestReport(Contract):
    """Tester output for the exact revision passed in its input."""

    revision: Key
    checks: list[Evidence] = Field(min_length=1, max_length=20)


class AuditReport(Contract):
    """Auditor's decision and concrete corrections if rejected."""

    revision: Key
    accepted: bool
    findings: list[Text] = Field(default_factory=list, max_length=20)
    rationale: Text

    @model_validator(mode="after")
    def validate_findings(self) -> "AuditReport":
        """Require actionable findings for every rejection."""
        if not self.accepted and not self.findings:
            raise ValueError("A rejection must include corrections")
        return self


class Operation(Contract):
    """Durable identity and retry cursor for an external operation."""

    id: UUID = Field(default_factory=uuid4)
    polls: int = 0
    exhausted: bool = False


class Stage(Contract):
    """Persisted execution checkpoint for one stage."""

    spec: StageSpec
    plan_version: int
    phase: Phase = "architect"
    attempt: int = 1
    operation: Operation | None = None
    design: Design | None = None
    revision: Revision | None = None
    test: TestReport | None = None
    audit: AuditReport | None = None
    feedback: list[Text] = Field(default_factory=list)


class ExecutionResult(Contract):
    """Typed receipt from infrastructure or downstream monitoring."""

    status: Literal["pending", "succeeded", "failed", "cancelled"]
    reason: Text | None = None
    artifact: Text | None = None
    expires_at: AwareDatetime | None = None
    release_id: Key | None = None
    url: HttpUrl | None = None
    checks: list[Evidence] = Field(default_factory=list, max_length=600)
    monitoring_id: Key | None = None
    capability_id: Key | None = None


class Delivery(Contract):
    """Release or sandbox checkpoints and retained result."""

    action: Action
    operation: Operation | None = None
    sandbox: ExecutionResult | None = None
    build: ExecutionResult | None = None
    release: ExecutionResult | None = None
    verification: ExecutionResult | None = None
    rollback: ExecutionResult | None = None
    monitoring: ExecutionResult | None = None
    done: bool = False


class Task(Contract):
    """Full persistent task aggregate, excluding raw secrets."""

    id: UUID = Field(default_factory=uuid4)
    trace_id: UUID = Field(default_factory=uuid4)
    business_id: Key
    actor_id: Key
    request: CreateTask
    status: Status = "working"
    context: BusinessContext | None = None
    notes: list[Text] = Field(default_factory=list)
    clarification_commands: dict[str, Text] = Field(default_factory=dict)
    provided: dict[Key, UUID] = Field(default_factory=dict)
    input_events: dict[str, ConnectionProvided] = Field(default_factory=dict)
    plan: Plan | None = None
    plan_version: int = 0
    replanning: bool = True
    planning: Operation | None = None
    stages: dict[Key, Stage] = Field(default_factory=dict)
    delivery: Delivery | None = None
    last_delivery: Delivery | None = None
    delivery_attempts: int = 0
    last_event: int = 0
    error: str | None = None


class Event(Contract):
    """Append-only event with ordered ID in the task stream."""

    sequence: int
    type: Key
    occurred_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    business_id: Key
    project_id: Key
    task_id: UUID
    actor_id: Key
    trace_id: UUID
    stage_id: Key | None = None
    attempt: int | None = None
    operation_id: UUID | None = None
    data: dict[str, object] = Field(default_factory=dict)
