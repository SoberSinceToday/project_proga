"""Schedule, incident, and export-safe telemetry contracts."""

from datetime import UTC, datetime
from typing import Literal
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from croniter import croniter
from pydantic import AwareDatetime, Field, model_validator

from infrastructure.spec import Scope
from orchestrator.models import Contract, Key, Text

JobKind = Literal["health", "error_review", "agent_task", "backup"]


class ScheduleSpec(Contract):
    """A recurring command in the owner's time zone and project."""

    name: Key
    cron: Text
    timezone: str = Field(min_length=1, max_length=128)
    kind: JobKind
    miss: Literal["skip", "coalesce", "replay"] = "coalesce"
    overlap: Literal["skip", "queue", "parallel"] = "skip"
    request: Text | None = None
    enabled: bool = True

    @model_validator(mode="after")
    def validate_rule(self) -> "ScheduleSpec":
        """Accept five-field cron and a real IANA time zone."""
        if len(self.cron.split()) != 5 or not croniter.is_valid(self.cron):
            raise ValueError("Expected a five-field cron expression")
        if self.kind == "agent_task" and not self.request:
            raise ValueError("Agent task requires a request")
        try:
            ZoneInfo(self.timezone)
        except (ValueError, ZoneInfoNotFoundError) as error:
            raise ValueError("Unknown IANA time zone") from error
        return self

    def after(self, point: datetime) -> datetime:
        """Compute the next wall-clock occurrence and persist it as UTC."""
        cursor = croniter(
            self.cron,
            point.astimezone(ZoneInfo(self.timezone)),
            max_years_between_matches=4,
        )
        return cursor.get_next(datetime).astimezone(UTC)


class Schedule(Scope):
    """Persisted rule and its scheduling cursor."""

    id: UUID = Field(default_factory=uuid4)
    author: Key
    spec: ScheduleSpec
    next_at: AwareDatetime
    archived: bool = False


class Run(Scope):
    """One idempotent scheduled or manually requested execution."""

    id: UUID
    schedule_id: UUID
    due: AwareDatetime
    kind: JobKind
    actor: Key
    request: Text | None = None
    status: Literal["queued", "running", "succeeded", "failed", "skipped"] = "queued"
    result: str | None = None
    trace_id: UUID = Field(default_factory=uuid4)
    remote_task: UUID | None = None
    polls: int = 0


class Deployment(Scope):
    """Current verified release used to scope health, logs and alerts."""

    release_id: Key
    trace_id: UUID
    monitoring_id: Key
    task_id: UUID | None = None
    cursor: int = 0


class Signal(Scope):
    """A typed Grafana alert bound to the registered release and rule."""

    release_id: Key
    rule: Literal["availability"] = "availability"
    occurrence: Key
    status: Literal["firing", "resolved"] = "firing"


class Incident(Scope):
    """One open incident and an auditable durable recovery cursor."""

    id: UUID = Field(default_factory=uuid4)
    trace_id: UUID = Field(default_factory=uuid4)
    release_id: Key
    release_trace_id: UUID | None = None
    rule: Literal["availability"] = "availability"
    phase: Literal["diagnose", "recover", "verify", "resolved", "escalated"] = (
        "diagnose"
    )
    alerts: list[Key] = Field(default_factory=list)
    repeats: int = 0
    attempts: int = 0
    polls: int = 0
    receipt_pending: bool = False
    events: list[Key] = Field(default_factory=list)
    owner_action: Text | None = None
    next_at: AwareDatetime = Field(default_factory=lambda: datetime.now(UTC))


class Telemetry(Scope):
    """An allowlisted event. No free-form payload is forwarded to telemetry sinks."""

    id: UUID = Field(default_factory=uuid4)
    trace_id: UUID
    type: Key
    outcome: Key
    occurred_at: AwareDatetime = Field(default_factory=lambda: datetime.now(UTC))
    release_id: Key | None = None
    task_id: UUID | None = None
    incident_id: UUID | None = None
    order_id: UUID | None = None
    call_id: UUID | None = None
    model_run_id: UUID | None = None
    duration_ms: int = Field(default=0, ge=0)
    export_pending: bool = True
