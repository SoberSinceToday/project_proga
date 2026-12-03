"""Project registration, deployment manifests, and service contracts."""

import hashlib
import re
from pathlib import Path
from typing import Annotated, Literal
from uuid import UUID

from pydantic import Field, StringConstraints, model_validator

from orchestrator.models import Contract, Criterion, Key, ResourceSpec, Text

Kind = Literal[
    "sandbox",
    "assemble",
    "publish",
    "verify",
    "rollback",
    "monitor",
    "prepare_resource",
    "activate_resource",
    "disable_resource",
    "recover",
    "backup",
    "restore",
]
Argument = Annotated[
    str, StringConstraints(min_length=1, max_length=500, pattern=r"^[^\x00-\x1f]+$")
]
PathOnSite = Annotated[
    str, StringConstraints(pattern=r"^/([a-zA-Z0-9_./-]+)?$", max_length=240)
]
ContainerPort = Annotated[int, Field(ge=1024, le=65535)]
Commit = Annotated[str, StringConstraints(pattern=r"^(?:[0-9a-f]{7,40}|[0-9a-f]{64})$")]


class Scope(Contract):
    """Scope asserted by a trusted caller and checked against host registration."""

    business_id: Key
    project_id: Key

    @property
    def key(self) -> str:
        """Return a stable namespaced state key."""
        return f"{self.business_id}/{self.project_id}"

    @property
    def slug(self) -> str:
        """Derive a safe Docker and DNS name without ambiguous case distinctions."""
        return "p-" + hashlib.sha256(self.key.encode()).hexdigest()[:20]


class Command(Scope):
    """Actions and evidence expected by the orchestrator and maintenance service."""

    action: Kind
    task_id: UUID | None = None
    trace_id: UUID | None = None
    mode: Literal["release", "sandbox"] = "release"
    plan_version: int = Field(default=0, ge=0)
    revisions: dict[Key, Commit] = Field(default_factory=dict, max_length=30)
    criteria: list[Criterion] = Field(default_factory=list, max_length=600)
    artifact: Text | None = None
    release_id: Key | None = None
    resource_id: UUID | None = None
    specification: ResourceSpec | None = None
    capability_id: Key | None = None

    @property
    def scope(self) -> Scope:
        """Extract the trusted scope for authorization and locking."""
        return Scope(business_id=self.business_id, project_id=self.project_id)

    @model_validator(mode="after")
    def required_inputs(self) -> "Command":
        """Reject incomplete work before it enters the durable queue."""
        action = self.action
        if action == "sandbox" and not self.revisions:
            raise ValueError("A sandbox requires committed revisions")
        if action in {"assemble", "publish", "restore"} and self.artifact is None:
            raise ValueError("A verified artifact is required")
        if (
            action in {"verify", "rollback", "monitor", "recover"}
            and self.release_id is None
        ):
            raise ValueError("A release ID is required")
        if (
            action in {"prepare_resource", "activate_resource", "disable_resource"}
            and self.resource_id is None
        ):
            raise ValueError("A resource ID is required")
        return self


class Probe(Contract):
    """Bounded relative HTTP verification for a registered criterion."""

    path: PathOnSite
    status: int = Field(default=200, ge=200, le=499)
    contains: Annotated[str, StringConstraints(max_length=160)] | None = None


class Manifest(Contract):
    """Deployment settings declared by committed project source."""

    port: ContainerPort = 8080
    test: list[Argument] = Field(min_length=1, max_length=24)
    health: PathOnSite = "/health"
    checks: dict[Key, Probe] = Field(default_factory=dict, max_length=600)
    database: bool = False
    migrate: list[Argument] = Field(default_factory=list, max_length=24)
    migration_backward_compatible: bool = False

    @model_validator(mode="after")
    def safe_migration(self) -> "Manifest":
        """Require an explicitly compatible migration for releases sharing one database."""
        if self.migrate and (
            not self.database or not self.migration_backward_compatible
        ):
            raise ValueError(
                "Migrations must be backward-compatible and use the project database"
            )
        return self


class Registration(Scope):
    """Host-managed repository and explicit project capability allowlist."""

    repository: Path
    permissions: list[Key] = Field(default_factory=list)
    public_network: bool = False


class Artifact(Scope):
    """Reconciliable isolated image and its originating state."""

    image: str
    manifest: Manifest
    revision: Commit
    tested: bool = False


class Release(Scope):
    """Immutable image and runtime details of a published version."""

    id: Key
    container: str
    ingress: str
    image: str
    port: ContainerPort
    hostname: str
    manifest: Manifest


class Selection(Contract):
    """Persist both the desired release and a previously healthy rollback target."""

    current: Key | None = None
    previous: Key | None = None
    undone: Key | None = None


class RecoveryCursor(Contract):
    """Container start marker captured before a recover operation."""

    started_at: str


class Health(Scope):
    """Sanitized service observations for an automatic repair."""

    release_id: Key | None = None
    healthy: bool = False
    running: bool = False
    error_lines: int = 0
    duration_ms: int = 0
    url: str | None = None


def dns_name(value: str) -> str:
    """Accept a plain DNS host so host configuration cannot inject directives."""
    if len(value) > 253 or not all(
        re.fullmatch(r"[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?", item)
        for item in value.split(".")
    ):
        raise ValueError("Expected a DNS name")
    return value.lower()
