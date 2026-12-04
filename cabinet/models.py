"""Validate settings, identity commands and secret references at the API boundary."""

import re
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, SecretStr, StringConstraints, field_validator

from orchestrator.models import Key, Mode, Text

Name = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=120)]
Role = Literal["owner", "employee", "buyer"]
LimitedRole = Literal["employee", "buyer"]
Kind = Literal["model", "shop"]
SourceKind = Literal["document", "catalogue", "rule"]


class Input(BaseModel):
    """Reject undeclared fields and omit submitted values from printed errors."""

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)


class Credentials(Input):
    """Accept a normalized email identifier and a bounded password."""

    email: Annotated[str, StringConstraints(strip_whitespace=True, max_length=254)]
    password: SecretStr = Field(min_length=12, max_length=256)

    @field_validator("email")
    @classmethod
    def normalize_email(cls, value: str) -> str:
        """Apply the same case-insensitive identifier rules at sign-in and provisioning."""
        if not re.fullmatch(r"[^\s@]+@[^\s@]+\.[^\s@]+", value):
            raise ValueError("Укажите email")
        return value.lower()


class MemberInput(Credentials):
    """Provision a new employee or buyer account under the owner's business."""

    role: LimitedRole


class NamedInput(Input):
    """Create a business or project with a display name."""

    name: Name


class RoleInput(Input):
    """Start a test session as a member of the selected business."""

    member_id: UUID


class ContentInput(Input):
    """Store the text of one document or business rule."""

    title: Name
    content: Text


class CatalogueInput(ContentInput):
    """Store a sellable entry with price in minor currency units."""

    amount_minor: int = Field(strict=True, gt=0, le=100_000_000_000)
    currency: Literal["RUB"] = "RUB"
    active: bool = True


class ModelInput(Input):
    """Store an OpenRouter model identifier and its write-only credential."""

    model: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=200)]
    api_key: SecretStr = Field(min_length=1, max_length=4096)


class ShopInput(Input):
    """Store a test-store identifier and its write-only credential."""

    shop_id: Key
    secret_key: SecretStr = Field(min_length=1, max_length=4096)


class ResolveInput(Input):
    """Require trusted consumers to state the business and project on resolution."""

    business_id: Key
    project_id: Key


class ChatInput(Input):
    """Start a new chat for a project selected by the owner."""

    project_id: UUID
    request: Text
    mode: Mode = "release"
    client_id: UUID | None = None


class NoteInput(Input):
    """Send the owner's clarification to the current task."""

    text: Text


class TaskConnectionInput(Input):
    """Select an existing protected connection for an orchestrator input key."""

    key: Key
    kind: Kind
    event_id: UUID


class TaskModelInput(ModelInput):
    """Accept a model credential in the task's protected form."""

    kind: Literal["model"]


class TaskShopInput(ShopInput):
    """Accept a test shop credential in the task's protected form."""

    kind: Literal["shop"]


class ProtectedConnectionInput(Input):
    """Bind a protected submission to a declared key and stable event ID."""

    key: Key
    event_id: UUID
    connection: Annotated[TaskModelInput | TaskShopInput, Field(discriminator="kind")]


class ConnectionInfo(Input):
    """Expose an opaque credential reference and its public settings."""

    kind: Kind
    reference: UUID
    label: str


class BusinessRule(ContentInput):
    """Expose an active rule with its stable identifier to authorized peers."""

    id: UUID


class BusinessProfile(Input):
    """Describe the authorized business, project and active connections to peer services."""

    business_id: UUID
    business_name: Name
    project_id: UUID
    project_name: Name
    model_provider: Literal["openrouter"] = "openrouter"
    shop_mode: Literal["test"] = "test"
    connections: list[ConnectionInfo]
    rules: list[BusinessRule]


class CatalogueItem(CatalogueInput):
    """Expose the current commercial terms of an active catalogue entry to payments."""

    id: UUID
    kind: Literal["catalogue"] = "catalogue"
