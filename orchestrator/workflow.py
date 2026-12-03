"""Pure state transitions for planning, acceptance, repair, and releases."""

from pydantic import BaseModel, ConfigDict

from .models import (
    AuditReport,
    Delivery,
    Design,
    Event,
    Evidence,
    ExecutionResult,
    Operation,
    Plan,
    Repair,
    Revision,
    Role,
    Stage,
    Task,
    TestReport,
)
from .store import event

# The output schema is part of the role handoff and is checked before every transition.
ROLE_OUTPUTS: dict[str, tuple[Role, type[BaseModel]]] = {
    "plan": ("planner", Plan),
    "repair": ("planner", Repair),
    "architect": ("architect", Design),
    "developer": ("developer", Revision),
    "tester": ("tester", TestReport),
    "auditor": ("auditor", AuditReport),
}
MAX_ATTEMPTS = 3


def available(task: Task) -> set[str]:
    """List available access keys without exposing secret references to model roles."""
    return set(task.provided) | (
        set(task.context.connections) if task.context else set()
    )


def ready(task: Task, stage: Stage) -> bool:
    """Check phase and prerequisites against the latest persisted state."""
    # Started work remains pollable even when another branch needs input.
    return bool(stage.operation) or (
        stage.phase not in {"accepted", "failed"}
        and set(stage.spec.access) <= available(task)
        and all(task.stages[key].phase == "accepted" for key in stage.spec.requires)
    )


def settle(task: Task) -> None:
    """Derive the task's status or create its next delivery checkpoint."""
    if task.status == "stopped" or task.replanning or task.planning or task.error:
        return
    if task.delivery is not None:
        if task.delivery.done:
            task.status = "accepted"
        return
    if all(stage.phase == "accepted" for stage in task.stages.values()):
        # Sandbox-only requests keep the test output and skip public deployment.
        task.delivery = Delivery(action="sandbox")
        task.delivery_attempts += 1
        task.status = "working"
    elif any(ready(task, stage) for stage in task.stages.values()):
        task.status = "working"
    elif any(stage.phase == "failed" for stage in task.stages.values()):
        task.status = "failed"
    else:
        task.status = "waiting_input"


def accept_plan(task: Task, plan: Plan, operation: Operation) -> Event:
    """Install an immutable version and reset execution for its new criteria."""
    if not task.context or set(plan.sources) - {
        source.id for source in task.context.sources
    }:
        raise ValueError("Plan cites unavailable source IDs")
    task.plan_version += 1
    task.plan = plan
    task.stages = {
        spec.id: Stage(spec=spec, plan_version=task.plan_version)
        for spec in plan.stages
    }
    task.planning = None
    task.replanning = False
    if task.delivery:
        task.last_delivery = task.delivery
    task.delivery = None
    task.delivery_attempts = 0
    settle(task)
    return event(
        task,
        "plan_versioned",
        {
            "version": task.plan_version,
            "plan": plan.model_dump(mode="json"),
            "source_references": {
                source.id: source.reference
                for source in task.context.sources
                if source.id in plan.sources
            },
        },
        operation=operation,
    )


def matches(checks: list[Evidence], expected: set[str]) -> bool:
    """Require every declared criterion exactly once."""
    return (
        len(checks) == len(expected)
        and {check.criterion_id for check in checks} == expected
    )


def rework(stage: Stage, findings: list[str]) -> None:
    """Restart the role cycle without treating old evidence as current."""
    stage.feedback = findings
    stage.operation = None
    if stage.attempt >= MAX_ATTEMPTS:
        stage.phase = "failed"
        return
    stage.phase = "repair"
    stage.attempt += 1
    stage.design = None
    stage.revision = None
    stage.test = None
    stage.audit = None


def apply_role(
    task: Task, stage: Stage, result: BaseModel, operation: Operation
) -> Event:
    """Apply a typed role checkpoint after validating criterion coverage."""
    phase = stage.phase
    data: dict[str, object] = {
        "phase": phase,
        "report": result.model_dump(mode="json"),
        "plan_version": stage.plan_version,
        "attempt": stage.attempt,
    }
    stage.operation = None
    if isinstance(result, Repair):
        # Retain original criteria and record a new branch specification revision.
        assert task.plan
        stage.spec = stage.spec.model_copy(update={"goal": result.goal})
        task.plan_version += 1
        stage.plan_version = task.plan_version
        task.plan = task.plan.model_copy(
            update={
                "stages": [
                    stage.spec if item.id == stage.spec.id else item
                    for item in task.plan.stages
                ],
            }
        )
        data.update(
            plan_version=task.plan_version, plan=task.plan.model_dump(mode="json")
        )
        stage.phase = "architect"
    elif isinstance(result, Design):
        stage.design = result
        stage.phase = "developer"
    elif isinstance(result, Revision):
        stage.revision = result
        stage.phase = "tester"
    elif isinstance(result, TestReport):
        # Bind test evidence to both the current Git revision and all stage criteria.
        if not stage.revision or stage.revision.revision != result.revision:
            raise ValueError("The test report refers to a different revision")
        if not matches(result.checks, {item.id for item in stage.spec.criteria}):
            raise ValueError(
                "The test report does not cover the stage's declared criteria"
            )
        stage.test = result
        stage.phase = "auditor"
    elif isinstance(result, AuditReport):
        if not stage.test or stage.test.revision != result.revision:
            raise ValueError("The audit refers to a different revision")
        stage.audit = result
        failed = [
            f"{item.criterion_id}: {item.observed}"
            for item in stage.test.checks
            if not item.passed
        ]
        if result.accepted and not failed:
            stage.phase = "accepted"
        else:
            rework(stage, [*result.findings, *failed])
    else:
        raise TypeError("Unexpected role report")
    data["next_phase"] = stage.phase
    settle(task)
    return event(task, "role_completed", data, stage=stage, operation=operation)


def _redo_after_rollback(task: Task, delivery: Delivery) -> None:
    """Restart affected stages and every dependent stage after a failed deployment."""
    if task.delivery_attempts >= MAX_ATTEMPTS or delivery.verification is None:
        task.status = "failed"
        task.error = "Delivery could not be verified after rollback"
        return
    # Map failed checks to stage owners; unknown failures require coordinated rework.
    failed = {
        item.criterion_id for item in delivery.verification.checks if not item.passed
    }
    affected = {
        stage.spec.id
        for stage in task.stages.values()
        if failed.intersection(item.id for item in stage.spec.criteria)
    } or set(task.stages)
    for _ in task.stages:
        affected.update(
            stage.spec.id
            for stage in task.stages.values()
            if affected.intersection(stage.spec.requires)
        )
    for stage_id in affected:
        rework(
            task.stages[stage_id],
            [
                delivery.verification.reason or "Published acceptance failed",
                *[
                    f"{item.criterion_id}: {item.observed}"
                    for item in delivery.verification.checks
                    if not item.passed
                ],
            ],
        )
    task.last_delivery = delivery
    task.delivery = None
    settle(task)


def apply_delivery(task: Task, result: ExecutionResult, operation: Operation) -> Event:
    """Move through sandbox, publish, verification, and recovery by observed outcomes."""
    delivery = task.delivery
    assert delivery is not None
    action = delivery.action
    delivery.operation = None
    if action == "verify":
        # A green HTTP response alone is insufficient to accept deployment.
        expected = {
            item.id for stage in task.stages.values() for item in stage.spec.criteria
        }
        if not matches(result.checks, expected) or not all(
            check.passed for check in result.checks
        ):
            result = result.model_copy(
                update={
                    "status": "failed",
                    "reason": result.reason or "Acceptance failed",
                }
            )
        delivery.verification = result
        delivery.action = "monitor" if result.status == "succeeded" else "rollback"
    elif result.status != "succeeded":
        task.status = "failed"
        task.error = result.reason or f"{action} failed"
    elif action == "sandbox" and result.artifact and result.expires_at:
        delivery.sandbox = result
        if task.request.mode == "sandbox":
            delivery.done = True
        else:
            delivery.action = "assemble"
    elif action == "assemble" and result.artifact:
        delivery.build = result
        delivery.action = "publish"
    elif action == "publish" and result.release_id and result.url:
        delivery.release = result
        delivery.action = "verify"
    elif action == "monitor" and result.monitoring_id:
        delivery.monitoring = result
        delivery.done = True
    elif action == "rollback":
        delivery.rollback = result
        _redo_after_rollback(task, delivery)
    else:
        task.status = "failed"
        task.error = f"{action} receipt is missing required evidence"
    settle(task)
    return event(
        task,
        "delivery_completed",
        {
            "action": action,
            "receipt": result.model_dump(mode="json"),
            "status": task.status,
            "delivery_attempt": task.delivery_attempts,
        },
        operation=operation,
    )


class Snapshot(BaseModel):
    """Cabinet-facing task state with progress and protected reference redaction."""

    model_config = ConfigDict(extra="forbid")
    id: str
    status: str
    plan_version: int
    plan: Plan | None
    progress: int | None
    stages: list[dict[str, object]]
    pending_inputs: list[dict[str, object]]
    delivery: Delivery | None
    last_delivery: Delivery | None
    last_event: int
    error: str | None


def snapshot(task: Task) -> Snapshot:
    """Build actual stage progress and preserve unknown-duration work as indeterminate."""
    stages: list[dict[str, object]] = []
    missing: set[str] = set()
    for stage in task.stages.values():
        access = set(stage.spec.access) - available(task)
        if stage.phase not in {"accepted", "failed"}:
            missing.update(access)
        state: str = (
            "waiting_input"
            if access and stage.phase not in {"accepted", "failed"}
            else stage.phase
        )
        if state not in {"waiting_input", "accepted", "failed"}:
            if stage.operation:
                state = "waiting_agent"
            elif any(
                task.stages[key].phase != "accepted" for key in stage.spec.requires
            ):
                state = "waiting_dependency"
            else:
                state = "queued"
        stages.append(
            {
                "id": stage.spec.id,
                "phase": stage.phase,
                "state": "stopped" if task.status == "stopped" else state,
                "attempt": stage.attempt,
                "plan_version": stage.plan_version,
                "operation": str(stage.operation.id) if stage.operation else None,
                "revision": stage.revision.model_dump(mode="json")
                if stage.revision
                else None,
                "test": stage.test.model_dump(mode="json") if stage.test else None,
                "audit": stage.audit.model_dump(mode="json") if stage.audit else None,
            }
        )
    done = sum(stage.phase == "accepted" for stage in task.stages.values())
    return Snapshot(
        id=str(task.id),
        status=task.status,
        plan_version=task.plan_version,
        plan=task.plan,
        progress=(100 * done // len(stages))
        if stages and not task.replanning
        else None,
        stages=stages,
        pending_inputs=[
            item.model_dump(mode="json")
            for item in task.plan.inputs
            if item.key in missing
        ]
        if task.plan and task.status in {"working", "waiting_input"}
        else [],
        delivery=task.delivery,
        last_delivery=task.last_delivery,
        last_event=task.last_event,
        error=task.error,
    )
