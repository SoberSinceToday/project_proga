"""Persistent scheduling, release monitoring, and the incident repair worker."""

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid5

from fastapi import HTTPException

from infrastructure.spec import Command, Health, Scope
from infrastructure.state import Queue, Rejected, State
from orchestrator.models import ExecutionResult

from .models import (
    Deployment,
    Incident,
    JobKind,
    Run,
    Schedule,
    ScheduleSpec,
    Signal,
    Telemetry,
)
from .peers import DiagnosticModel, PeerError, Peers
from .telemetry import Observability

IDENTITIES = UUID("45c61ef2-a4b8-477e-9608-1ac9b3b6f05a")
TERMINAL = {"succeeded", "failed", "skipped"}
CLOSED = {"resolved", "escalated"}
EVENT_TYPES = {
    "task_created",
    "plan_versioned",
    "role_completed",
    "operation_started",
    "operation_failed",
    "delivery_completed",
    "resource_changed",
    "resource_used",
    "resource_prepared",
    "resource_activated",
    "resource_disabled",
    "memory_compacted",
    "memory_extracted",
    "mcp_error",
    "mcp_call",
    "model_call",
    "tool_call",
}


class Operations:
    """Own durable clocks, alert deduplication, and bounded repair attempts."""

    def __init__(
        self,
        state: State,
        peers: Peers,
        observability: Observability,
        probe_seconds: int = 15,
        diagnosis: DiagnosticModel | None = None,
    ) -> None:
        """Keep maintenance and deployment metadata in separate collections."""
        self.clock = state.table("schedules", Schedule)
        self.runs = state.table("runs", Run)
        self.deployments = state.table("deployments", Deployment)
        self.incidents = state.table("incidents", Incident)
        self.signals = state.table("signals", Signal)
        self.telemetry = observability
        self.peers = peers
        self.monitor = Queue(state, self.configure)
        self.guard = asyncio.Lock()
        self.probe_seconds = probe_seconds
        self.diagnosis = diagnosis

    async def configure(self, operation: UUID, command: Command) -> ExecutionResult:
        """Register a verified release and provision two project schedules once."""
        if command.action != "monitor" or not command.release_id:
            raise Rejected("Expected a verified release to monitor")
        try:
            current = await self.peers.health(command.scope)
        except PeerError:
            return ExecutionResult(status="pending")
        if current.release_id != command.release_id or not current.healthy:
            raise Rejected("Monitoring requires the healthy current release")
        identity = uuid5(IDENTITIES, command.scope.key)
        deployment = Deployment(
            **command.scope.model_dump(),
            release_id=command.release_id,
            monitoring_id=identity.hex,
            trace_id=command.trace_id or operation,
            task_id=command.task_id,
        )
        async with self.guard:
            old = await self.deployments.get(command.scope.key)
            if (
                old
                and old.release_id == command.release_id
                and old.task_id == command.task_id
            ):
                deployment = old
            await self.deployments.save(command.scope.key, deployment)
            presets: tuple[tuple[JobKind, str], ...] = (
                ("health", "*/2 * * * *"),
                ("error_review", "*/5 * * * *"),
            )
            for kind, expression in presets:
                spec = ScheduleSpec(
                    name=kind, kind=kind, cron=expression, timezone="UTC"
                )
                schedule_id = uuid5(identity, kind)
                # Preserve owner edits and pauses across repeated release notifications.
                await self.clock.create(
                    str(schedule_id),
                    Schedule(
                        **command.scope.model_dump(),
                        id=schedule_id,
                        author="agent",
                        spec=spec,
                        next_at=spec.after(datetime.now(UTC)),
                    ),
                )
        self.telemetry.observe(current, command.release_id)
        await self.telemetry.append(
            Telemetry(
                **command.scope.model_dump(),
                id=operation,
                trace_id=deployment.trace_id,
                type="monitoring_configured",
                outcome="succeeded",
                release_id=deployment.release_id,
            )
        )
        return ExecutionResult(status="succeeded", monitoring_id=identity.hex)

    async def schedule(
        self,
        scope: Scope,
        identity: UUID,
        author: str,
        spec: ScheduleSpec,
        *,
        replace: bool = False,
    ) -> Schedule:
        """Update next execution atomically with the current definition."""
        now = datetime.now(UTC)
        try:
            next_at = spec.after(now)
        except ValueError as error:
            raise HTTPException(
                status_code=422, detail="Schedule has no run within four years"
            ) from error
        async with self.guard:
            previous = await self.clock.get(str(identity))
            if previous and (previous.key != scope.key or previous.archived):
                raise HTTPException(status_code=404, detail="Unknown schedule")
            if previous and not replace:
                if previous.spec != spec or previous.author != author:
                    raise HTTPException(
                        status_code=409, detail="Schedule ID has different input"
                    )
                return previous
            if replace and previous is None:
                raise HTTPException(status_code=404, detail="Unknown schedule")
            row = Schedule(
                **scope.model_dump(),
                id=identity,
                author=previous.author if previous else author,
                spec=spec,
                next_at=next_at,
            )
            await self.clock.save(str(identity), row)
            return row

    async def pause(
        self, scope: Scope, identity: UUID, enabled: bool, archive: bool = False
    ) -> Schedule:
        """Pause or archive a rule, allowing already running work to retain its history."""
        async with self.guard:
            row = await self.clock.get(str(identity))
            if not row or row.key != scope.key or row.archived:
                raise HTTPException(status_code=404, detail="Unknown schedule")
            row.spec.enabled = enabled
            row.archived = archive
            if enabled:
                row.next_at = row.spec.after(datetime.now(UTC))
            await self.clock.save(str(identity), row)
            return row

    async def _enqueue(
        self,
        row: Schedule,
        identity: UUID,
        due: datetime,
        status: str = "queued",
        reason: str | None = None,
    ) -> Run:
        """Write the execution before advancing the schedule cursor."""
        run = Run.model_validate(
            {
                "business_id": row.business_id,
                "project_id": row.project_id,
                "id": identity,
                "schedule_id": row.id,
                "due": due,
                "kind": row.spec.kind,
                "actor": row.author,
                "request": row.spec.request,
                "status": status,
                "result": reason,
            }
        )
        await self.runs.create(str(identity), run)
        existing = await self.runs.get(str(identity))
        assert existing is not None
        return existing

    async def trigger(self, scope: Scope, schedule_id: UUID, identity: UUID) -> Run:
        """Start a manual run using a caller's stable request identity."""
        async with self.guard:
            row = await self.clock.get(str(schedule_id))
            if not row or row.key != scope.key or row.archived:
                raise HTTPException(status_code=404, detail="Unknown schedule")
            return await self._enqueue(
                row, uuid5(schedule_id, str(identity)), datetime.now(UTC)
            )

    async def due(self, now: datetime) -> None:
        """Apply explicit misfire policy and retain a traceable skipped occurrence."""
        async with self.guard:
            for key, row in await self.clock.all():
                if row.archived or not row.spec.enabled or row.next_at > now:
                    continue
                cursor = row.next_at
                if now - cursor > timedelta(seconds=90) and row.spec.miss != "replay":
                    skipped = row.spec.miss == "skip"
                    await self._enqueue(
                        row,
                        uuid5(row.id, cursor.isoformat()),
                        cursor,
                        "skipped" if skipped else "queued",
                        "Missed runs skipped" if skipped else "Missed runs coalesced",
                    )
                    row.next_at = row.spec.after(now)
                else:
                    # Bound backfill per pass and never lose a recorded occurrence on restart.
                    for _ in range(12):
                        if cursor > now:
                            break
                        await self._enqueue(
                            row, uuid5(row.id, cursor.isoformat()), cursor
                        )
                        cursor = row.spec.after(cursor)
                    row.next_at = cursor
                await self.clock.save(key, row)

    async def _run(self, run: Run) -> None:
        """Resume one scheduled execution without repeating its side effect."""
        try:
            if run.kind in {"health", "error_review"}:
                health = await self.peers.health(run)
                current = await self.deployments.get(run.key)
                if current:
                    self.telemetry.observe(health, current.release_id)
                run.status = (
                    "succeeded"
                    if health.healthy or run.kind == "error_review"
                    else "failed"
                )
                run.result = f"HTTPS healthy={health.healthy}; error lines={health.error_lines}; latency={health.duration_ms}ms"
            elif run.kind == "backup":
                receipt = await self.peers.execute(
                    run.id,
                    Command(
                        business_id=run.business_id,
                        project_id=run.project_id,
                        action="backup",
                        trace_id=run.trace_id,
                    ),
                )
                if receipt.status != "pending":
                    run.status = (
                        "succeeded" if receipt.status == "succeeded" else "failed"
                    )
                    run.result = (
                        receipt.artifact
                        if run.status == "succeeded"
                        else "Backup failed"
                    )
            else:
                assert run.request
                result = await self.peers.agent_task(
                    run.id, run, run.actor, run.request, run.remote_task
                )
                run.remote_task = result.id
                if result.status in {"accepted", "failed", "stopped"}:
                    run.status = (
                        "succeeded" if result.status == "accepted" else "failed"
                    )
                    run.result = f"Agent task {result.status}"
        except PeerError:
            run.result = "Peer unavailable; reconciling the original operation"
        run.polls += 1
        budget = 7200 if run.kind == "agent_task" else 240
        if run.status == "running" and run.polls >= budget:
            run.status = "failed"
            run.result = "Operation did not reach a terminal state in time"
        await self.runs.save(str(run.id), run)
        if run.status in TERMINAL:
            await self.telemetry.append(
                Telemetry(
                    business_id=run.business_id,
                    project_id=run.project_id,
                    id=run.id,
                    trace_id=run.trace_id,
                    type="schedule_finished",
                    outcome=run.status,
                    task_id=run.remote_task,
                )
            )

    async def run_once(self) -> None:
        """Select permitted executions and run unrelated schedules concurrently."""
        active: set[UUID] = set()
        jobs = []
        count = 0
        rows = sorted(
            (run for _, run in await self.runs.all()),
            key=lambda run: (run.status != "running", run.due),
        )
        for run in rows:
            if run.status in TERMINAL:
                continue
            schedule = await self.clock.get(str(run.schedule_id))
            if schedule is None or (schedule.archived and run.status == "queued"):
                run.status = "skipped"
                run.result = "Schedule deleted"
                await self.runs.save(str(run.id), run)
                continue
            if run.schedule_id in active and schedule.spec.overlap != "parallel":
                if schedule.spec.overlap == "skip" and run.status == "queued":
                    run.status = "skipped"
                    run.result = "Earlier run still active"
                    await self.runs.save(str(run.id), run)
                continue
            active.add(run.schedule_id)
            if count >= 16:
                continue
            if run.status == "queued":
                run.status = "running"
                await self.runs.save(str(run.id), run)
            jobs.append(self._run(run))
            count += 1
        await asyncio.gather(*jobs)

    async def alert(self, signal: Signal) -> Incident | None:
        """Bind an alert occurrence once and aggregate repeats into one open incident."""
        key = f"{signal.key}/{signal.release_id}/{signal.occurrence}"
        async with self.guard:
            deployment = await self.deployments.get(signal.key)
            if not deployment or deployment.release_id != signal.release_id:
                return None
            previous = await self.signals.get(key)
            rows = [
                incident
                for _, incident in await self.incidents.all()
                if incident.key == signal.key
                and incident.release_id == signal.release_id
            ]
            current = next((item for item in rows if item.phase not in CLOSED), None)
            if previous:
                original = next(
                    (item for item in rows if signal.occurrence in item.alerts), None
                )
                if current is None or (
                    original is not None and original.id != current.id
                ):
                    return original
            if signal.status == "resolved":
                # An external resolved message alone is not proof of restoration.
                return current
            if current is None:
                current = Incident(
                    business_id=signal.business_id,
                    project_id=signal.project_id,
                    release_id=signal.release_id,
                    release_trace_id=deployment.trace_id,
                    alerts=[signal.occurrence],
                    events=["alert_received"],
                )
            else:
                current.repeats += 1
                if signal.occurrence not in current.alerts:
                    current.alerts.append(signal.occurrence)
            await self.incidents.save(str(current.id), current)
            await self.signals.create(key, signal)
            await self.telemetry.append(
                Telemetry(
                    business_id=signal.business_id,
                    project_id=signal.project_id,
                    trace_id=current.trace_id,
                    id=uuid5(current.id, signal.occurrence),
                    incident_id=current.id,
                    release_id=current.release_id,
                    type="alert_received",
                    outcome="observed",
                )
            )
            return current

    async def _phase(self, incident: Incident) -> None:
        """Diagnose the observed symptom, repair at most once per attempt, then verify."""
        phase = incident.phase
        event = "diagnosis_checked"
        try:
            deployment = await self.deployments.get(incident.key)
            if deployment is None or deployment.release_id != incident.release_id:
                incident.phase = "resolved"
                event = "release_replaced"
            elif phase == "recover":
                operation = uuid5(incident.id, f"recovery:{incident.attempts}")
                receipt = await self.peers.execute(
                    operation,
                    Command(
                        business_id=incident.business_id,
                        project_id=incident.project_id,
                        action="recover",
                        release_id=incident.release_id,
                        trace_id=incident.trace_id,
                    ),
                )
                if receipt.status == "pending":
                    incident.receipt_pending = True
                    event = "awaiting_recovery"
                else:
                    incident.receipt_pending = False
                    incident.phase = "verify"
                    event = (
                        "recovery_received"
                        if receipt.status == "succeeded"
                        else "recovery_rejected"
                    )
            else:
                health = await self.peers.health(incident)
                self.telemetry.observe(health, incident.release_id)
                if health.healthy:
                    incident.phase = "resolved"
                    event = "https_verified"
                elif incident.attempts >= 3 or health.release_id != incident.release_id:
                    incident.phase = "escalated"
                    incident.owner_action = "Проверьте доступность хоста, записи HTTPS и контейнер текущего релиза."
                    event = "owner_action_required"
                else:
                    event = await self._decide(incident, health)
        except PeerError:
            event = "diagnostics_unavailable"
        incident.polls += 1
        if incident.polls >= 45 and incident.phase not in CLOSED:
            incident.phase = "escalated"
            incident.owner_action = (
                "Проверьте подключение к управляющему сервису и состояние хоста."
            )
            event = "owner_action_required"
        incident.next_at = datetime.now(UTC) + timedelta(
            seconds=2 if incident.receipt_pending else 1
        )
        incident.events.append(event)
        async with self.guard:
            # Preserve alerts added while an HTTP call was in progress.
            updated = await self.incidents.get(str(incident.id))
            if updated:
                incident.repeats = updated.repeats
                incident.alerts = updated.alerts
            await self.incidents.save(str(incident.id), incident)
        await self.telemetry.append(
            Telemetry(
                business_id=incident.business_id,
                project_id=incident.project_id,
                trace_id=incident.trace_id,
                id=uuid5(incident.id, f"phase:{incident.polls}"),
                incident_id=incident.id,
                release_id=incident.release_id,
                type="incident_step",
                outcome=event,
            )
        )

    async def repair_once(self) -> None:
        """Run one step per open incident without starting overlapping recoveries."""
        now = datetime.now(UTC)
        incidents = [
            item
            for _, item in await self.incidents.all()
            if item.phase not in CLOSED and item.next_at <= now
        ]
        await asyncio.gather(*(self._phase(item) for item in incidents[:12]))

    async def _decide(self, incident: Incident, health: Health) -> str:
        """Optionally consult the model while enforcing the deterministic service repair policy."""
        action = "restart"
        if self.diagnosis:
            try:
                action = (await self.diagnosis.assess(health, incident.attempts)).action
            except PeerError:
                # The fixed policy remains available when the model is offline.
                pass
            else:
                await self.telemetry.append(
                    Telemetry(
                        business_id=incident.business_id,
                        project_id=incident.project_id,
                        trace_id=incident.trace_id,
                        id=uuid5(incident.id, f"diagnosis:{incident.polls}"),
                        incident_id=incident.id,
                        release_id=incident.release_id,
                        type="model_call",
                        model_run_id=uuid5(incident.id, f"model:{incident.polls}"),
                        outcome=action,
                    )
                )
        if action == "escalate" and incident.attempts > 0 and health.running:
            incident.phase = "escalated"
            incident.owner_action = "Контейнер работает. Проверьте DNS, сертификат и опубликованный маршрут."
            return "owner_action_required"
        incident.attempts += 1
        incident.phase = "recover"
        return "runtime_down" if not health.running else "https_probe_failed"

    async def probe_once(self) -> None:
        """Publish HTTPS availability and import events for verified deployments."""

        async def probe(item: Deployment) -> None:
            """Check a registered release without accepting targets from webhook input."""
            try:
                health = await self.peers.health(item)
                self.telemetry.observe(health, item.release_id)
            except PeerError:
                self.telemetry.observe(
                    Health(
                        business_id=item.business_id,
                        project_id=item.project_id,
                        release_id=item.release_id,
                    ),
                    item.release_id,
                )
            if item.task_id:
                await self._events(item)

        deployments = [item for _, item in await self.deployments.all()]
        for start in range(0, len(deployments), 12):
            await asyncio.gather(
                *(probe(item) for item in deployments[start : start + 12])
            )

    async def _events(self, deployment: Deployment) -> None:
        """Import typed summaries, never copying chat, model, tool or payment bodies."""
        task_id = deployment.task_id
        assert task_id is not None
        try:
            rows = await self.peers.events(deployment, task_id, deployment.cursor)
        except PeerError:
            return
        cursor = deployment.cursor
        for row in rows:
            sequence, kind = row.get("sequence"), row.get("type")
            if not isinstance(sequence, int) or sequence <= cursor:
                continue
            cursor = sequence
            if not isinstance(kind, str) or kind not in EVENT_TYPES:
                continue
            data = row.get("data", {})
            phase = data.get("phase") if isinstance(data, dict) else None
            # A completed role is a model operation. Derive one stable traceable LangSmith run.
            model = (
                uuid5(task_id, f"model:{sequence}")
                if phase
                in (
                    "plan",
                    "repair",
                    "architect",
                    "developer",
                    "tester",
                    "auditor",
                )
                or kind == "plan_versioned"
                else None
            )
            await self.telemetry.append(
                Telemetry(
                    business_id=deployment.business_id,
                    project_id=deployment.project_id,
                    id=uuid5(task_id, f"event:{sequence}"),
                    trace_id=deployment.trace_id,
                    type="model_call" if model else kind,
                    outcome="observed",
                    task_id=task_id,
                    release_id=deployment.release_id,
                    model_run_id=model,
                )
            )
        async with self.guard:
            actual = await self.deployments.get(deployment.key)
            if (
                actual
                and actual.task_id == task_id
                and actual.release_id == deployment.release_id
            ):
                actual.cursor = max(cursor, actual.cursor)
                await self.deployments.save(deployment.key, actual)
