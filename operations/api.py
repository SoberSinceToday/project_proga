"""Private operations API for the cabinet, Grafana, and orchestration peers."""

import asyncio
import hashlib
import logging
import os
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Annotated
from uuid import UUID, uuid4

import httpx
from fastapi import FastAPI, Header, HTTPException, Query, Response
from pydantic import AwareDatetime, BaseModel, Field
from sqlalchemy.exc import SQLAlchemyError

from infrastructure.spec import Scope
from infrastructure.state import State, authorize, mount_queue
from orchestrator.models import Key

from .models import Incident, Run, Schedule, ScheduleSpec, Signal, Telemetry
from .peers import DiagnosticModel, PeerError, Peers
from .service import EVENT_TYPES, Operations
from .telemetry import Observability

logger = logging.getLogger(__name__)


class GrafanaAlert(BaseModel):
    """Parse only attributes necessary to reconcile a notification."""

    status: str
    labels: dict[str, str]
    startsAt: AwareDatetime
    fingerprint: str = ""


class GrafanaNotification(BaseModel):
    """A bounded Grafana webhook batch."""

    alerts: list[GrafanaAlert] = Field(max_length=100)


async def repeat(
    label: str, call: Callable[[], Awaitable[None]], seconds: float
) -> None:
    """Keep independent pipelines alive after transient dependency failures."""
    while True:
        try:
            await call()
        except (
            SQLAlchemyError,
            PeerError,
            httpx.HTTPError,
            OSError,
            ValueError,
        ) as error:
            # Log the failing component and error type without raw request contents.
            logger.error("%s pass failed: %s", label, type(error).__name__)
        await asyncio.sleep(seconds)


def make_app(
    state: State,
    service: Operations,
    peer_token: str,
    gateway_token: str,
    alert_token: str,
    client: httpx.AsyncClient | None = None,
) -> FastAPI:
    """Expose operations routes under separate service and alert credentials."""
    if not all((peer_token, gateway_token, alert_token)):
        raise ValueError(
            "Operations service requires peer, cabinet and Grafana credentials"
        )

    async def schedule_pass() -> None:
        """Persist due slots before trying to execute them."""
        await service.due(datetime.now(UTC))
        await service.run_once()

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        """Launch independent scheduling, investigation, probing, and export pipelines."""
        try:
            async with state.open():
                tasks = [
                    asyncio.create_task(service.monitor.run()),
                    asyncio.create_task(repeat("schedules", schedule_pass, 1)),
                    asyncio.create_task(repeat("incidents", service.repair_once, 1)),
                    asyncio.create_task(
                        repeat("health", service.probe_once, service.probe_seconds)
                    ),
                    asyncio.create_task(
                        repeat("telemetry", service.telemetry.flush, 2)
                    ),
                ]
                try:
                    yield
                finally:
                    for task in tasks:
                        task.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)
        finally:
            if client is not None:
                await client.aclose()

    app = FastAPI(title="UKassa operations", lifespan=lifespan)

    def admit(_: Scope) -> None:
        """Accept typed monitoring scope from the authenticated orchestrator."""
        # The worker checks current release and scope against host diagnostics.
        return

    mount_queue(app, service.monitor, peer_token, {"monitor"}, admit)

    @app.get("/health")
    async def healthy() -> dict[str, str]:
        """Expose a simple process liveness endpoint."""
        return {"status": "ok"}

    @app.get("/metrics")
    async def metrics() -> Response:
        """Return Prometheus metrics on the private listener."""
        return Response(
            service.telemetry.metrics(),
            media_type="text/plain; version=0.0.4; charset=utf-8",
        )

    @app.post("/grafana/alerts")
    async def grafana(
        notification: GrafanaNotification,
        authorization: Annotated[str | None, Header()] = None,
    ) -> dict[str, list[str]]:
        """Receive signed-by-secret, project-bound Grafana availability notifications."""
        authorize(authorization, alert_token)
        incidents = []
        for alert in notification.alerts:
            values = alert.labels
            if values.get(
                "alertname"
            ) != "UKassa project availability" or alert.status not in {
                "firing",
                "resolved",
            }:
                continue
            occurrence = hashlib.sha256(
                f"{alert.fingerprint}:{alert.startsAt.isoformat()}".encode()
            ).hexdigest()[:32]
            try:
                signal = Signal.model_validate(
                    {
                        "business_id": values.get("business"),
                        "project_id": values.get("project"),
                        "release_id": values.get("release"),
                        "occurrence": occurrence,
                        "status": alert.status,
                    }
                )
            except ValueError:
                continue
            incident = await service.alert(signal)
            if incident:
                incidents.append(str(incident.id))
        return {"incidents": incidents}

    @app.post("/events", status_code=202)
    async def event(
        value: Telemetry,
        authorization: Annotated[str | None, Header()] = None,
    ) -> dict[str, str]:
        """Ingest only approved categorical events, ignoring sender export flags."""
        authorize(authorization, peer_token)
        if value.type not in EVENT_TYPES or value.outcome not in {
            "started",
            "succeeded",
            "failed",
            "observed",
            "pending",
            "cancelled",
        }:
            raise HTTPException(
                status_code=422, detail="Unsupported telemetry event category"
            )
        value.export_pending = True
        await service.telemetry.append(value)
        return {"id": str(value.id)}

    @app.get("/projects/{project}/schedules")
    async def schedules(
        project: Key,
        x_business_id: Annotated[Key, Header()],
        authorization: Annotated[str | None, Header()] = None,
    ) -> list[dict[str, object]]:
        """List project schedules and their latest execution."""
        authorize(authorization, gateway_token)
        runs = [
            row
            for _, row in await service.runs.all()
            if row.business_id == x_business_id and row.project_id == project
        ]
        response: list[dict[str, object]] = []
        for _, row in await service.clock.all():
            if (
                row.business_id == x_business_id
                and row.project_id == project
                and not row.archived
            ):
                recent = max(
                    (run for run in runs if run.schedule_id == row.id),
                    key=lambda run: run.due,
                    default=None,
                )
                response.append(
                    {
                        "schedule": row,
                        "last": recent,
                        "next_at": row.next_at if row.spec.enabled else None,
                    }
                )
        return response

    @app.post("/projects/{project}/schedules", status_code=201)
    @app.post("/projects/{project}/chat/schedules", status_code=201)
    async def create(
        project: Key,
        spec: ScheduleSpec,
        x_business_id: Annotated[Key, Header()],
        x_actor_id: Annotated[Key, Header()],
        idempotency_key: Annotated[UUID | None, Header()] = None,
        authorization: Annotated[str | None, Header()] = None,
    ) -> Schedule:
        """Create a typed schedule from the owner panel or an authorized chat intent."""
        authorize(authorization, gateway_token)
        return await service.schedule(
            Scope(business_id=x_business_id, project_id=project),
            idempotency_key or uuid4(),
            x_actor_id,
            spec,
        )

    @app.put("/projects/{project}/schedules/{schedule_id}")
    async def update(
        project: Key,
        schedule_id: UUID,
        spec: ScheduleSpec,
        x_business_id: Annotated[Key, Header()],
        x_actor_id: Annotated[Key, Header()],
        authorization: Annotated[str | None, Header()] = None,
    ) -> Schedule:
        """Edit a schedule and recompute the next local-time occurrence."""
        authorize(authorization, gateway_token)
        return await service.schedule(
            Scope(business_id=x_business_id, project_id=project),
            schedule_id,
            x_actor_id,
            spec,
            replace=True,
        )

    @app.post("/projects/{project}/schedules/{schedule_id}/enabled")
    async def pause(
        project: Key,
        schedule_id: UUID,
        enabled: bool,
        x_business_id: Annotated[Key, Header()],
        authorization: Annotated[str | None, Header()] = None,
    ) -> Schedule:
        """Pause or resume a project schedule."""
        authorize(authorization, gateway_token)
        return await service.pause(
            Scope(business_id=x_business_id, project_id=project), schedule_id, enabled
        )

    @app.delete("/projects/{project}/schedules/{schedule_id}")
    async def remove(
        project: Key,
        schedule_id: UUID,
        x_business_id: Annotated[Key, Header()],
        authorization: Annotated[str | None, Header()] = None,
    ) -> Schedule:
        """Remove a schedule from future execution while retaining run history."""
        authorize(authorization, gateway_token)
        return await service.pause(
            Scope(business_id=x_business_id, project_id=project),
            schedule_id,
            False,
            archive=True,
        )

    @app.post("/projects/{project}/schedules/{schedule_id}/runs", status_code=202)
    async def run(
        project: Key,
        schedule_id: UUID,
        x_business_id: Annotated[Key, Header()],
        idempotency_key: Annotated[UUID | None, Header()] = None,
        authorization: Annotated[str | None, Header()] = None,
    ) -> Run:
        """Trigger one independently recorded manual run."""
        authorize(authorization, gateway_token)
        return await service.trigger(
            Scope(business_id=x_business_id, project_id=project),
            schedule_id,
            idempotency_key or uuid4(),
        )

    @app.get("/projects/{project}/schedules/{schedule_id}/runs")
    async def history(
        project: Key,
        schedule_id: UUID,
        x_business_id: Annotated[Key, Header()],
        limit: Annotated[int, Query(ge=1, le=200)] = 50,
        authorization: Annotated[str | None, Header()] = None,
    ) -> list[Run]:
        """Read only a scoped schedule's persisted run receipts."""
        authorize(authorization, gateway_token)
        schedule = await service.clock.get(str(schedule_id))
        if (
            not schedule
            or schedule.business_id != x_business_id
            or schedule.project_id != project
        ):
            raise HTTPException(status_code=404, detail="Unknown schedule")
        values = [
            row for _, row in await service.runs.all() if row.schedule_id == schedule_id
        ]
        return sorted(values, key=lambda row: row.due, reverse=True)[:limit]

    @app.get("/projects/{project}/incidents")
    async def incidents(
        project: Key,
        x_business_id: Annotated[Key, Header()],
        authorization: Annotated[str | None, Header()] = None,
    ) -> list[Incident]:
        """Return scoped incident evidence and current repair state."""
        authorize(authorization, gateway_token)
        return [
            row
            for _, row in await service.incidents.all()
            if row.business_id == x_business_id and row.project_id == project
        ]

    @app.get("/projects/{project}/diagnostics/{trace_id}")
    async def diagnostics(
        project: Key,
        trace_id: UUID,
        x_business_id: Annotated[Key, Header()],
        order_id: UUID | None = None,
        authorization: Annotated[str | None, Header()] = None,
    ) -> dict[str, object]:
        """Build a trace view restricted to the requested project and optional order."""
        authorize(authorization, gateway_token)
        rows = [
            item
            for _, item in await service.telemetry.data.all()
            if item.business_id == x_business_id
            and item.project_id == project
            and item.trace_id == trace_id
            and (order_id is None or item.order_id == order_id)
        ]
        if not rows:
            raise HTTPException(status_code=404, detail="Unknown trace")
        return {
            "links": service.telemetry.links(
                trace_id,
                next((row.model_run_id for row in rows if row.model_run_id), None),
            ),
            "events": sorted(rows, key=lambda row: row.occurred_at),
        }

    @app.get("/projects/{project}/incidents/{incident_id}")
    async def incident_detail(
        project: Key,
        incident_id: UUID,
        x_business_id: Annotated[Key, Header()],
        authorization: Annotated[str | None, Header()] = None,
    ) -> dict[str, object]:
        """Return one incident and scoped links to its and its release's traces."""
        authorize(authorization, gateway_token)
        incident = await service.incidents.get(str(incident_id))
        if (
            not incident
            or incident.business_id != x_business_id
            or incident.project_id != project
        ):
            raise HTTPException(status_code=404, detail="Unknown incident")
        return {
            "incident": incident,
            "links": service.telemetry.links(incident.trace_id, None),
            "release": service.telemetry.links(incident.release_trace_id, None)
            if incident.release_trace_id
            else None,
        }

    return app


def application() -> FastAPI:
    """Load private peer transport and optional telemetry sinks from configuration."""
    state = State(os.environ["CONTROL_DATABASE_URL"], "operations", 850594232)
    client = httpx.AsyncClient(timeout=10)
    peer = os.environ["ORCHESTRATOR_PEER_TOKEN"]
    gateway = os.environ["ORCHESTRATOR_GATEWAY_TOKEN"]
    model, key = (
        os.getenv("OPERATIONS_DIAGNOSIS_MODEL"),
        os.getenv("ORCHESTRATOR_LLM_API_KEY") or os.getenv("OPENROUTER_API_KEY"),
    )
    diagnosis = (
        DiagnosticModel(
            client,
            os.getenv("ORCHESTRATOR_LLM_URL", "https://openrouter.ai/api/v1"),
            key,
            model,
        )
        if model and key
        else None
    )
    service = Operations(
        state,
        Peers(
            client,
            os.environ["ORCHESTRATOR_EXECUTOR_URL"],
            os.environ["ORCHESTRATOR_URL"],
            peer,
            gateway,
        ),
        Observability(
            state,
            client,
            os.getenv("OPERATIONS_OTLP_URL", ""),
            os.getenv("OPERATIONS_GRAFANA_URL", ""),
            os.getenv("LANGSMITH_ENDPOINT", ""),
            os.getenv("LANGSMITH_API_KEY", ""),
            os.getenv("LANGSMITH_PROJECT", "ukassa"),
            os.getenv("LANGSMITH_RUN_URL_PREFIX", ""),
        ),
        diagnosis=diagnosis,
    )
    return make_app(
        state, service, peer, gateway, os.environ["OPERATIONS_ALERT_TOKEN"], client
    )
