"""Expose project releases and operations through scoped cabinet routes."""

from collections.abc import AsyncIterator, Callable, Coroutine
from typing import Annotated, Any, TypeVar
from uuid import UUID

import httpx
from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request
from fastapi.responses import PlainTextResponse
from pydantic import AwareDatetime, BaseModel, Field, TypeAdapter, ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from infrastructure.spec import Health, Scope
from operations.models import Incident, Run, Schedule, ScheduleSpec, Telemetry

from .store import Member, Session

T = TypeVar("T")


class ScheduleRow(BaseModel):
    """One active schedule and its latest execution."""

    schedule: Schedule
    last: Run | None
    next_at: AwareDatetime | None


class IncidentDetail(BaseModel):
    """An incident and links for its trace and the affected release."""

    incident: Incident
    links: dict[str, str]
    release: dict[str, str] | None = None


class Diagnostic(BaseModel):
    """Return trace metadata and related monitoring links."""

    links: dict[str, str]
    events: list[Telemetry] = Field(min_length=1)


class SandboxLog(BaseModel):
    """Bound the upstream text receipt before displaying it."""

    log: str = Field(max_length=65536)


def check_scope(scope: Scope, *rows: Scope) -> None:
    """Reject receipts that do not match the authorized business and project."""
    if any((row.business_id, row.project_id) != (scope.business_id, scope.project_id) for row in rows):
        raise HTTPException(502, "Сервис вернул данные другого проекта")


def check_identifier(actual: UUID, expected: UUID) -> None:
    """Verify that a receipt refers to the requested entity."""
    if actual != expected:
        raise HTTPException(502, "Сервис вернул данные другой записи")


class ProjectServices:
    """Use fixed private endpoints and separate operations and executor credentials."""

    def __init__(self, operations: httpx.AsyncClient, executor: httpx.AsyncClient,
                 gateway_token: str | None, peer_token: str) -> None:
        """Keep both service clients and credentials on the server."""
        self.operations = operations
        self.executor = executor
        self.gateway_token = gateway_token
        self.peer_token = peer_token

    async def request(self, model: TypeAdapter[T], scope: Scope, method: str, suffix: str, *,
                         executor: bool = False, actor: str | None = None,
                         key: UUID | None = None, body: ScheduleSpec | None = None,
                         params: dict[str, str | int] | None = None) -> T:
        """Send the authorized scope and validate a typed receipt without surfacing raw errors."""
        token = self.peer_token if executor else self.gateway_token
        if not token:
            raise HTTPException(503, "Доступ к сервису сопровождения ещё не настроен")
        client = self.executor if executor else self.operations
        project = f"{scope.business_id}/{scope.project_id}" if executor else scope.project_id
        headers = {"Authorization": f"Bearer {token}", "X-Business-Id": scope.business_id}
        if actor is not None:
            headers["X-Actor-Id"] = actor
        if key is not None:
            headers["Idempotency-Key"] = str(key)
        try:
            response = await client.request(method, f"/projects/{project}/{suffix}", headers=headers,
                                            json=body.model_dump(mode="json") if body else None, params=params)
            response.raise_for_status()
            return model.validate_json(response.content)
        except httpx.HTTPStatusError as error:
            code = error.response.status_code
            feedback = {404: "Запись недоступна", 409: "Состояние изменилось. Обновите данные и повторите действие",
                        422: "Проверьте параметры расписания и ближайшее время запуска"}
            if code in feedback:
                raise HTTPException(code, feedback[code]) from None
            raise HTTPException(502, "Сервис проекта не выполнил запрос") from None
        except httpx.RequestError:
            raise HTTPException(503, "Сервис проекта временно недоступен") from None
        except ValidationError:
            raise HTTPException(502, "Сервис проекта вернул некорректные данные") from None


SCHEDULES = TypeAdapter(list[ScheduleRow])
SCHEDULE = TypeAdapter(Schedule)
RUNS = TypeAdapter(list[Run])
RUN = TypeAdapter(Run)
INCIDENTS = TypeAdapter(list[Incident])
INCIDENT = TypeAdapter(IncidentDetail)
DIAGNOSTIC = TypeAdapter(Diagnostic)
HEALTH = TypeAdapter(Health)
LOG = TypeAdapter(SandboxLog)


def mount_monitoring(
    router: APIRouter, peers: ProjectServices,
    database: Callable[[], AsyncIterator[AsyncSession]],
    current: Callable[..., Coroutine[Any, Any, Session]],
    authorize: Callable[[AsyncSession, Session, str], Coroutine[Any, Any, Member]],
    verify_project: Callable[[AsyncSession, str, str], Coroutine[Any, Any, None]],
) -> None:
    """Register a fixed set of browser commands for authorized project owners."""
    DB = Annotated[AsyncSession, Depends(database)]
    Browser = Annotated[Session, Depends(current)]
    CommandKey = Annotated[UUID, Header(alias="Idempotency-Key")]
    prefix = "/api/businesses/{business_id}/projects/{project_id}"

    async def project_scope(business_id: UUID, project_id: UUID, db: DB, session: Browser) -> Scope:
        """Verify ownership and project membership before calling either private service."""
        business, project = str(business_id), str(project_id)
        await authorize(db, session, business)
        await verify_project(db, business, project)
        await db.commit()
        return Scope(business_id=business, project_id=project)

    Project = Annotated[Scope, Depends(project_scope)]

    @router.get(prefix + "/releases/current")
    async def release(scope: Project) -> Health:
        """Show only the version actually selected by the infrastructure service."""
        value = await peers.request(HEALTH, scope, "GET", "health", executor=True)
        check_scope(scope, value)
        return value

    @router.get(prefix + "/sandboxes/{operation}/log", response_class=PlainTextResponse)
    async def sandbox(scope: Project, operation: UUID) -> PlainTextResponse:
        """Open a bounded sandbox log as plain text under the same project access check."""
        receipt = await peers.request(LOG, scope, "GET", f"sandboxes/{operation}/log", executor=True)
        return PlainTextResponse(receipt.log)

    @router.get(prefix + "/schedules")
    async def schedules(scope: Project) -> list[ScheduleRow]:
        """List project schedules, last execution and upcoming slot."""
        rows = await peers.request(SCHEDULES, scope, "GET", "schedules")
        for row in rows:
            check_scope(scope, row.schedule)
            if row.last:
                check_scope(scope, row.last)
                check_identifier(row.last.schedule_id, row.schedule.id)
        return rows

    @router.post(prefix + "/schedules", status_code=201)
    @router.post(prefix + "/chat/schedules", status_code=201)
    async def create(request: Request, scope: Project, spec: ScheduleSpec, session: Browser,
                     key: CommandKey) -> Schedule:
        """Use the caller's command UUID for safe retries of schedule creation."""
        path = "chat/schedules" if request.url.path.endswith("/chat/schedules") else "schedules"
        row = await peers.request(SCHEDULE, scope, "POST", path, actor=session.account_id, body=spec, key=key)
        check_scope(scope, row)
        check_identifier(row.id, key)
        return row

    @router.put(prefix + "/schedules/{identity}")
    async def update(scope: Project, identity: UUID, spec: ScheduleSpec, session: Browser) -> Schedule:
        """Replace the configuration of an existing schedule."""
        row = await peers.request(SCHEDULE, scope, "PUT", f"schedules/{identity}", actor=session.account_id, body=spec)
        check_scope(scope, row)
        check_identifier(row.id, identity)
        return row

    @router.post(prefix + "/schedules/{identity}/enabled")
    async def enabled(scope: Project, identity: UUID, enabled: bool) -> Schedule:
        """Pause or resume the given schedule."""
        row = await peers.request(SCHEDULE, scope, "POST", f"schedules/{identity}/enabled",
                                  params={"enabled": str(enabled).lower()})
        check_scope(scope, row)
        check_identifier(row.id, identity)
        return row

    @router.delete(prefix + "/schedules/{identity}")
    async def archive(scope: Project, identity: UUID) -> Schedule:
        """Remove the schedule from future execution while keeping run receipts."""
        row = await peers.request(SCHEDULE, scope, "DELETE", f"schedules/{identity}")
        check_scope(scope, row)
        check_identifier(row.id, identity)
        return row

    @router.get(prefix + "/schedules/{identity}/runs")
    async def history(scope: Project, identity: UUID,
                      limit: Annotated[int, Query(ge=1, le=200)] = 50) -> list[Run]:
        """Read bounded execution history for the selected schedule."""
        rows = await peers.request(RUNS, scope, "GET", f"schedules/{identity}/runs", params={"limit": limit})
        check_scope(scope, *rows)
        for row in rows:
            check_identifier(row.schedule_id, identity)
        return rows

    @router.post(prefix + "/schedules/{identity}/runs", status_code=202)
    async def run(scope: Project, identity: UUID, key: CommandKey) -> Run:
        """Request a manual execution using a stable command UUID."""
        row = await peers.request(RUN, scope, "POST", f"schedules/{identity}/runs", key=key)
        check_scope(scope, row)
        check_identifier(row.schedule_id, identity)
        return row

    @router.get(prefix + "/incidents")
    async def incidents(scope: Project) -> list[Incident]:
        """List incidents in the selected authorized project."""
        rows = await peers.request(INCIDENTS, scope, "GET", "incidents")
        check_scope(scope, *rows)
        return rows

    @router.get(prefix + "/incidents/{identity}")
    async def incident(scope: Project, identity: UUID) -> IncidentDetail:
        """Open one incident with its own trace and the affected release trace."""
        row = await peers.request(INCIDENT, scope, "GET", f"incidents/{identity}")
        check_scope(scope, row.incident)
        check_identifier(row.incident.id, identity)
        return row

    @router.get(prefix + "/diagnostics/{trace_id}")
    async def diagnostic(scope: Project, trace_id: UUID, order_id: UUID | None = None) -> Diagnostic:
        """Read only the requested project trace and optional matching order events."""
        params = {"order_id": str(order_id)} if order_id is not None else None
        row = await peers.request(DIAGNOSTIC, scope, "GET", f"diagnostics/{trace_id}", params=params)
        check_scope(scope, *row.events)
        for event in row.events:
            check_identifier(event.trace_id, trace_id)
            if order_id is not None and event.order_id != order_id:
                raise HTTPException(502, "Сервис вернул события другого заказа")
        return row
