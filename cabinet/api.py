"""Serve browser settings and the authenticated business context for orchestration."""

import hmac
import os
import secrets
from asyncio import gather
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated
from uuid import UUID

import httpx
from cryptography.fernet import Fernet, InvalidToken
from fastapi import APIRouter, Cookie, Depends, FastAPI, Header, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from sqlalchemy import delete, select
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from orchestrator.models import BusinessContext, Key, Source

from .chat import TaskGateway, mount_chat
from .commerce import Payments, mount_commerce
from .connections import store_connection
from .models import (
    BusinessProfile, BusinessRule, CatalogueInput, CatalogueItem, ConnectionInfo, ContentInput, Credentials, Kind,
    MemberInput, ModelInput, NamedInput, ResolveInput, RoleInput, ShopInput, SourceKind,
)
from .monitoring import ProjectServices, mount_monitoring
from .store import (
    Account, Audit, Business, Connection, Member, Project, RetiredShop, Session, SourceRow,
    Store, digest_token, epoch,
)

STATIC = Path(__file__).with_name("web")
COOKIE = "ukassa_cabinet"
SESSION_SECONDS = 12 * 60 * 60
Labelled = dict[str, str]


def missing() -> HTTPException:
    """Use the same response for missing resources and resources outside the scope."""
    return HTTPException(404, "Запись недоступна")


def trusted(authorization: str | None, token: str | None) -> bool:
    """Verify a configured service credential without exposing authentication details."""
    return bool(token and hmac.compare_digest((authorization or "").encode(), f"Bearer {token}".encode()))


def label(row: Business | Project) -> Labelled:
    """Expose the identifier and display name of a business or project."""
    return {"id": row.id, "name": row.name}


def source_view(row: SourceRow) -> dict[str, object]:
    """Expose stored editable content and include commercial fields for catalogue entries."""
    result: dict[str, object] = {"id": row.id, "kind": row.kind,
                                 "title": row.title, "content": row.content}
    if row.kind == "catalogue":
        result.update(amount_minor=row.amount_minor, currency=row.currency, active=row.active)
    return result


def connection_view(row: Connection) -> Labelled:
    """Expose a connection reference and visible metadata without credential material."""
    return {"kind": row.kind, "label": row.label, "reference": row.reference}


def add_audit(db: AsyncSession, session: Session, business: str, action: str,
              target: str | None = None) -> None:
    """Write actor context with the business mutation in the same transaction."""
    db.add(Audit(business_id=business, actor_id=session.account_id,
                 effective_id=session.test_account_id or session.account_id,
                 role=session.test_role or "owner", test=session.test_role is not None,
                 action=action, target=target))


async def owner(db: AsyncSession, session: Session, business_id: str) -> Member:
    """Deny owner actions in a test session and on businesses without an owner membership."""
    member = await db.get(Member, (business_id, session.account_id))
    if session.test_role or member is None or member.role != "owner":
        raise missing()
    return member


async def require_project(db: AsyncSession, business_id: str, project_id: str) -> None:
    """Verify the persisted project scope independently of service request parameters."""
    project = await db.get(Project, project_id)
    if project is None or project.business_id != business_id:
        raise missing()


def make_app(store: Store, cipher: Fernet, peer_token: str, *, secure_cookie: bool = True,
             model_token: str | None = None, shop_token: str | None = None,
             orchestrator_url: str = "http://127.0.0.1:8090", gateway_token: str | None = None,
             orchestrator_transport: httpx.AsyncBaseTransport | None = None,
             operations_url: str = "http://127.0.0.1:8092", executor_url: str = "http://127.0.0.1:8091",
             operations_transport: httpx.AsyncBaseTransport | None = None,
             executor_transport: httpx.AsyncBaseTransport | None = None,
             payments_url: str = "http://127.0.0.1:8093", payments_token: str | None = None,
             payments_transport: httpx.AsyncBaseTransport | None = None, demo_mode: bool = False) -> FastAPI:
    """Build the cabinet with explicit storage and separate service permissions."""
    tokens = [token for token in (peer_token, model_token, shop_token, gateway_token, payments_token) if token is not None]
    if not peer_token or any(len(token) < 32 for token in tokens) or len(set(tokens)) != len(tokens):
        raise ValueError("Cabinet service tokens must be distinct and at least 32 characters")
    client = httpx.AsyncClient(base_url=orchestrator_url, timeout=8, transport=orchestrator_transport,
                               trust_env=False)
    operations_client = httpx.AsyncClient(base_url=operations_url, timeout=8, transport=operations_transport,
                                          trust_env=False)
    executor_client = httpx.AsyncClient(base_url=executor_url, timeout=10, transport=executor_transport,
                                        trust_env=False)
    payments_client = httpx.AsyncClient(base_url=payments_url, timeout=10, transport=payments_transport,
                                        trust_env=False)

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        """Initialize schema at startup and release database connections at shutdown."""
        async with client, operations_client, executor_client, payments_client:
            try:
                await store.open()
                yield
            finally:
                await store.engine.dispose()

    app = FastAPI(title="UKassa Cabinet", lifespan=lifespan, docs_url=None,
                  redoc_url=None, openapi_url=None)
    app.mount("/assets", StaticFiles(directory=STATIC), name="assets")

    @app.middleware("http")
    async def protect(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
        """Require a same-origin browser request header for writes and prevent sensitive caching."""
        if (request.url.path.startswith("/api/") and request.method not in {"GET", "HEAD", "OPTIONS"}
                and request.headers.get("X-Cabinet-Request") != "1"):
            return JSONResponse({"detail": "Запрос не подтверждён"}, status_code=403)
        response = await call_next(request)
        if request.url.path.startswith(("/api/", "/internal/")):
            response.headers["Cache-Control"] = "no-store"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Content-Security-Policy"] = (
            "default-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'"
        )
        response.headers["Referrer-Policy"] = "no-referrer"
        return response

    @app.exception_handler(RequestValidationError)
    async def invalid(_: Request, error: RequestValidationError) -> JSONResponse:
        """Never include raw request values in an error returned to the browser or a peer."""
        fields = [str(item["loc"][-1]) for item in error.errors()
                  if item["loc"] and item["type"] != "extra_forbidden"]
        return JSONResponse({"detail": "Проверьте данные формы", "fields": fields}, status_code=422)

    async def database() -> AsyncIterator[AsyncSession]:
        """Share one database session per request and roll back failed operations on close."""
        async with store.sessions() as db:
            yield db

    async def current(db: Annotated[AsyncSession, Depends(database)],
                      token: Annotated[str | None, Cookie(alias=COOKIE)] = None) -> Session:
        """Authenticate a browser request by its opaque, expiring session cookie."""
        session = await db.get(Session, digest_token(token)) if token and len(token) == 43 else None
        if session is None or session.expires_at <= epoch():
            raise HTTPException(401, "Войдите в личный кабинет")
        return session

    DB = Annotated[AsyncSession, Depends(database)]
    Browser = Annotated[Session, Depends(current)]
    Bearer = Annotated[str | None, Header(alias="Authorization")]

    project_router = APIRouter()
    mount_chat(project_router, TaskGateway(client, gateway_token), store.dialect,
               database, current, owner, require_project, cipher)
    mount_monitoring(project_router, ProjectServices(operations_client, executor_client, gateway_token, peer_token),
                     database, current, owner, require_project)
    mount_commerce(project_router, Payments(payments_client, payments_token), store.dialect,
                   database, current, require_project, demo_mode=demo_mode)
    app.include_router(project_router)

    @app.get("/", include_in_schema=False)
    async def index() -> FileResponse:
        """Serve the local cabinet interface from the same origin as its API."""
        return FileResponse(STATIC / "index.html", headers={"Cache-Control": "no-cache"})

    @app.get("/health")
    async def health(db: DB) -> dict[str, str]:
        """Verify that the cabinet can still use its persisted data."""
        try:
            await db.execute(select(1))
        except SQLAlchemyError:
            raise HTTPException(503, "База кабинета недоступна") from None
        return {"status": "ok"}

    @app.get("/api/installation/health")
    async def installation_health(db: DB, session: Browser) -> dict[str, str]:
        """Diagnose fixed services only for the actual installation administrator."""
        account = await db.get(Account, session.account_id)
        if session.test_role or not account or not account.installation_admin:
            raise HTTPException(403, "Требуется право администратора установки")

        async def service_health(service: httpx.AsyncClient) -> str:
            """Read the readiness receipt and hide internal addresses and error details."""
            try:
                reply = await service.get("/health", timeout=3)
                reply.raise_for_status()
                payload = reply.json()
                return "available" if isinstance(payload, dict) and payload.get("status") == "ok" else "unavailable"
            except (httpx.HTTPError, ValueError):
                return "unavailable"

        # Release the session transaction before waiting on independently deployed services.
        await db.commit()
        services = {"orchestrator": client, "executor": executor_client, "operations": operations_client}
        if payments_token:
            services["payments"] = payments_client
        statuses = dict(zip(services, await gather(*(service_health(item) for item in services.values())), strict=True))
        return {"cabinet": "available", **statuses, "payments": statuses.get("payments", "unconfigured")}

    @app.post("/api/session", status_code=204)
    async def login(data: Credentials, response: Response, db: DB,
                    previous: Annotated[str | None, Cookie(alias=COOKIE)] = None) -> None:
        """Verify credentials and rotate the session cookie on successful sign-in."""
        account = await db.scalar(select(Account).where(Account.email == data.email))
        password_hash = account.password_hash if account else None
        if not await store.verify_password(data.password.get_secret_value(), password_hash) or account is None:
            raise HTTPException(401, "Неверный email или пароль")
        if previous and len(previous) == 43:
            old = await db.get(Session, digest_token(previous))
            if old:
                if old.test_business_id:
                    add_audit(db, old, old.test_business_id, "test_role.exit")
                await db.delete(old)
        await db.execute(delete(Session).where(Session.expires_at <= epoch()))
        token = secrets.token_urlsafe(32)
        db.add(Session(token_hash=digest_token(token), account_id=account.id,
                       expires_at=epoch() + SESSION_SECONDS))
        await db.commit()
        response.set_cookie(COOKIE, token, max_age=SESSION_SECONDS, httponly=True,
                            secure=secure_cookie, samesite="strict", path="/")

    @app.delete("/api/session", status_code=204)
    async def logout(response: Response, db: DB, session: Browser) -> None:
        """Revoke the current session and audit exit from active test mode."""
        if session.test_business_id:
            add_audit(db, session, session.test_business_id, "test_role.exit")
        await db.delete(session)
        await db.commit()
        response.delete_cookie(COOKIE, secure=secure_cookie, httponly=True, samesite="strict")

    @app.get("/api/session")
    async def identity(db: DB, session: Browser) -> dict[str, object]:
        """List the businesses and roles visible to the authenticated session."""
        account = await db.get(Account, session.account_id)
        assert account is not None
        query = select(Business, Member.role).join(Member).where(Member.account_id == account.id)
        if session.test_business_id:
            query = query.where(Business.id == session.test_business_id)
        rows = (await db.execute(query.order_by(Business.name, Business.id))).all()
        return {"email": account.email, "actor_id": account.id,
                "effective_actor_id": session.test_account_id or account.id,
                "test_role": session.test_role, "installation_admin": account.installation_admin and not session.test_role,
                "demo_mode": demo_mode,
                "can_create_business": account.can_create_business and not session.test_role,
                "businesses": [{**label(business), "role": session.test_role or role}
                               for business, role in rows]}

    @app.post("/api/businesses", status_code=201)
    async def create_business(data: NamedInput, db: DB, session: Browser) -> Labelled:
        """Create a business, its owner membership and the first project atomically."""
        account = await db.get(Account, session.account_id)
        if session.test_role or account is None or not account.can_create_business:
            raise HTTPException(403, "Нет права создавать бизнес")
        business = Business(name=data.name)
        db.add(business)
        await db.flush()
        db.add_all([Member(business_id=business.id, account_id=account.id, role="owner"),
                    Project(business_id=business.id, name="Первый проект")])
        add_audit(db, session, business.id, "business.create", business.id)
        await db.commit()
        return label(business)

    @app.get("/api/businesses/{business_id}/settings")
    async def settings(business_id: UUID, db: DB, session: Browser) -> dict[str, object]:
        """Read the selected business's settings and membership metadata for its owner."""
        scope = str(business_id)
        await owner(db, session, scope)
        projects = await db.scalars(select(Project).where(Project.business_id == scope).order_by(Project.name, Project.id))
        sources = await db.scalars(select(SourceRow).where(SourceRow.business_id == scope)
                                   .order_by(SourceRow.kind, SourceRow.title, SourceRow.id))
        connections = await db.scalars(select(Connection).where(Connection.business_id == scope).order_by(Connection.kind))
        members = (await db.execute(select(Account.id, Account.email, Member.role).join(Member)
                                    .where(Member.business_id == scope).order_by(Account.email))).all()
        return {"projects": [label(row) for row in projects],
                "sources": [source_view(row) for row in sources],
                "connections": [connection_view(row) for row in connections],
                "members": [{"id": account_id, "email": email, "role": role}
                            for account_id, email, role in members]}

    @app.post("/api/businesses/{business_id}/projects", status_code=201)
    async def new_project(business_id: UUID, data: NamedInput, db: DB, session: Browser) -> Labelled:
        """Register a project under the persisted ownership boundary."""
        scope = str(business_id)
        await owner(db, session, scope)
        project = Project(business_id=scope, name=data.name)
        db.add(project)
        await db.flush()
        add_audit(db, session, scope, "project.create", project.id)
        await db.commit()
        return label(project)

    @app.post("/api/businesses/{business_id}/members", status_code=201)
    async def new_member(business_id: UUID, data: MemberInput, db: DB, session: Browser) -> Labelled:
        """Provision a fresh member without granting control over an existing account."""
        scope = str(business_id)
        await owner(db, session, scope)
        account = Account(email=data.email,
                          password_hash=await store.encode_password(data.password.get_secret_value()))
        db.add(account)
        try:
            await db.flush()
        except IntegrityError as error:
            raise HTTPException(409, "Не удалось создать учётную запись с этим email") from error
        db.add(Member(business_id=scope, account_id=account.id, role=data.role))
        add_audit(db, session, scope, "member.create", account.id)
        await db.commit()
        return {"id": account.id, "email": account.email, "role": data.role}

    @app.post("/api/businesses/{business_id}/test-role", status_code=204)
    async def start_test(business_id: UUID, data: RoleInput, db: DB, session: Browser) -> None:
        """Use a persisted member of this business as the effective test identity."""
        scope = str(business_id)
        await owner(db, session, scope)
        member = await db.get(Member, (scope, str(data.member_id)))
        if member is None or member.role == "owner":
            raise missing()
        session.test_business_id = scope
        session.test_account_id = member.account_id
        session.test_role = member.role
        add_audit(db, session, scope, "test_role.enter", member.account_id)
        await db.commit()

    @app.delete("/api/session/test-role", status_code=204)
    async def end_test(db: DB, session: Browser) -> None:
        """Audit the exit before restoring the original role and business list."""
        if session.test_business_id:
            add_audit(db, session, session.test_business_id, "test_role.exit", session.test_account_id)
            session.test_business_id = session.test_account_id = session.test_role = None
            await db.commit()

    @app.get("/api/businesses/{business_id}/audit")
    async def audit(business_id: UUID, db: DB, session: Browser) -> list[dict[str, object]]:
        """Return recent security and settings actions scoped to one owned business."""
        scope = str(business_id)
        await owner(db, session, scope)
        rows = list(await db.scalars(select(Audit).where(Audit.business_id == scope)
                                     .order_by(Audit.at.desc(), Audit.id).limit(100)))
        identities = {person for row in rows for person in (row.actor_id, row.effective_id)}
        labels = dict((await db.execute(select(Account.id, Account.email).where(Account.id.in_(identities)))).all())
        return [{"at": row.at, "actor_id": row.actor_id, "effective_id": row.effective_id,
                 "actor_email": labels.get(row.actor_id), "effective_email": labels.get(row.effective_id),
                 "role": row.role, "test": row.test, "action": row.action, "target": row.target}
                for row in rows]

    async def save_source(db: AsyncSession, session: Session, scope: str, source_id: str,
                          kind: SourceKind, data: ContentInput) -> dict[str, object]:
        """Write an editable item under its immutable business and source type."""
        await owner(db, session, scope)
        row = await db.get(SourceRow, source_id)
        if row is not None and (row.business_id != scope or row.kind != kind):
            raise missing()
        if row is None:
            row = SourceRow(id=source_id, business_id=scope, kind=kind)
            db.add(row)
        row.title, row.content = data.title, data.content
        if isinstance(data, CatalogueInput):
            row.amount_minor, row.currency, row.active = data.amount_minor, data.currency, data.active
        add_audit(db, session, scope, f"{kind}.save", source_id)
        try:
            await db.commit()
        except IntegrityError as error:
            raise HTTPException(409, "Запись уже существует. Обновите список") from error
        return source_view(row)

    @app.put("/api/businesses/{business_id}/content/{kind}/{source_id}")
    async def save_content(business_id: UUID, kind: SourceKind, source_id: UUID,
                           data: ContentInput, db: DB, session: Browser) -> dict[str, object]:
        """Save a text document or rule from the settings interface."""
        if kind == "catalogue":
            raise missing()
        return await save_source(db, session, str(business_id), str(source_id), kind, data)

    @app.put("/api/businesses/{business_id}/catalogue/{source_id}")
    async def save_catalogue(business_id: UUID, source_id: UUID, data: CatalogueInput,
                             db: DB, session: Browser) -> dict[str, object]:
        """Save a price-validated catalogue entry."""
        return await save_source(db, session, str(business_id), str(source_id), "catalogue", data)

    @app.delete("/api/businesses/{business_id}/sources/{source_id}", status_code=204)
    async def remove_source(business_id: UUID, source_id: UUID, db: DB, session: Browser) -> None:
        """Delete an item only within the owned business and record the action."""
        scope = str(business_id)
        await owner(db, session, scope)
        row = await db.get(SourceRow, str(source_id))
        if row is None or row.business_id != scope:
            raise missing()
        await db.delete(row)
        add_audit(db, session, scope, f"{row.kind}.delete", row.id)
        await db.commit()

    async def save_connection(db: AsyncSession, session: Session, scope: str, data: ModelInput | ShopInput) -> Labelled:
        """Authorize and commit a connection configured from business settings."""
        await owner(db, session, scope)
        row = await store_connection(db, store.dialect, cipher, session, scope, data)
        await db.commit()
        return connection_view(row)

    @app.put("/api/businesses/{business_id}/connections/model")
    async def save_model(business_id: UUID, data: ModelInput, db: DB, session: Browser) -> Labelled:
        """Store the chosen OpenRouter model and its protected key."""
        return await save_connection(db, session, str(business_id), data)

    @app.put("/api/businesses/{business_id}/connections/shop")
    async def save_shop(business_id: UUID, data: ShopInput, db: DB, session: Browser) -> Labelled:
        """Store the test shop identifier and its protected key."""
        return await save_connection(db, session, str(business_id), data)

    @app.get("/internal/profile")
    async def profile(business_id: Key, project_id: Key, actor_id: Key, db: DB,
                      authorization: Bearer = None) -> BusinessProfile:
        """Return typed project settings for a trusted peer acting for its owner."""
        if not trusted(authorization, peer_token):
            raise HTTPException(401, "Требуется служебный доступ")
        business, project = await db.get(Business, business_id), await db.get(Project, project_id)
        member = await db.get(Member, (business_id, actor_id))
        if not business or not project or project.business_id != business_id or not member or member.role != "owner":
            raise missing()
        rows = await db.scalars(select(Connection).where(Connection.business_id == business_id).order_by(Connection.kind))
        rules = await db.scalars(select(SourceRow).where(SourceRow.business_id == business_id,
            SourceRow.kind == "rule", SourceRow.active.is_(True)).order_by(SourceRow.title, SourceRow.id))
        return BusinessProfile(business_id=UUID(business_id), business_name=business.name,
            project_id=UUID(project_id), project_name=project.name,
            connections=[ConnectionInfo(kind=row.kind, reference=UUID(row.reference), label=row.label) for row in rows],
            rules=[BusinessRule(id=UUID(rule.id), title=rule.title, content=rule.content) for rule in rules])

    @app.get("/internal/context")
    async def context(business_id: Key, project_id: Key, actor_id: Key, db: DB,
                      authorization: Bearer = None) -> BusinessContext:
        """Provide business-scoped sources and opaque references to the orchestrator."""
        if not trusted(authorization, peer_token):
            raise HTTPException(401, "Требуется служебный доступ")
        await require_project(db, business_id, project_id)
        member = await db.get(Member, (business_id, actor_id))
        if member is None or member.role != "owner":
            raise missing()
        rows = await db.scalars(select(SourceRow).where(SourceRow.business_id == business_id,
                                                       SourceRow.active.is_(True))
                                .order_by(SourceRow.kind, SourceRow.title, SourceRow.id).limit(40))
        sources = []
        for row in rows:
            head = row.title if row.amount_minor is None else (
                f"{row.title} ({row.amount_minor} коп., {row.currency})"
            )
            sources.append(Source(id=row.id, kind=row.kind, reference=f"cabinet:{row.kind}:{row.id}",
                                  content=f"{head}\n{row.content}"[:8000]))
        connections = await db.scalars(select(Connection).where(Connection.business_id == business_id))
        return BusinessContext(sources=sources, connections={row.kind: UUID(row.reference) for row in connections})

    @app.get("/internal/catalogue/{business_id}/{project_id}")
    async def catalogue(business_id: Key, project_id: Key, db: DB,
                        authorization: Bearer = None) -> list[CatalogueItem]:
        """Return active purchasable items only to the scoped payments service."""
        if not trusted(authorization, shop_token):
            raise HTTPException(401, "Требуется служебный доступ")
        await require_project(db, business_id, project_id)
        rows = await db.scalars(select(SourceRow).where(SourceRow.business_id == business_id,
                                                       SourceRow.kind == "catalogue", SourceRow.active.is_(True))
                                .order_by(SourceRow.title, SourceRow.id))
        return [CatalogueItem.model_validate(source_view(row)) for row in rows]

    @app.post("/internal/connections/{reference}/resolve")
    async def resolve(reference: UUID, data: ResolveInput, db: DB,
                      authorization: Bearer = None) -> Labelled:
        """Return one credential to the service assigned to its kind and project scope."""
        if trusted(authorization, model_token):
            kind: Kind = "model"
        elif trusted(authorization, shop_token):
            kind = "shop"
        else:
            raise HTTPException(401, "Требуется служебный доступ")
        await require_project(db, data.business_id, data.project_id)
        row: Connection | RetiredShop | None = await db.get(Connection, str(reference))
        if isinstance(row, Connection) and row.kind != kind:
            raise missing()
        if row is None and kind == "shop":
            row = await db.get(RetiredShop, str(reference))
        if row is None or row.business_id != data.business_id:
            raise missing()
        prefix = f"{row.business_id}:{kind}:"
        try:
            value = cipher.decrypt(row.ciphertext).decode()
        except (InvalidToken, UnicodeDecodeError) as error:
            raise HTTPException(503, "Подключение временно недоступно") from error
        if not value.startswith(prefix):
            raise HTTPException(503, "Подключение временно недоступно")
        secret_field = "api_key" if kind == "model" else "secret_key"
        label_field = "model" if kind == "model" else "shop_id"
        return {label_field: row.label, secret_field: value.removeprefix(prefix)}

    return app


def application() -> FastAPI:
    """Read local or deployment configuration and create the Uvicorn application."""
    database_url = os.environ.get("CABINET_DATABASE_URL") or os.environ["CONTROL_DATABASE_URL"]
    return make_app(Store(database_url), Fernet(os.environ["CABINET_ENCRYPTION_KEY"]),
                    os.environ["ORCHESTRATOR_PEER_TOKEN"],
                    secure_cookie=os.environ.get("CABINET_LOCAL_HTTP") != "1",
                    model_token=os.environ.get("CABINET_MODEL_RESOLVER_TOKEN"),
                    shop_token=os.environ.get("CABINET_SHOP_RESOLVER_TOKEN"),
                    orchestrator_url=os.environ.get("ORCHESTRATOR_URL", "http://127.0.0.1:8090"),
                    gateway_token=os.environ.get("ORCHESTRATOR_GATEWAY_TOKEN"),
                    operations_url=os.environ.get("ORCHESTRATOR_MONITORING_URL", "http://127.0.0.1:8092"),
                    executor_url=os.environ.get("ORCHESTRATOR_EXECUTOR_URL", "http://127.0.0.1:8091"),
                    payments_url=os.environ.get("CABINET_PAYMENTS_URL", "http://127.0.0.1:8093"),
                    payments_token=os.environ.get("CABINET_PAYMENTS_TOKEN"))
