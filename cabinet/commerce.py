"""Serve the buyer, employee and owner views through a private payment contract."""

from collections.abc import AsyncIterator, Callable, Coroutine
from dataclasses import dataclass
from typing import Annotated, Any, Literal, TypeVar
from uuid import NAMESPACE_URL, UUID, uuid5

import httpx
from fastapi import APIRouter, Depends, Header, HTTPException
from pydantic import AwareDatetime, Field, HttpUrl, TypeAdapter, ValidationError, field_validator
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from infrastructure.spec import Scope
from orchestrator.models import Contract, Key, Text

from .models import Input, NoteInput, Role
from .store import Account, Audit, Connection, Member, OrderMessage, Project, Session, SourceRow

T = TypeVar("T")


class OrderInput(Input):
    """Accept only the catalogue item selected by the buyer."""

    catalogue_id: UUID


class AssignmentInput(Input):
    """Assign an active employee of this business or clear the assignment."""

    employee_id: UUID | None


class Payment(Contract):
    """Read the provider's payment state without accepting card data."""

    status: Literal["pending", "reconciling", "paid", "cancelled", "failed"]
    id: Key | None = None
    checkout_url: HttpUrl | None = None
    trace_id: UUID | None = None
    reason: Text | None = None

    @field_validator("checkout_url")
    @classmethod
    def secure_checkout(cls, value: HttpUrl | None) -> HttpUrl | None:
        """Allow only HTTPS checkout URLs without embedded credentials."""
        if value and (value.scheme != "https" or value.username is not None or value.password is not None):
            raise ValueError("Invalid checkout URL")
        return value


class Certificate(Contract):
    """Hold the issued code for the order owner only."""

    code: Text


class Order(Scope):
    """Validate the scoped order and immutable commercial fields from the payment service."""

    id: UUID
    buyer_id: UUID
    employee_id: UUID | None = None
    catalogue_id: UUID
    title: Text
    amount_minor: int = Field(strict=True, gt=0, le=100_000_000_000)
    currency: Literal["RUB"]
    status: Literal["awaiting_payment", "processing", "completed", "cancelled"]
    test: bool
    created_at: AwareDatetime
    payment: Payment | None = None
    certificate: Certificate | None = None


ORDERS = TypeAdapter(list[Order])
ORDER = TypeAdapter(Order)


@dataclass(frozen=True)
class Subject:
    """Carry server-verified actual and effective identity for one business."""

    business: str
    actor: str
    effective: str
    role: Role
    test: bool


def unavailable() -> HTTPException:
    """Return the same response for missing resources and inaccessible resources."""
    return HTTPException(404, "Запись недоступна")


async def subject(db: AsyncSession, session: Session, business: str) -> Subject:
    """Check real membership, scope a test session and revalidate the effective member."""
    actor = await db.get(Member, (business, session.account_id))
    if not actor:
        raise unavailable()
    if session.test_role:
        effective = await db.get(Member, (business, session.test_account_id)) if session.test_account_id else None
        if (session.test_business_id != business or actor.role != "owner" or not effective
                or effective.role != session.test_role):
            raise unavailable()
        return Subject(business, actor.account_id, effective.account_id, effective.role, True)
    return Subject(business, actor.account_id, actor.account_id, actor.role, False)


def visible(access: Subject, project: str, order: Order) -> bool:
    """Enforce role restrictions independently of any upstream filtering."""
    if (order.business_id, order.project_id) != (access.business, project):
        raise HTTPException(502, "Сервис заказов вернул данные другого проекта")
    if access.role == "owner":
        return True
    if order.test != access.test:
        return False
    account = order.buyer_id if access.role == "buyer" else order.employee_id
    return account is not None and str(account) == access.effective


def order_view(access: Subject, order: Order) -> dict[str, object]:
    """Send only the payment and certificate fields appropriate for this role."""
    result = order.model_dump(mode="json", exclude={"buyer_id", "employee_id", "payment", "certificate"})
    if access.role == "owner":
        result["employee_id"] = str(order.employee_id) if order.employee_id else None
    if order.payment:
        payment = {"status": order.payment.status}
        if access.role == "owner":
            payment.update(reason=order.payment.reason, id=order.payment.id,
                           trace_id=str(order.payment.trace_id) if order.payment.trace_id else None)
        if (access.role == "buyer" and order.status != "cancelled" and order.payment.status == "pending"
                and order.payment.checkout_url):
            payment["checkout_url"] = str(order.payment.checkout_url)
        result["payment"] = payment
        if (access.role == "buyer" and order.status == "completed" and order.payment.status == "paid"
                and order.certificate):
            result["certificate"] = order.certificate.model_dump(mode="json")
    return result


class Payments:
    """Call the external order service with explicit scoped server credentials."""

    def __init__(self, client: httpx.AsyncClient, token: str | None) -> None:
        """Store a pooled client and independently configured service token."""
        self.client = client
        self.token = token

    async def request(self, model: TypeAdapter[T], method: str, access: Subject, project: str,
                      path: str = "", *, command: UUID | None = None,
                      payload: dict[str, str | None] | None = None) -> T:
        """Forward verified role context and return a typed receipt without raw errors."""
        if not self.token:
            raise HTTPException(503, "Сервис заказов ещё не подключён")
        headers = {"Authorization": f"Bearer {self.token}", "X-Business-Id": access.business,
                   "X-Actor-Id": access.actor, "X-Effective-Actor-Id": access.effective,
                   "X-Actor-Role": access.role, "X-Test-Mode": str(access.test).lower()}
        if command:
            headers["Idempotency-Key"] = str(command)
        try:
            reply = await self.client.request(method, f"/projects/{project}/orders{path}", headers=headers, json=payload)
            reply.raise_for_status()
            return model.validate_json(reply.content)
        except httpx.HTTPStatusError as error:
            statuses = {404: "Запись недоступна", 409: "Состояние заказа изменилось. Обновите карточку",
                        422: "Проверьте выбранную позицию или состояние заказа", 503: "Сервис заказов временно недоступен"}
            code = error.response.status_code
            if code in statuses:
                raise HTTPException(code, statuses[code]) from None
            raise HTTPException(502, "Сервис заказов не выполнил запрос") from None
        except httpx.RequestError:
            raise HTTPException(503, "Сервис заказов временно недоступен") from None
        except ValidationError:
            raise HTTPException(502, "Сервис заказов вернул некорректные данные") from None


def mount_commerce(
    router: APIRouter, payments: Payments, dialect: str,
    database: Callable[[], AsyncIterator[AsyncSession]],
    current: Callable[..., Coroutine[Any, Any, Session]],
    verify_project: Callable[[AsyncSession, str, str], Coroutine[Any, Any, None]], *, demo_mode: bool = False,
) -> None:
    """Attach business-scoped commerce, payment and conversation commands."""
    DB = Annotated[AsyncSession, Depends(database)]
    Browser = Annotated[Session, Depends(current)]
    Command = Annotated[UUID, Header(alias="Idempotency-Key")]
    business_path = "/api/businesses/{business_id}"
    project_path = business_path + "/projects/{project_id}"
    orders = project_path + "/orders"
    insert = sqlite_insert if dialect == "sqlite" else pg_insert

    async def authorized_project(business_id: UUID, project_id: UUID, db: DB, session: Browser) -> Subject:
        """Obtain the project and actor from the database, never from browser headers."""
        access = await subject(db, session, str(business_id))
        await verify_project(db, access.business, str(project_id))
        await db.commit()
        return access

    Access = Annotated[Subject, Depends(authorized_project)]

    async def load_order(access: Subject, project_id: UUID, order_id: UUID) -> Order:
        """Check order, project, assignment and test mode before exposing or mutating it."""
        project = str(project_id)
        row = await payments.request(ORDER, "GET", access, project, f"/{order_id}")
        if row.id != order_id:
            raise HTTPException(502, "Сервис заказов вернул другую запись")
        if not visible(access, project, row):
            raise unavailable()
        return row

    async def audit(db: AsyncSession, access: Subject, action: str, target: UUID, command: UUID) -> None:
        """Persist one audit event per actual and effective actor, action and command."""
        identity = uuid5(NAMESPACE_URL, f"cabinet/{access.business}/{access.actor}/{access.effective}/{access.test}/{action}/{target}/{command}")
        statement = insert(Audit).values(id=str(identity), business_id=access.business, actor_id=access.actor,
            effective_id=access.effective, role=access.role, test=access.test, action=action, target=str(target))
        await db.execute(statement.on_conflict_do_nothing(index_elements=[Audit.id]))

    @router.get(business_path + "/commerce")
    async def workspace(business_id: UUID, db: DB, session: Browser) -> dict[str, object]:
        """List accessible projects and assignment targets for the current role."""
        access = await subject(db, session, str(business_id))
        projects = await db.scalars(select(Project).where(Project.business_id == access.business).order_by(Project.name, Project.id))
        shop = await db.scalar(select(Connection.reference).where(
            Connection.business_id == access.business, Connection.kind == "shop"))
        result: dict[str, object] = {"role": access.role, "test": access.test, "configured": bool(payments.token),
            "can_checkout": bool(payments.token and shop), "demo_mode": demo_mode,
            "projects": [{"id": row.id, "name": row.name} for row in projects]}
        if access.role == "owner":
            team = (await db.execute(select(Account.id, Account.email).join(Member)
                                     .where(Member.business_id == access.business, Member.role == "employee")
                                     .order_by(Account.email))).all()
            result["employees"] = [{"id": account, "email": email} for account, email in team]
        return result

    @router.get(project_path + "/storefront")
    async def storefront(access: Access, db: DB) -> list[dict[str, object]]:
        """List only active catalogue entries for the authorized buyer or owner."""
        if access.role not in {"buyer", "owner"}:
            raise unavailable()
        rows = await db.scalars(select(SourceRow).where(SourceRow.business_id == access.business,
            SourceRow.kind == "catalogue", SourceRow.active.is_(True)).order_by(SourceRow.title, SourceRow.id))
        return [{"id": row.id, "title": row.title, "content": row.content,
                 "amount_minor": row.amount_minor, "currency": row.currency} for row in rows]

    @router.get(orders)
    async def order_list(project_id: UUID, access: Access) -> list[dict[str, object]]:
        """Return the owner list, assigned employee queue or the buyer's own orders."""
        project = str(project_id)
        rows = await payments.request(ORDERS, "GET", access, project)
        return [order_view(access, row) for row in rows if visible(access, project, row)]

    @router.post(orders, status_code=201)
    async def checkout(project_id: UUID, data: OrderInput, access: Access, db: DB, key: Command) -> dict[str, object]:
        """Submit a buyer order for a catalogue item against a verified business connection."""
        if access.role != "buyer":
            raise unavailable()
        item = await db.get(SourceRow, str(data.catalogue_id))
        if not item or item.business_id != access.business or item.kind != "catalogue" or not item.active:
            raise unavailable()
        shop = await db.scalar(select(Connection.reference).where(
            Connection.business_id == access.business, Connection.kind == "shop"))
        if not shop:
            raise HTTPException(409, "Оформление заказов в этом магазине пока недоступно")
        await db.commit()
        project = str(project_id)
        row = await payments.request(ORDER, "POST", access, project, command=key,
                                     payload={"catalogue_id": str(data.catalogue_id), "shop_reference": shop})
        if not visible(access, project, row) or row.catalogue_id != data.catalogue_id:
            raise HTTPException(502, "Сервис заказов вернул другую запись")
        await audit(db, access, "order.create", row.id, key)
        await db.commit()
        return order_view(access, row)

    @router.get(orders + "/{order_id}")
    async def detail(project_id: UUID, order_id: UUID, access: Access) -> dict[str, object]:
        """Return a role-filtered order receipt."""
        return order_view(access, await load_order(access, project_id, order_id))

    @router.put(orders + "/{order_id}/assignee")
    async def assign(project_id: UUID, order_id: UUID, data: AssignmentInput, access: Access,
                     db: DB, key: Command) -> dict[str, object]:
        """Allow only the real owner to assign an employee of the same business."""
        if access.role != "owner":
            raise unavailable()
        employee = str(data.employee_id) if data.employee_id else None
        if employee:
            member = await db.get(Member, (access.business, employee))
            if not member or member.role != "employee":
                raise unavailable()
        await db.commit()
        original = await load_order(access, project_id, order_id)
        row = await payments.request(ORDER, "PUT", access, str(project_id), f"/{order_id}/assignee",
                                     command=key, payload={"employee_id": employee})
        if not visible(access, str(project_id), row) or row.id != order_id or row.test != original.test:
            raise HTTPException(502, "Сервис заказов вернул другую запись")
        await audit(db, access, "order.assign", order_id, key)
        await db.commit()
        return order_view(access, row)

    @router.post(orders + "/{order_id}/payment/{action}")
    async def payment(project_id: UUID, order_id: UUID, action: Literal["start", "reconcile"],
                      access: Access, db: DB, key: Command) -> dict[str, object]:
        """Allow the buyer to request a payment link or reconciliation for an owned order."""
        if access.role != "buyer":
            raise unavailable()
        original = await load_order(access, project_id, order_id)
        # A known payment is reconciled in place. A retry of start must never ask for another one.
        if action == "start" and original.payment:
            row = original
        elif action == "start" and original.status != "awaiting_payment":
            raise HTTPException(409, "Заказ недоступен для начала оплаты")
        else:
            row = await payments.request(ORDER, "POST", access, str(project_id),
                                         f"/{order_id}/payment/{action}", command=key)
        if not visible(access, str(project_id), row) or row.id != order_id:
            raise HTTPException(502, "Сервис заказов вернул другую запись")
        await audit(db, access, f"payment.{action}", order_id, key)
        await db.commit()
        return order_view(access, row)

    @router.get(orders + "/{order_id}/messages")
    async def messages(project_id: UUID, order_id: UUID, access: Access, db: DB) -> list[dict[str, object]]:
        """Show the order conversation only to the same participants as the order."""
        row = await load_order(access, project_id, order_id)
        history = await db.scalars(select(OrderMessage).where(OrderMessage.business_id == access.business,
            OrderMessage.project_id == str(project_id), OrderMessage.order_id == str(order_id),
            OrderMessage.test == row.test).order_by(OrderMessage.created_at, OrderMessage.id))
        return [{"id": item.id, "role": item.role, "text": item.text, "created_at": item.created_at}
                for item in history]

    @router.put(orders + "/{order_id}/messages/{message_id}", status_code=204)
    async def send(project_id: UUID, order_id: UUID, message_id: UUID, data: NoteInput,
                   access: Access, db: DB) -> None:
        """Save one message and audit receipt atomically for a currently visible order."""
        row = await load_order(access, project_id, order_id)
        identity = (access.business, str(project_id), str(order_id), str(message_id))
        stmt = insert(OrderMessage).values(business_id=identity[0], project_id=identity[1], order_id=identity[2],
            id=identity[3], actor_id=access.actor, effective_id=access.effective, role=access.role, test=row.test, text=data.text)
        await db.execute(stmt.on_conflict_do_nothing(index_elements=[OrderMessage.business_id, OrderMessage.project_id,
                                                                     OrderMessage.order_id, OrderMessage.id]))
        message = await db.get(OrderMessage, identity)
        assert message is not None
        if (message.actor_id, message.effective_id, message.role, message.test, message.text) != (
            access.actor, access.effective, access.role, row.test, data.text,
        ):
            raise HTTPException(409, "Идентификатор сообщения уже используется")
        await audit(db, access, "order.message", order_id, message_id)
        await db.commit()
