"""Asynchronous payment domain with a durable reservation and atomic issuance."""

import asyncio
import json
import re
import secrets
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal, DecimalException
from pathlib import Path
from typing import Protocol
from urllib.parse import urlsplit
from uuid import UUID, uuid4

from sqlalchemy import bindparam, text
from sqlalchemy.engine import URL, RowMapping
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine


@dataclass(frozen=True)
class Scope:
    """Verified identity and project membership supplied by the cabinet server."""

    business: str
    project: str
    actor: str
    role: str
    staff_order_ids: tuple[str, ...] = ()


@dataclass(frozen=True)
class Offer:
    """Available catalog position resolved by the cabinet for the verified scope."""

    amount: Decimal
    currency: str
    terms: str


@dataclass(frozen=True)
class Shop:
    """Verified shop and stable secret reference, scoped by the cabinet."""

    id: str
    connection: str
    test: bool


class Cabinet(Protocol):
    """Server-side catalog and connection lookup contract."""

    async def offer(self, scope: Scope, sku: str) -> Offer: ...
    async def shop(self, scope: Scope) -> Shop: ...


class Gateway(Protocol):
    """Tools scoped to one test shop by its MCP credential."""

    async def tools(self, shop: Shop) -> set[str]: ...
    async def call(self, shop: Shop, name: str, args: dict) -> dict: ...


class EventSink(Protocol):
    """Delivery contract for the sanitized, retryable operations outbox."""

    async def publish(self, event: RowMapping) -> None:
        """Deliver an event with its stable identity."""


class PaymentError(Exception):
    """A safe, fixed error message that may be returned to the caller."""


REQUIRED = {"create_payment", "get_payment", "get_payments_list"}
TERMINAL = {"issued", "canceled"}


class Payments:
    """Persist order, payment state, certificate and correlation events on local disk."""

    def __init__(
        self, database_url: str | URL, cabinet: Cabinet, gateway: Gateway
    ) -> None:
        """Accept the platform database URL and cabinet/provider dependencies."""
        self.engine = create_async_engine(database_url)
        if self.engine.dialect.name not in {"postgresql", "sqlite"}:
            raise ValueError("Payments supports PostgreSQL and SQLite")
        self.cabinet = cabinet
        self.gateway = gateway

    @asynccontextmanager
    async def _transaction(self, write: bool = False) -> AsyncIterator[AsyncConnection]:
        """Serialize short writes across workers without locking during provider calls."""
        async with self.engine.begin() as db:
            if self.engine.dialect.name == "sqlite":
                await db.exec_driver_sql("PRAGMA foreign_keys=ON")
                if write:
                    await db.exec_driver_sql("BEGIN IMMEDIATE")
            elif write:
                await db.execute(text("SELECT pg_advisory_xact_lock(850594233)"))
            yield db

    async def migrate(self) -> None:
        """Apply the initial idempotent schema before accepting requests."""
        sql = Path(__file__).with_name("001.sql").read_text(encoding="utf-8")
        if self.engine.dialect.name == "postgresql":
            sql = sql.replace(
                "sequence INTEGER PRIMARY KEY", "sequence BIGSERIAL PRIMARY KEY"
            )
        async with self._transaction(True) as db:
            for statement in sql.strip().rstrip(";").split(";"):
                await db.exec_driver_sql(statement)

    async def close(self) -> None:
        """Release database connections during the cabinet's shutdown."""
        await self.engine.dispose()

    async def verify(self, scope: Scope) -> dict:
        """Return pre-release capability evidence for the project's test shop."""
        if scope.role != "owner":
            raise PermissionError
        shop = await self.cabinet.shop(scope)
        if not shop.test:
            raise PaymentError("Требуется тестовый магазин")
        try:
            async with asyncio.timeout(25):
                available = await self.gateway.tools(shop)
        except (PaymentError, TimeoutError, OSError):
            raise PaymentError("Проверка MCP недоступна") from None
        evidence = {
            "check_id": uuid4().hex,
            "business": scope.business,
            "project": scope.project,
            "shop": shop.id,
            "tools": sorted(REQUIRED & available),
            "ok": REQUIRED <= available,
            "checked_at": datetime.now(UTC).isoformat(),
        }
        async with self._transaction(True) as db:
            await db.execute(
                text("""INSERT INTO payment_checks(id,business,project,evidence)
                         VALUES (:id,:business,:project,:evidence)"""),
                {
                    "id": evidence["check_id"],
                    "business": scope.business,
                    "project": scope.project,
                    "evidence": json.dumps(evidence),
                },
            )
        return evidence

    async def check(self, scope: Scope, check_id: str) -> dict:
        """Load pre-release MCP evidence within the owner's project."""
        if scope.role != "owner":
            raise PermissionError
        async with self._transaction() as db:
            evidence = await db.scalar(
                text("""SELECT evidence FROM payment_checks
                        WHERE business=:business AND project=:project AND id=:id"""),
                {"business": scope.business, "project": scope.project, "id": check_id},
            )
        if evidence is None:
            raise LookupError("Проверка MCP не найдена")
        return json.loads(evidence)

    async def _select(
        self, db: AsyncConnection, scope: Scope, field: str, value: str
    ) -> RowMapping | None:
        """Load a single order within the verified role and scope."""
        if field not in {"id", "request_key"}:
            raise ValueError("Invalid lookup")
        if scope.role not in {"buyer", "staff", "owner"}:
            raise PermissionError
        query = f"""SELECT o.*, c.code FROM payment_orders o
                    LEFT JOIN payment_certificates c ON c.order_id = o.id
                    WHERE o.business=:business AND o.project=:project AND o.{field}=:value"""
        args = {"business": scope.business, "project": scope.project, "value": value}
        if scope.role == "buyer":
            query += " AND o.buyer=:buyer"
            args["buyer"] = scope.actor
        if scope.role == "staff" and value not in scope.staff_order_ids:
            return None
        return (await db.execute(text(query), args)).mappings().one_or_none()

    async def _read(self, scope: Scope, order_id: str) -> RowMapping:
        """Load a visible order or report a scope-independent missing record."""
        async with self._transaction() as db:
            row = await self._select(db, scope, "id", order_id)
        if row is None:
            raise LookupError("Заказ не найден")
        return row

    def _view(self, scope: Scope, row: RowMapping) -> dict:
        """Expose buyer checkout fields and owner-only payment diagnostics."""
        result = {
            key: row[key]
            for key in ("id", "sku", "amount", "currency", "terms", "status", "reason")
        }
        if scope.role == "buyer":
            result.update(
                payment_url=row["payment_url"] if row["status"] == "pending" else None,
                certificate=row["code"],
            )
        if scope.role == "owner":
            result.update(
                operation=row["operation"],
                payment_id=row["payment_id"],
                shop=row["shop"],
                call_id=row["call_id"],
                trace_id=row["trace_id"],
            )
        return result

    async def orders(self, scope: Scope, after: str = "") -> list[dict]:
        """List the project queue for staff and owners with an order-ID cursor."""
        if scope.role not in {"staff", "owner"}:
            raise PermissionError

        if scope.role == "staff" and not scope.staff_order_ids:
            return []
        query = """SELECT * FROM payment_orders WHERE business=:business AND project=:project
                   AND id>:after"""
        params = {"business": scope.business, "project": scope.project, "after": after}
        if scope.role == "staff":
            query += " AND id IN :assigned"
            params["assigned"] = scope.staff_order_ids
        statement = text(query + " ORDER BY id LIMIT 100")
        if scope.role == "staff":
            statement = statement.bindparams(bindparam("assigned", expanding=True))
        async with self._transaction() as db:
            rows = (await db.execute(statement, params)).mappings()
            return [self._view(scope, row) for row in rows]

    async def status(self, scope: Scope, order_id: str) -> dict:
        """Return the most recently recorded state without contacting MCP."""
        return self._view(scope, await self._read(scope, order_id))

    async def _event(
        self,
        db: AsyncConnection,
        row: RowMapping,
        call_id: str,
        trace_id: str,
        status: str,
        reason: str | None = None,
    ) -> None:
        """Persist a sanitized event with the order and update diagnostic correlation."""
        await db.execute(
            text("""INSERT INTO payment_events
            (event_id,business,project,order_id,operation,call_id,trace_id,status,reason,recorded_at)
            VALUES (:event_id,:business,:project,:order_id,:operation,:call_id,:trace_id,
                    :status,:reason,:recorded_at)"""),
            {
                "event_id": uuid4().hex,
                "business": row["business"],
                "project": row["project"],
                "order_id": row["id"],
                "operation": row["operation"],
                "call_id": call_id,
                "trace_id": trace_id,
                "status": status,
                "reason": reason,
                "recorded_at": datetime.now(UTC).isoformat(),
            },
        )
        await db.execute(
            text("""UPDATE payment_orders SET call_id=:call, trace_id=:trace
                                 WHERE id=:id"""),
            {"call": call_id, "trace": trace_id, "id": row["id"]},
        )

    async def events(self, scope: Scope, after: int = 0) -> list[dict]:
        """Read a scoped page of diagnostic events for the owner."""
        if scope.role != "owner":
            raise PermissionError
        async with self._transaction() as db:
            rows = (
                await db.execute(
                    text("""SELECT * FROM payment_events
                WHERE business=:business AND project=:project AND sequence>:after
                ORDER BY sequence LIMIT 100"""),
                    {
                        "business": scope.business,
                        "project": scope.project,
                        "after": after,
                    },
                )
            ).mappings()
            return [dict(row) for row in rows]

    async def publish_events(self, sink: EventSink) -> None:
        """Deliver pending events, keeping failures durable for the next pass."""
        async with self._transaction() as db:
            events = (
                (
                    await db.execute(
                        text("""SELECT * FROM payment_events
                    WHERE published_at IS NULL ORDER BY sequence LIMIT 100""")
                    )
                )
                .mappings()
                .all()
            )
        for event in events:
            await sink.publish(event)
            async with self._transaction(True) as db:
                await db.execute(
                    text("""UPDATE payment_events SET published_at=:now
                                         WHERE event_id=:event_id"""),
                    {
                        "now": datetime.now(UTC).isoformat(),
                        "event_id": event["event_id"],
                    },
                )

    async def create(self, scope: Scope, sku: str, key: str, trace_id: UUID) -> dict:
        """Reserve once per buyer request and request the hosted payment URL."""
        if scope.role != "buyer":
            raise PermissionError
        if not re.fullmatch(r"[A-Za-z0-9._-]{1,128}", key):
            raise PaymentError("Некорректный ключ запроса")
        call_id = uuid4().hex

        async with self._transaction() as db:
            row = await self._select(db, scope, "request_key", key)
        if row is None:
            offer = await self.cabinet.offer(scope, sku)
            shop = await self.cabinet.shop(scope)
            if (
                not shop.test
                or not offer.amount.is_finite()
                or not 0 < offer.amount <= 999_999_999
                or offer.amount != round(offer.amount, 2)
                or not re.fullmatch(r"[A-Z]{3}", offer.currency)
            ):
                raise PaymentError("Некорректная позиция или тестовое подключение")
            try:
                async with asyncio.timeout(25):
                    available = await self.gateway.tools(shop)
            except (PaymentError, TimeoutError, OSError):
                raise PaymentError("Проверка MCP недоступна") from None
            if not REQUIRED <= available:
                raise PaymentError("В подключении отсутствуют необходимые инструменты")

            async with self._transaction(True) as db:
                row = await self._select(db, scope, "request_key", key)
                reserved = row is None
                if reserved:
                    order_id, operation = uuid4().hex, uuid4().hex
                    await db.execute(
                        text("""INSERT INTO payment_orders
                       (id,business,project,buyer,sku,request_key,shop,connection,
                        amount,currency,terms,operation,created_at,status,reason)
                       VALUES (:id,:business,:project,:buyer,:sku,:key,:shop,:connection,
                               :amount,:currency,:terms,:operation,:created_at,'review',:reason)"""),
                        {
                            "id": order_id,
                            "business": scope.business,
                            "project": scope.project,
                            "buyer": scope.actor,
                            "sku": sku,
                            "key": key,
                            "shop": shop.id,
                            "connection": shop.connection,
                            "amount": format(offer.amount, ".2f"),
                            "currency": offer.currency,
                            "terms": offer.terms,
                            "operation": operation,
                            "created_at": datetime.now(UTC).isoformat(),
                            "reason": "Ожидается результат создания платежа",
                        },
                    )
                    row = await self._select(db, scope, "id", order_id)
                    assert row is not None
                    await self._event(db, row, call_id, trace_id.hex, "create_started")

            assert row is not None
            if reserved:
                await self._process(scope, row, trace_id.hex, call_id, create=True)
                row = await self._read(scope, row["id"])
        if row["sku"] != sku:
            raise PaymentError("Ключ запроса уже связан с другой позицией")
        return self._view(scope, row)

    async def reconcile(self, scope: Scope, order_id: str, trace_id: UUID) -> dict:
        """Refresh from the original shop and issue a certificate after verification."""
        row = await self._read(scope, order_id)
        if row["status"] not in TERMINAL:
            await self._process(scope, row, trace_id.hex, uuid4().hex, create=False)
        return await self.status(scope, order_id)

    async def _recover(self, shop: Shop, row: RowMapping) -> str:
        """Find exactly one matching payment by the random operation marker."""
        args = {
            "limit": 100,
            "created_at_gte": (
                datetime.fromisoformat(row["created_at"]) - timedelta(minutes=5)
            ).isoformat(),
        }
        candidates: set[str] = set()
        for _ in range(10):
            page = await self.gateway.call(shop, "get_payments_list", args)
            for item in page["items"]:
                if item.get("description") == self._marker(row):
                    payment_id = item["id"]
                    if not isinstance(payment_id, str) or not payment_id:
                        raise ValueError("Invalid payment ID")
                    candidates.add(payment_id)
            cursor = page.get("next_cursor")
            if not cursor:
                if len(candidates) == 1:
                    return candidates.pop()
                break
            args["next_cursor"] = cursor
        raise PaymentError("Связь платежа с заказом требует сверки")

    def _marker(self, row: RowMapping) -> str:
        """Use an opaque exact-match marker without buyer or product information."""
        return "UKassa " + row["operation"]

    async def _process(
        self,
        scope: Scope,
        row: RowMapping,
        trace_id: str,
        call_id: str,
        *,
        create: bool,
    ) -> None:
        """Use only the original shop and persist verified outcomes."""
        reason = None
        payment_id = None
        url = None
        status = "review"
        try:
            async with asyncio.timeout(40):
                shop = await self.cabinet.shop(scope)
                if not shop.test or (shop.id, shop.connection) != (
                    row["shop"],
                    row["connection"],
                ):
                    raise PaymentError("Исходное тестовое подключение недоступно")
                if create:
                    payment = await self.gateway.call(
                        shop,
                        "create_payment",
                        {
                            "description": self._marker(row),
                            "amount": {
                                "value": row["amount"],
                                "currency": row["currency"],
                            },
                        },
                    )
                    expected_id = payment["id"]
                else:
                    expected_id = row["payment_id"] or await self._recover(shop, row)
                    payment = await self.gateway.call(
                        shop, "get_payment", {"id": expected_id}
                    )

                amount = payment["amount"]
                if (
                    not isinstance(expected_id, str)
                    or not expected_id
                    or payment["id"] != expected_id
                    or payment.get("description") != self._marker(row)
                    or amount["currency"] != row["currency"]
                    or Decimal(amount["value"]) != Decimal(row["amount"])
                ):
                    raise PaymentError("Платёж не соответствует заказу")
                payment_id = expected_id
                state = payment["status"]
                if state in {"pending", "waiting_for_capture"}:
                    status = "pending"
                    candidate = payment.get("confirmation_url")
                    if (
                        candidate
                        and urlsplit(candidate).scheme == "https"
                        and urlsplit(candidate).hostname
                    ):
                        url = candidate
                elif state == "succeeded" and not create:
                    status = "issued"
                elif state == "canceled":
                    status = "canceled"
                else:
                    reason = "Требуется подтверждение статуса платежа"
        except PaymentError as error:
            reason = str(error)
        except (
            OSError,
            LookupError,
            TypeError,
            ValueError,
            AttributeError,
            DecimalException,
        ):
            reason = "MCP не вернул проверяемый результат"

        # Confirmation, issuance, diagnostic state and its event commit together.
        async with self._transaction(True) as db:
            latest = await self._select(db, scope, "id", row["id"])
            assert latest is not None
            if latest["status"] in TERMINAL:
                return
            if (
                latest["payment_id"] != row["payment_id"]
                and latest["payment_id"] != payment_id
            ):
                return
            if payment_id is not None and await db.scalar(
                text(
                    "SELECT 1 FROM payment_orders WHERE shop=:shop AND payment_id=:payment AND id<>:id"
                ),
                {"shop": row["shop"], "payment": payment_id, "id": row["id"]},
            ):
                status = "review"
                reason = "Платёж связан с другим заказом"
                payment_id = None
                url = None
            if status == "issued":
                await db.execute(
                    text("INSERT INTO payment_certificates VALUES (:id,:code)"),
                    {"id": row["id"], "code": secrets.token_urlsafe(24)},
                )
            await db.execute(
                text("""UPDATE payment_orders SET status=:status,reason=:reason,
                          payment_id=COALESCE(:payment,payment_id),
                          payment_url=COALESCE(:url,payment_url) WHERE id=:id"""),
                {
                    "status": status,
                    "reason": reason,
                    "payment": payment_id,
                    "url": url,
                    "id": row["id"],
                },
            )
            await self._event(db, latest, call_id, trace_id, status, reason)
