"""Mount the payment routes with the cabinet's verified-scope dependency."""

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from typing import Annotated, TypeVar
from uuid import UUID, uuid4

import httpx
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Response
from pydantic import BaseModel, Field
from sqlalchemy.exc import SQLAlchemyError

from .service import EventSink, PaymentError, Payments, Scope

T = TypeVar("T")
logger = logging.getLogger(__name__)


class Purchase(BaseModel):
    """Client input limited to a catalog selector and a retry key."""

    sku: str = Field(min_length=1, max_length=128)
    request_key: str = Field(min_length=1, max_length=128)


async def _publish(service: Payments, sink: EventSink) -> None:
    """Retry delivery without logging request or response contents."""
    while True:
        try:
            await service.publish_events(sink)
        except (httpx.HTTPError, SQLAlchemyError) as error:
            logger.warning("Payment event delivery delayed: %s", type(error).__name__)
        await asyncio.sleep(5)


def router(
    service: Payments,
    authorize: Callable[..., Awaitable[Scope]],
    *,
    trace: Callable[..., UUID | Awaitable[UUID]] = uuid4,
    sink: EventSink | None = None,
) -> APIRouter:
    """Install verified-scope routes and optionally forward events to operations."""

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        """Initialize persistence and optionally drain the outbox until shutdown."""
        task = None
        try:
            await service.migrate()
            if sink is not None:
                task = asyncio.create_task(_publish(service, sink))
            yield
        finally:
            if task is not None:
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
            await service.close()

    api = APIRouter(prefix="/payments", tags=["payments"], lifespan=lifespan)
    VerifiedScope = Annotated[Scope, Depends(authorize)]
    TraceId = Annotated[UUID, Depends(trace)]

    async def run(response: Response, action: Awaitable[T]) -> T:
        """Prevent shared caching and translate domain errors to safe responses."""
        response.headers["Cache-Control"] = "no-store"
        try:
            return await action
        except PermissionError:
            raise HTTPException(403, "Доступ запрещён") from None
        except LookupError:
            raise HTTPException(404, "Запись не найдена") from None
        except PaymentError as error:
            raise HTTPException(422, str(error)) from None

    @api.post("/orders")
    async def create(
        body: Purchase, response: Response, scope: VerifiedScope, trace_id: TraceId
    ) -> dict:
        """Create an order or replay the recorded result for the purchase key."""
        return await run(
            response, service.create(scope, body.sku, body.request_key, trace_id)
        )

    @api.get("/orders")
    async def orders(response: Response, scope: VerifiedScope, after: str = "") -> dict:
        """Read the scoped staff queue."""
        return {"items": await run(response, service.orders(scope, after))}

    @api.get("/orders/{order_id}")
    async def status(order_id: str, response: Response, scope: VerifiedScope) -> dict:
        """Read a scoped order."""
        return await run(response, service.status(scope, order_id))

    @api.post("/orders/{order_id}/reconcile")
    async def reconcile(
        order_id: str, response: Response, scope: VerifiedScope, trace_id: TraceId
    ) -> dict:
        """Refresh from YooKassa and return the persisted outcome."""
        return await run(response, service.reconcile(scope, order_id, trace_id))

    @api.get("/events")
    async def events(response: Response, scope: VerifiedScope, after: int = 0) -> dict:
        """Read the owner-visible MCP diagnostic timeline."""
        return {"items": await run(response, service.events(scope, after))}

    @api.post("/verify")
    async def verify(response: Response, scope: VerifiedScope) -> dict:
        """Produce MCP capability evidence prior to publication."""
        return await run(response, service.verify(scope))

    @api.get("/verify/{check_id}")
    async def check(check_id: str, response: Response, scope: VerifiedScope) -> dict:
        """Read a stored capability check for release evidence."""
        return await run(response, service.check(scope, check_id))

    return api
