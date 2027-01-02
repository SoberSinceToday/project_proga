"""Exercise the durable payment workflow with a shop-scoped MCP double."""

import asyncio
import json
import os
import sys
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import httpx
from fastapi import FastAPI

from operations.models import Telemetry

from .api import router
from .operations_sink import OperationsSink
from .service import REQUIRED, Offer, Payments, Scope, Shop


class CabinetDouble:
    """Supply separate catalogs and shop references for two businesses."""

    async def offer(self, scope, sku):
        """Return the catalog price for this business."""
        return Offer(
            Decimal("100" if scope.business.startswith("a") else "200"),
            "RUB",
            "Условия",
        )

    async def shop(self, scope):
        """Resolve the configured test shop."""
        return Shop(scope.business, "secret-" + scope.business, True)


class MCPDouble:
    """Simulate a committed payment whose response may be lost."""

    def __init__(self):
        """Start with no created payments."""
        self.rows = {}
        self.creates = 0
        self.timeout = False

    async def tools(self, shop):
        """Expose the required capabilities."""
        return REQUIRED

    async def call(self, shop, name, args):
        """Use a separate provider namespace for each shop."""
        if name == "create_payment":
            self.creates += 1
            row = {
                **args,
                "id": str(self.creates),
                "status": "pending",
                "confirmation_url": "https://example.test/pay",
            }
            self.rows[shop.id, row["id"]] = row
            if self.timeout:
                raise TimeoutError
            return row.copy()
        if name == "get_payment":
            return self.rows[shop.id, args["id"]].copy()
        return {
            "items": [
                row.copy() for (sid, _), row in self.rows.items() if sid == shop.id
            ]
        }


class PaymentTests(unittest.IsolatedAsyncioTestCase):
    """Check retry, restart, tenant isolation and atomic certificate issuance."""

    if sys.platform == "win32":
        # Async psycopg requires a selector loop on Windows.
        loop_factory = asyncio.SelectorEventLoop

    async def asyncSetUp(self):
        """Prepare real persistence with a fake provider."""
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "payments.db"
        self.mcp = MCPDouble()
        self.cabinet = CabinetDouble()
        self.url = (
            os.getenv("PAYMENTS_TEST_DATABASE_URL")
            or f"sqlite+aiosqlite:///{self.path.as_posix()}"
        )
        self.trace_id = uuid4()
        self.service = Payments(self.url, self.cabinet, self.mcp)
        self.addAsyncCleanup(self.service.close)
        await self.service.migrate()
        self.a = Scope("a" + uuid4().hex, "project", "user", "buyer")
        self.b = Scope("b" + uuid4().hex, "project", "user", "buyer")

    async def test_parallel_create_and_restart(self):
        """Parallel replays converge on one order and one certificate."""
        orders = await asyncio.gather(
            *(
                self.service.create(self.a, "gift", "same", self.trace_id)
                for _ in range(12)
            )
        )
        (order_id,) = {order["id"] for order in orders}
        self.assertEqual(self.mcp.creates, 1)
        self.assertEqual(
            (await self.service.status(self.a, order_id))["status"], "pending"
        )
        self.mcp.rows[self.a.business, "1"]["status"] = "succeeded"
        restarted = Payments(self.url, self.cabinet, self.mcp)
        self.addAsyncCleanup(restarted.close)
        results = await asyncio.gather(
            *(restarted.reconcile(self.a, order_id, self.trace_id) for _ in range(12))
        )
        (code,) = {order["certificate"] for order in results}
        self.assertTrue(code)
        events = await restarted.events(
            Scope(self.a.business, "project", "owner", "owner")
        )
        self.assertEqual(sum(event["status"] == "issued" for event in events), 1)
        self.assertNotIn(code, str(events))

    async def test_timeouts_and_two_shops(self):
        """Recover the lost response in the original shop and isolate both buyers."""
        self.mcp.timeout = True
        first = await self.service.create(self.a, "gift", "same", self.trace_id)
        second = await self.service.create(self.b, "gift", "same", self.trace_id)
        self.assertEqual(first["status"], "review")
        self.assertEqual(second["amount"], "200.00")
        await self.service.create(self.a, "gift", "same", self.trace_id)
        self.assertEqual(self.mcp.creates, 2)
        with self.assertRaises(LookupError):
            await self.service.reconcile(self.b, first["id"], self.trace_id)
        with self.assertRaises(LookupError):
            await self.service.status(
                Scope(self.a.business, "project", "other", "buyer"), first["id"]
            )
        self.mcp.rows[self.a.business, "1"]["status"] = "succeeded"
        self.mcp.rows[self.b.business, "2"]["status"] = "succeeded"
        self.mcp.rows[self.b.business, "2"]["amount"]["currency"] = "USD"
        first = await self.service.reconcile(self.a, first["id"], self.trace_id)
        second = await self.service.reconcile(self.b, second["id"], self.trace_id)
        self.assertEqual(first["status"], "issued")
        self.assertEqual(second["status"], "review")
        self.assertIsNone(second["certificate"])
        self.mcp.rows[self.b.business, "2"]["amount"]["currency"] = "RUB"
        self.assertEqual(
            (await self.service.reconcile(self.b, second["id"], self.trace_id))[
                "status"
            ],
            "issued",
        )

    async def test_unresolved_and_canceled_payment(self):
        """Keep ambiguous payments in review and never issue for cancellation."""
        self.mcp.timeout = True
        order = await self.service.create(self.a, "gift", "same", self.trace_id)
        row = self.mcp.rows[self.a.business, "1"]
        self.mcp.rows[self.a.business, "extra"] = {**row, "id": "extra"}
        result = await self.service.reconcile(self.a, order["id"], self.trace_id)
        self.assertEqual(result["status"], "review")
        self.assertIsNone(result["certificate"])

        del self.mcp.rows[self.a.business, "extra"]
        row["status"] = "canceled"
        result = await self.service.reconcile(self.a, order["id"], self.trace_id)
        self.assertEqual(result["status"], "canceled")
        self.assertIsNone(result["certificate"])
        self.assertEqual(self.mcp.creates, 1)

    async def test_cabinet_http_roles(self):
        """Use a trusted dependency and limit staff to assigned orders."""
        active = self.a

        async def authorize():
            """Resolve a test identity without accepting client scope fields."""
            return active

        app = FastAPI()
        app.include_router(router(self.service, authorize, trace=lambda: self.trace_id))
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="https://cabinet.test"
        ) as http:
            response = await http.post(
                "/payments/orders", json={"sku": "gift", "request_key": "web"}
            )
            self.assertEqual(response.status_code, 200, response.text)
            self.assertEqual(response.headers["cache-control"], "no-store")
            order_id = response.json()["id"]
            self.assertTrue(response.json()["payment_url"])
            self.assertEqual((await http.get("/payments/orders")).status_code, 403)

            active = Scope(self.a.business, "project", "staff", "staff")
            self.assertEqual(
                (await http.get(f"/payments/orders/{order_id}")).status_code, 404
            )
            self.assertEqual((await http.get("/payments/orders")).json()["items"], [])
            active = Scope(self.a.business, "project", "staff", "staff", (order_id,))
            listing = (await http.get("/payments/orders")).json()["items"]
            self.assertEqual([row["id"] for row in listing], [order_id])
            self.assertNotIn("payment_url", listing[0])

            active = Scope(self.a.business, "project", "owner", "owner")
            diagnostics = (await http.get(f"/payments/orders/{order_id}")).json()
            self.assertEqual(diagnostics["trace_id"], self.trace_id.hex)
            self.assertEqual(diagnostics["shop"], self.a.business)
            evidence = (await http.post("/payments/verify")).json()
            self.assertTrue(evidence["ok"])
            self.assertEqual(
                (await http.get(f"/payments/verify/{evidence['check_id']}")).json(),
                evidence,
            )

    async def test_retry_operations_delivery(self):
        """Retry the same event ID after a failure and publish categorical data only."""
        order = await self.service.create(self.a, "gift", "same", self.trace_id)
        delivered = []

        async def ingest(request: httpx.Request) -> httpx.Response:
            """Simulate a temporary server failure and validate the event contract."""
            self.assertEqual(request.headers["Authorization"], "Bearer test-peer")
            event = Telemetry.model_validate_json(request.content)
            if event.business_id != self.a.business:
                return httpx.Response(202)
            self.assertEqual(event.order_id.hex, order["id"])
            self.assertIsNotNone(event.call_id)
            self.assertEqual(event.trace_id, self.trace_id)
            delivered.append(event)
            return httpx.Response(503 if len(delivered) == 1 else 202)

        async with httpx.AsyncClient(transport=httpx.MockTransport(ingest)) as http:
            sink = OperationsSink(http, "https://operations.test", "test-peer")
            with self.assertRaises(httpx.HTTPStatusError):
                await self.service.publish_events(sink)
            await self.service.publish_events(sink)
            sent = len(delivered)
            await self.service.publish_events(sink)
        self.assertEqual(sent, 3)
        self.assertEqual(len(delivered), sent)
        self.assertEqual(delivered[0].id, delivered[1].id)
        self.assertEqual(delivered[2].outcome, "pending")


class MCPTransportTests(unittest.IsolatedAsyncioTestCase):
    """Check SDK handshakes and shop-specific credentials over mock HTTP."""

    async def test_shop_tokens_and_json_reply(self):
        """Use distinct bearer tokens and decode the documented payment result."""
        from unittest.mock import patch

        from .mcp_gateway import YooKassa

        calls = []

        async def token(shop: Shop) -> str:
            """Resolve a credential independently for each test-shop reference."""
            return "token-" + shop.connection

        async def provider(request: httpx.Request) -> httpx.Response:
            """Respond to the SDK's initialize, discovery and payment requests."""
            self.assertEqual(request.url.host, "mcp.yookassa.ru")
            if request.method != "POST":
                return httpx.Response(405)
            message = json.loads(request.content)
            method = message["method"]
            if "id" not in message:
                return httpx.Response(202)
            if method == "initialize":
                result = {
                    "protocolVersion": message["params"]["protocolVersion"],
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "yookassa-test", "version": "1"},
                }
            elif method == "tools/list":
                result = {
                    "tools": [
                        {"name": name, "inputSchema": {"type": "object"}}
                        for name in sorted(REQUIRED)
                    ]
                }
            else:
                self.assertEqual(method, "tools/call")
                self.assertEqual(message["params"]["name"], "get_payment")
                calls.append(request.headers["Authorization"])
                payment_id = message["params"]["arguments"]["id"]
                result = {
                    "content": [
                        {"type": "text", "text": json.dumps({"id": payment_id})}
                    ]
                }
            return httpx.Response(
                200, json={"jsonrpc": "2.0", "id": message["id"], "result": result}
            )

        def factory(**kwargs):
            """Replace network I/O while keeping the SDK's real protocol handling."""
            return httpx.AsyncClient(transport=httpx.MockTransport(provider), **kwargs)

        one, two = Shop("one", "one", True), Shop("two", "two", True)
        with patch("payments.mcp_gateway.AsyncClient", side_effect=factory):
            gateway = YooKassa(token)
            self.assertEqual(await gateway.tools(one), REQUIRED)
            results = await asyncio.gather(
                gateway.call(one, "get_payment", {"id": "p1"}),
                gateway.call(two, "get_payment", {"id": "p2"}),
            )
        self.assertEqual(results, [{"id": "p1"}, {"id": "p2"}])
        self.assertCountEqual(calls, ["Bearer token-one", "Bearer token-two"])
