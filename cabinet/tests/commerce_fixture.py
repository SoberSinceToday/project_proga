"""Deterministic order-service responses for cabinet tests, with no external payment calls."""

import json
from datetime import UTC, datetime
from pathlib import Path
from uuid import NAMESPACE_URL, uuid4, uuid5

import httpx


class OrderServiceFixture:
    """Return scoped orders and deliberately leave role filtering to the tested cabinet."""

    def __init__(self, path: Path | None = None) -> None:
        """Capture forwarded headers, line items and any payment starts."""
        self.path = path
        self.orders: dict[str, dict] = self.load()
        self.requests: list[httpx.Request] = []
        self.items: dict[str, tuple[str, int, str]] = {}
        self.payment_starts = 0

    def load(self) -> dict[str, dict]:
        """Restore local demo orders when a storage path was requested."""
        if self.path is None or not self.path.exists():
            return {}
        return json.loads(self.path.read_text(encoding="utf-8"))

    def save(self, order: dict, status: int = 200) -> httpx.Response:
        """Commit a successful fixture command before returning its receipt."""
        if self.path is not None:
            temporary = self.path.with_suffix(".tmp")
            try:
                temporary.write_text(json.dumps(self.orders, ensure_ascii=False), encoding="utf-8")
                temporary.replace(self.path)
            except OSError:
                self.orders = self.load()
                return httpx.Response(503)
        return httpx.Response(status, json=order)

    def __call__(self, request: httpx.Request) -> httpx.Response:
        """Emulate the contract, returning stable results for repeated commands."""
        self.requests.append(request)
        assert request.headers["Authorization"] == f"Bearer {'c' * 40}"
        _, _, project, resource, *tail = request.url.path.split("/")
        assert resource == "orders"
        business = request.headers["X-Business-Id"]
        scope = (business, project)
        items = [order for order in self.orders.values() if (order["business_id"], order["project_id"]) == scope]
        if not tail:
            if request.method == "GET":
                return httpx.Response(200, json=items)
            request_id = request.headers["Idempotency-Key"]
            data = json.loads(request.content)
            title, price, shop = self.items[data["catalogue_id"]]
            assert data["shop_reference"] == shop
            effective = request.headers["X-Effective-Actor-Id"]
            order_id = str(uuid5(NAMESPACE_URL, f"fixture/{business}/{project}/{effective}/{request_id}"))
            order = self.orders.setdefault(order_id, {"id": order_id, "business_id": business, "project_id": project,
                "buyer_id": effective, "title": title, "catalogue_id": data["catalogue_id"], "amount_minor": price,
                "currency": "RUB", "status": "awaiting_payment", "test": request.headers["X-Test-Mode"] == "true",
                "created_at": datetime.now(UTC).isoformat()})
            return self.save(order, 201)

        order = self.orders.get(tail[0])
        if not order or order not in items:
            return httpx.Response(404)
        if tail[1:] == ["assignee"]:
            order["employee_id"] = json.loads(request.content)["employee_id"]
        elif tail[1:] == ["payment", "start"]:
            self.payment_starts += 1
            order["payment"] = {"id": "fixture-payment", "status": "pending", "trace_id": str(uuid4()),
                                "checkout_url": "https://checkout.example.test/fixture"}
        elif tail[1:] == ["payment", "reconcile"]:
            order["payment"]["status"] = "paid"
            order["certificate"] = {"code": "FIXTURE-CERTIFICATE"}
            order["status"] = "completed"
        else:
            assert request.method == "GET" and len(tail) == 1
            return httpx.Response(200, json=order)
        return self.save(order)
