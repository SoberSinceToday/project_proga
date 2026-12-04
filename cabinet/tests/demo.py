"""Run the real cabinet on loopback with local data and deterministic peers."""

import argparse
import asyncio
import json
import os
import webbrowser
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import AsyncIterator, cast
from uuid import UUID

import httpx
import uvicorn
from cryptography.fernet import Fernet
from fastapi import FastAPI
from filelock import FileLock, Timeout
from sqlalchemy import select

from cabinet.api import make_app
from cabinet.cli import provision
from cabinet.models import Credentials
from cabinet.store import Account, Business, Store
from operations.models import Telemetry
from orchestrator.api import make_app as make_orchestrator
from orchestrator.models import Event, Plan, Stage, Task
from orchestrator.store import Store as OrchestratorStore, event
from orchestrator.worker import Worker

from .commerce_fixture import OrderServiceFixture


EMAIL = "owner@demo.test"
PASSWORD = "local-fixture-password"


def load_cipher(workspace: Path) -> Fernet:
    """Keep the encryption key beside the database so saved credentials survive restart."""
    path = workspace / "connections.key"
    if not path.exists():
        if (workspace / "cabinet.db").exists():
            raise SystemExit(f"Не найден ключ для сохранённой базы ЛК. Восстановите файл {path}")
        path.write_bytes(Fernet.generate_key())
    return Fernet(path.read_bytes())


def wait_for_shop(task: Task, business_name: str) -> Event:
    """Set a predictable plan that requests a test shop through the cabinet."""
    plan = Plan.model_validate({"goal": f"Продажа подарочных сертификатов — {business_name}",
        "rationale": "Для проверки оплаты сертификатов требуется магазин ЮKassa этого бизнеса.",
        "inputs": [{"key": "payment", "kind": "shop", "prompt": "Укажите тестовый магазин ЮKassa"}],
        "stages": [{"id": "store", "goal": "Подготовить витрину сертификатов", "executor": "storefront", "access": ["payment"],
                    "criteria": [{"id": "AC", "expected": "Покупатель видит сертификат и его цену",
                                  "check": "Открыть каталог и проверить карточку сертификата"}]}]})
    task.plan, task.plan_version = plan, 1
    task.stages = {"store": Stage(spec=plan.stages[0], plan_version=1)}
    task.replanning, task.status = False, "waiting_input"
    return event(task, "plan_versioned", {"version": 1, "plan": plan.model_dump(mode="json")})


@asynccontextmanager
async def demo(workspace: Path) -> AsyncIterator[FastAPI]:
    """Expose the same fixture application to a human or a browser test."""
    cipher = load_cipher(workspace)
    store = Store(f"sqlite+aiosqlite:///{(workspace / 'cabinet.db').as_posix()}")
    tasks = OrchestratorStore(f"sqlite+aiosqlite:///{(workspace / 'tasks.db').as_posix()}")
    await store.open()
    async with store.sessions() as db:
        account = await db.scalar(select(Account.id).where(Account.email == EMAIL))
    if account is None:
        await provision(store, Credentials(email=EMAIL, password=PASSWORD), installation_admin=True)
    await tasks.start()
    worker = cast(Worker, SimpleNamespace(memory=None, jobs={}))
    orders = OrderServiceFixture(workspace / "orders.json")
    gateway_token, shop_token = "g" * 40, "s" * 40
    orchestrator = httpx.ASGITransport(app=make_orchestrator(tasks, worker, gateway_token), raise_app_exceptions=False)

    async def agent(request: httpx.Request) -> httpx.Response:
        """Create a real persisted task, then supply a fixed plan in place of a model."""
        if request.url.path == "/health":
            # The demo serves task commands directly and has no background dispatcher.
            return httpx.Response(200, json={"status": "ok"})
        response = await orchestrator.handle_async_request(request)
        if request.method == "POST" and request.url.path == "/tasks" and response.status_code == 202:
            data = json.loads(await response.aread())
            current = await tasks.get(UUID(data["id"]), request.headers["X-Business-Id"])
            if current.plan is None:
                async with store.sessions() as db:
                    business = await db.get(Business, current.business_id)
                assert business is not None
                await tasks.change(current.id, current.business_id, lambda task: wait_for_shop(task, business.name))
        return response

    async def payments(request: httpx.Request) -> httpx.Response:
        """Use the configured catalogue and shop through the real cabinet service routes."""
        if request.url.path == "/health":
            return httpx.Response(200, json={"status": "ok"})
        parts = request.url.path.split("/")
        if request.method == "POST" and len(parts) == 4:
            business, project = request.headers["X-Business-Id"], parts[2]
            data = json.loads(request.content)
            headers = {"Authorization": f"Bearer {shop_token}"}
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://cabinet.test") as peer:
                catalogue = await peer.get(f"/internal/catalogue/{business}/{project}", headers=headers)
                shop = await peer.post(f"/internal/connections/{data['shop_reference']}/resolve", headers=headers,
                                       json={"business_id": business, "project_id": project})
            if catalogue.status_code != 200 or shop.status_code != 200:
                return httpx.Response(404)
            item = next((row for row in catalogue.json() if row["id"] == data["catalogue_id"]), None)
            if not item:
                return httpx.Response(404)
            orders.items[item["id"]] = (item["title"], item["amount_minor"], data["shop_reference"])
        return orders(request)

    def operations(request: httpx.Request) -> httpx.Response:
        """Return diagnostics for exactly the selected test order and project."""
        if request.url.path == "/health":
            return httpx.Response(200, json={"status": "ok"})
        if "/diagnostics/" not in request.url.path:
            return httpx.Response(200, json=[])
        trace = request.url.path.rsplit("/", 1)[-1]
        order = orders.orders.get(request.url.params.get("order_id", ""))
        if not order or order.get("payment", {}).get("trace_id") != trace:
            return httpx.Response(404)
        entry = Telemetry(business_id=order["business_id"], project_id=order["project_id"], order_id=order["id"],
                          trace_id=trace, type="payment.check", outcome=order["payment"]["status"])
        return httpx.Response(200, json={"events": [entry.model_dump(mode="json")], "links": {}})

    app = make_app(store, cipher, "p" * 40, secure_cookie=False,
                   shop_token=shop_token, gateway_token=gateway_token, payments_token="c" * 40,
                   orchestrator_transport=httpx.MockTransport(agent), payments_transport=httpx.MockTransport(payments),
                   operations_transport=httpx.MockTransport(operations),
                   executor_transport=httpx.MockTransport(lambda _: httpx.Response(404)), demo_mode=True)
    try:
        yield app
    finally:
        await tasks.engine.dispose()
        await store.engine.dispose()


async def open_when_ready(server: uvicorn.Server, url: str) -> None:
    """Open the browser only after this demo has started listening."""
    while not server.started:
        await asyncio.sleep(0.1)
    await asyncio.to_thread(webbrowser.open, url)


async def serve(port: int, open_browser: bool, workspace: Path) -> None:
    """Run a single demo server per data directory to protect locally stored orders."""
    workspace.mkdir(parents=True, exist_ok=True)
    with FileLock(workspace / "demo.lock", timeout=0):
        async with demo(workspace) as app:
            url = f"http://127.0.0.1:{port}/"
            print(f"{url} - {EMAIL} / {PASSWORD}", flush=True)
            server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, access_log=False))
            if not open_browser:
                await server.serve()
                return
            browser = asyncio.create_task(open_when_ready(server, url))
            try:
                await server.serve()
            finally:
                browser.cancel()
                await asyncio.gather(browser, return_exceptions=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Локальный деморежим личного кабинета")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--open-browser", action=argparse.BooleanOptionalAction, default=False)
    local_data = Path(os.environ.get("LOCALAPPDATA") or Path.home() / ".local" / "share")
    parser.add_argument("--data-dir", type=Path, default=local_data / "UKassa_Hack" / "cabinet-demo-data")
    arguments = parser.parse_args()
    try:
        asyncio.run(serve(arguments.port, arguments.open_browser, arguments.data_dir.resolve()))
    except Timeout:
        raise SystemExit("ЛК уже запущен с этими данными. Откройте существующую вкладку или остановите первый запуск.") from None
