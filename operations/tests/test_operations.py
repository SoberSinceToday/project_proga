"""Persistence, alert deduplication, and incident recovery on the real service API."""

import asyncio
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import httpx
from fastapi.testclient import TestClient

from infrastructure.spec import Command, Scope
from infrastructure.state import State
from operations.api import make_app
from operations.models import ScheduleSpec, Signal, Telemetry
from operations.peers import Peers
from operations.service import Operations
from operations.telemetry import Observability


def test_durable_schedules_and_alert_repair(tmp_path: Path) -> None:
    """Exercise monitored releases, schedule recovery, deduped alerts and reopen."""

    async def scenario() -> None:
        """Restart the control state around repeatable external inputs."""
        scope = Scope(business_id="biz", project_id="shop")
        url = f"sqlite+aiosqlite:///{(tmp_path / 'ops.db').as_posix()}"
        state = State(url, "operations", 32)
        healthy = True
        calls: list[str] = []
        receipts: set[str] = set()

        def respond(request: httpx.Request) -> httpx.Response:
            """Emulate a single scoped host restart after a container outage."""
            nonlocal healthy
            if request.url.path.endswith("/health"):
                return httpx.Response(
                    200,
                    json={
                        **scope.model_dump(),
                        "release_id": "version",
                        "healthy": healthy,
                        "running": healthy,
                    },
                )
            key = request.url.path.rsplit("/", 1)[1]
            if request.method == "PUT":
                calls.append(key)
                receipts.add(key)
                healthy = True
            if key in receipts:
                return httpx.Response(
                    200, json={"status": "succeeded", "release_id": "version"}
                )
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            peers = Peers(
                client,
                "http://host.test",
                "http://agent.test",
                "host-token",
                "gateway-token",
            )
            observability = Observability(state, client, "", "https://grafana.test")
            ops = Operations(state, peers, observability)
            identity = uuid4()
            region = ScheduleSpec(
                name="check",
                cron="0 9 * * 1-5",
                timezone="Europe/Moscow",
                kind="health",
            )
            async with state.open():
                contract = Command(
                    **scope.model_dump(), action="monitor", release_id="version"
                )
                assert (await ops.configure(uuid4(), contract)).status == "succeeded"
                await ops.configure(uuid4(), contract)
                assert len(await ops.clock.all()) == 2
                schedule = await ops.schedule(scope, identity, "owner", region)
                assert schedule.next_at.hour == 6
                past = datetime.now(UTC) - timedelta(minutes=15)
                schedule.next_at = past
                await ops.clock.save(str(identity), schedule)
                await ops.due(datetime.now(UTC))
                await ops.due(datetime.now(UTC))
                assert (
                    len(
                        [
                            run
                            for _, run in await ops.runs.all()
                            if run.schedule_id == identity
                        ]
                    )
                    == 1
                )

            async with state.open():
                await ops.run_once()
                scheduled = [
                    run
                    for _, run in await ops.runs.all()
                    if run.schedule_id == identity
                ]
                assert scheduled[0].status == "succeeded"
                healthy = False
                alert = Signal(
                    **scope.model_dump(), release_id="version", occurrence="first"
                )
                incidents = await asyncio.gather(*(ops.alert(alert) for _ in range(4)))
                assert len({item.id for item in incidents if item}) == 1
                for _ in range(3):
                    for _, item in await ops.incidents.all():
                        item.next_at = datetime.now(UTC)
                        await ops.incidents.save(str(item.id), item)
                    await ops.repair_once()
                incident = (await ops.incidents.all())[0][1]
                assert incident.phase == "resolved" and incident.repeats == 3
                assert incident.events == [
                    "alert_received",
                    "runtime_down",
                    "recovery_received",
                    "https_verified",
                ]
                assert len(calls) == 1
                repeated = await ops.alert(alert)
                assert repeated and repeated.id == incident.id
                fresh = await ops.alert(
                    alert.model_copy(update={"occurrence": "second"})
                )
                assert fresh and fresh.id != incident.id
                assert "ukassa_project_up" in observability.metrics().decode()

    asyncio.run(scenario())


def test_cabinet_and_telemetry_boundaries(tmp_path: Path) -> None:
    """Exercise CRUD and reject cross-project or free-form telemetry."""
    state = State(
        f"sqlite+aiosqlite:///{(tmp_path / 'api.db').as_posix()}", "operations", 32
    )
    async_client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(503))
    )
    peers = Peers(
        async_client, "https://host.test", "https://agent.test", "peer", "gateway"
    )
    observability = Observability(state, async_client, "", "https://grafana.test")
    ops = Operations(state, peers, observability)
    with TestClient(
        make_app(state, ops, "peer", "gateway", "alerts", async_client)
    ) as client:
        endpoint = "/projects/shop"
        credentials = {
            "Authorization": "Bearer gateway",
            "X-Business-Id": "acme",
            "X-Actor-Id": "owner",
        }
        spec = {
            "name": "check",
            "cron": "0 9 * * 1-5",
            "timezone": "Europe/Moscow",
            "kind": "health",
        }
        response = client.post(
            endpoint + "/chat/schedules", json=spec, headers=credentials
        )
        assert response.status_code == 201, response.text
        schedule = endpoint + "/schedules/" + response.json()["id"]
        assert (
            client.put(
                schedule, json=spec | {"cron": "0 10 * * 1-5"}, headers=credentials
            ).json()["next_at"][11:13]
            == "07"
        )
        assert (
            client.post(
                schedule + "/enabled?enabled=false", headers=credentials
            ).json()["spec"]["enabled"]
            is False
        )
        assert (
            client.get(
                schedule + "/runs", headers=credentials | {"X-Business-Id": "other"}
            ).status_code
            == 404
        )
        assert client.delete(schedule, headers=credentials).json()["archived"] is True
        event = Telemetry(
            business_id="acme",
            project_id="shop",
            trace_id=uuid4(),
            type="mcp_error",
            outcome="failed",
            order_id=uuid4(),
        )
        payload = event.model_dump(mode="json")
        assert (
            client.post(
                "/events",
                json=payload | {"raw": "customer@example.test"},
                headers={"Authorization": "Bearer peer"},
            ).status_code
            == 422
        )
        assert (
            client.post(
                "/events", json=payload, headers={"Authorization": "Bearer peer"}
            ).status_code
            == 202
        )
        diagnostic = client.get(
            f"{endpoint}/diagnostics/{event.trace_id}", headers=credentials
        )
        assert diagnostic.status_code == 200 and "grafana" in diagnostic.json()["links"]
        assert (
            client.get(
                f"{endpoint}/diagnostics/{event.trace_id}",
                headers=credentials | {"X-Business-Id": "other"},
            ).status_code
            == 404
        )
