"""Regression coverage for the ТЗ-1 integration path."""

import asyncio
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError
from sqlalchemy.exc import OperationalError

from orchestrator.adapters import ExecutorHTTP, Unavailable
from orchestrator.api import Service, make_app
from orchestrator.models import (
    Action,
    BusinessContext,
    ConnectionProvided,
    CreateTask,
    Evidence,
    ExecutionResult,
    Plan,
    Role,
    Source,
    Task,
)
from orchestrator.store import Store
from orchestrator.worker import Worker
from orchestrator.workflow import snapshot


def test_dispatch_recovers_after_database_outage(tmp_path: Path) -> None:
    """A transient database failure does not terminate the dispatch loop."""

    async def scenario() -> None:
        store = Store(db_url(tmp_path))
        worker = Worker(store, Cabinet(), Roles(), Execution(), poll_interval=0.001)
        resumed = asyncio.Event()

        async def healthy_tick() -> None:
            """Signal that the next dispatch pass ran successfully."""
            resumed.set()

        attempts = 0

        async def tick() -> None:
            """Simulate a failed database connection followed by recovery."""
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise OperationalError("select", {}, Exception("offline"))
            await healthy_tick()

        worker.tick = AsyncMock(side_effect=tick)  # type: ignore[method-assign]
        dispatch = asyncio.create_task(worker.run())
        try:
            await asyncio.wait_for(resumed.wait(), timeout=2)
            assert not dispatch.done() and attempts >= 2
        finally:
            dispatch.cancel()
            await asyncio.gather(dispatch, return_exceptions=True)
            await store.engine.dispose()

    asyncio.run(scenario())


class Cabinet:
    """Provide a deterministic authorized profile for the test business."""

    async def load(self, task: Task) -> BusinessContext:
        """Return catalogue data with its audit source."""
        return BusinessContext(
            sources=[
                Source(
                    id="catalogue",
                    kind="catalogue",
                    reference="catalogue/v1",
                    content="Gift certificates",
                ),
            ]
        )


class Roles:
    """Exercise real orchestration using controlled role handoffs."""

    def __init__(self, *, audit_failure: bool = False, recovery: bool = False) -> None:
        """Enable independent control points for audit and restart scenarios."""
        self.audit_failure = audit_failure
        self.recovery = recovery
        self.interrupted = asyncio.Event()
        self.overlap = asyncio.Event()
        self.architects: set[str] = set()
        self.started: dict[UUID, str] = {}
        self.recovered: set[UUID] = set()
        self.plans = 0

    async def run(self, role: Role, operation: UUID, prompt: str, recover: bool) -> str:
        """Simulate model responses for each of the five roles."""
        payload = json.loads(prompt)["input"]
        result: dict[str, object]
        stage = payload.get("stage")
        if recover:
            self.recovered.add(operation)
        else:
            assert operation not in self.started
            self.started[operation] = role
        if role == "planner" and stage is None:
            self.plans += 1
            access = "block" in payload["request"]
            stages = [
                {
                    "id": ident,
                    "goal": f"Implement {ident}",
                    "executor": "sandbox",
                    "access": ["shop"] if access and ident == "checkout" else [],
                    "criteria": [
                        {
                            "id": ident,
                            "expected": f"Valid {ident}",
                            "check": "Run integration test",
                        }
                    ],
                }
                for ident in ("catalog", "checkout")
            ]
            result = {
                "goal": "Sell gift certificates",
                "rationale": "Independent branches",
                "sources": ["catalogue"],
                "inputs": [{"key": "shop", "prompt": "Connect a test shop"}]
                if access
                else [],
                "stages": stages,
            }
        elif role == "planner":
            result = {
                "goal": "Correct " + stage["spec"]["id"],
                "rationale": "Address verified feedback",
            }
        elif role == "architect":
            self.architects.add(stage["spec"]["id"])
            if self.architects == {"catalog", "checkout"}:
                self.overlap.set()
            # The barrier fails if an implementation waits for the first role instead of starting both.
            if stage["attempt"] == 1 and "block" not in payload["request"]:
                await asyncio.wait_for(self.overlap.wait(), 3)
            result = {
                "specification": "Implement isolated feature",
                "rationale": "Independent component",
            }
        elif role == "developer":
            if (
                self.recovery
                and stage["spec"]["id"] == "checkout"
                and not recover
                and not self.interrupted.is_set()
            ):
                self.interrupted.set()
                await asyncio.Event().wait()
            result = {
                "revision": f"rev-{stage['spec']['id']}-{stage['attempt']}",
                "summary": "Implemented in sandbox",
            }
        elif role == "tester":
            result = {
                "revision": stage["revision"]["revision"],
                "checks": [
                    {
                        "criterion_id": item["id"],
                        "passed": True,
                        "reference": "test://report",
                        "observed": "Passed",
                    }
                    for item in stage["spec"]["criteria"]
                ],
            }
        else:
            rejected = (
                self.audit_failure
                and stage["spec"]["id"] == "catalog"
                and stage["attempt"] == 1
            )
            result = {
                "revision": stage["test"]["revision"],
                "accepted": not rejected,
                "findings": ["Handle empty catalogue"] if rejected else [],
                "rationale": "Independent audit",
            }
        return json.dumps(result)

    async def cancel(self, role: Role, operation: UUID) -> None:
        """Record the cancellation of an outstanding role."""
        self.recovered.add(operation)


class Execution:
    """Simulate side-effect receipts with optional failure on the first release."""

    def __init__(self, fail_first: bool = False) -> None:
        """Keep call history for checks on retries and recovery."""
        self.actions: list[tuple[Action, UUID]] = []
        self.fail_first = fail_first

    async def run(
        self,
        action: Action,
        operation: UUID,
        payload: dict[str, object],
        recover: bool,
    ) -> ExecutionResult:
        """Return artifact, release, smoke-test or monitoring evidence."""
        self.actions.append((action, operation))
        number = sum(name == "publish" for name, _ in self.actions)
        if action == "sandbox":
            return ExecutionResult(
                status="succeeded",
                artifact="sandbox://file",
                expires_at=datetime.now(UTC) + timedelta(hours=1),
            )
        if action == "assemble":
            return ExecutionResult(status="succeeded", artifact="build://file")
        if action == "publish":
            return ExecutionResult.model_validate(
                {
                    "status": "succeeded",
                    "release_id": f"v{number}",
                    "url": "https://example.test",
                }
            )
        if action == "verify":
            assert isinstance(payload["criteria"], list)
            return ExecutionResult(
                status="succeeded",
                checks=[
                    Evidence(
                        criterion_id=item["id"],
                        passed=not (
                            self.fail_first and number == 1 and item["id"] == "checkout"
                        ),
                        reference="http://internal/check",
                        observed="Smoke result",
                    )
                    for item in payload["criteria"]
                ],
            )
        if action == "monitor":
            return ExecutionResult(status="succeeded", monitoring_id="monitor-1")
        return ExecutionResult(status="succeeded")

    async def cancel(self, operation: UUID) -> ExecutionResult:
        """Acknowledge cancellation without creating a second operation."""
        return ExecutionResult(status="cancelled")


def db_url(tmp_path: Path) -> str:
    """Return the portable SQLite URL for these local integration tests."""
    return f"sqlite+aiosqlite:///{(tmp_path / 'test.db').as_posix()}"


async def wait_for(store: Store, task_id: UUID, status: str) -> Task:
    """Wait for a persisted state using a finite test deadline."""
    async with asyncio.timeout(10):
        while True:
            current = await store.get(task_id, "biz")
            if current.status == status:
                return current
            if current.status == "failed" and status != "failed":
                pytest.fail(f"Unexpected failure {current.error}, {current.stages}")
            await asyncio.sleep(0.01)


async def persist(store: Store, request: str) -> Task:
    """Create a task belonging to the shared fixture business."""
    return await store.create(
        Task(
            business_id="biz",
            actor_id="owner",
            request=CreateTask(project_id="demo", request=request),
        )
    )


def test_parallel_repair_restart_and_rollback(tmp_path: Path) -> None:
    """Show AC-02 and AC-04 through persistent role and deployment evidence."""

    async def scenario() -> None:
        """Restart after dispatch and confirm the same remote identity was recovered."""
        store = Store(db_url(tmp_path))
        await store.start()
        roles = Roles(audit_failure=True, recovery=True)
        execution = Execution(fail_first=True)
        task = await persist(store, "Sell certificates")
        first = asyncio.create_task(
            Worker(store, Cabinet(), roles, execution, poll_interval=0.005).run()
        )
        await asyncio.wait_for(roles.interrupted.wait(), 5)
        await asyncio.wait_for(roles.overlap.wait(), 5)
        first.cancel()
        await asyncio.gather(first, return_exceptions=True)
        await store.engine.dispose()

        # Use a fresh engine and dispatcher to recover a durable checkpoint.
        restored = Store(db_url(tmp_path))
        worker = asyncio.create_task(
            Worker(restored, Cabinet(), roles, execution, poll_interval=0.005).run()
        )
        try:
            done = await wait_for(restored, task.id, "accepted")
            assert roles.recovered <= roles.started.keys() and roles.recovered
            assert done.plan_version == 3
            assert (
                done.stages["catalog"].attempt == done.stages["checkout"].attempt == 2
            )
            assert (
                done.delivery
                and done.delivery.release
                and done.delivery.release.release_id == "v2"
            )
            assert (
                done.delivery.monitoring
                and done.last_delivery
                and done.last_delivery.rollback
            )
            assert snapshot(done).progress == 100
            events = await restored.stream(task.id, "biz", 0, 200)
            started = [
                item
                for item in events
                if item.type == "operation_started"
                and item.data["activity"] == "architect"
            ]
            completed = [
                item
                for item in events
                if item.type == "role_completed" and item.data["phase"] == "architect"
            ]
            assert max(item.sequence for item in started[:2]) < completed[0].sequence
            assert [action for action, _ in execution.actions].count("publish") == 2
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)
            await restored.engine.dispose()

    asyncio.run(scenario())


def test_access_and_idempotence(tmp_path: Path) -> None:
    """Show AC-03 without exposing reference values in the cabinet event stream."""

    async def scenario() -> None:
        """Resume only the waiting branch after an idempotent cabinet notification."""
        store = Store(db_url(tmp_path))
        await store.start()
        roles = Roles()
        service = Service(store)
        task = await persist(store, "Sell certificates and block on missing shop")
        worker = asyncio.create_task(
            Worker(store, Cabinet(), roles, Execution(), poll_interval=0.005).run()
        )
        try:
            waiting = await wait_for(store, task.id, "waiting_input")
            assert (
                waiting.stages["catalog"].phase == "accepted"
                and not waiting.stages["checkout"].revision
            )
            value = ConnectionProvided(event_id=uuid4(), key="shop", reference=uuid4())
            await asyncio.gather(
                *(service.connection(task.id, "biz", value) for _ in range(4))
            )
            done = await wait_for(store, task.id, "accepted")
            assert "shop" in done.provided and roles.plans == 1
            stream = await store.stream(task.id, "biz", waiting.last_event, 200)
            assert sum(item.type == "input_provided" for item in stream) == 1
            assert all(
                str(value.reference) not in item.model_dump_json() for item in stream
            )
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)
            await store.engine.dispose()

    asyncio.run(scenario())


def test_private_api_and_cursor(tmp_path: Path) -> None:
    """Exercise private authentication, tenant isolation, and event cursor reads."""
    store = Store(db_url(tmp_path))
    worker = Worker(store, Cabinet(), Roles(), Execution(), poll_interval=0.005)
    with TestClient(make_app(store, worker, "secret")) as client:
        headers = {
            "Authorization": "Bearer secret",
            "X-Business-Id": "biz",
            "X-Actor-Id": "owner",
            "Idempotency-Key": "request-1",
        }
        assert client.get("/health").status_code == 200
        response = client.post(
            "/tasks",
            headers=headers,
            json={"project_id": "demo", "request": "Sell certificates"},
        )
        assert response.status_code == 202
        duplicate = client.post(
            "/tasks",
            headers=headers,
            json={"project_id": "demo", "request": "Sell certificates"},
        )
        assert duplicate.json()["id"] == response.json()["id"]
        path = "/tasks/" + response.json()["id"]
        assert client.get(path).status_code == 401
        assert (
            client.get(path, headers=headers | {"X-Business-Id": "other"}).status_code
            == 404
        )
        assert client.get(path, headers=headers).json()["last_event"] >= 1
        assert (
            client.get(path + "/events?after=0&limit=1", headers=headers).json()[0][
                "sequence"
            ]
            == 1
        )


def test_executor_recovers_before_retry() -> None:
    """Ensure an uncertain external publish uses the original operation ID."""

    async def scenario() -> None:
        """Observe a timeout and recover by GET without another mutation."""
        seen: list[str] = []

        def respond(request: httpx.Request) -> httpx.Response:
            """Return a successful receipt only once reconciliation occurs."""
            seen.append(request.method)
            if request.method == "PUT":
                raise httpx.ReadTimeout("Response lost")
            return httpx.Response(200, json={"status": "succeeded", "release_id": "v1"})

        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            adapter = ExecutorHTTP(
                client, "https://executor.test", "https://monitoring.test", "fake"
            )
            operation = uuid4()
            with pytest.raises(Unavailable):
                await adapter.run("publish", operation, {}, recover=False)
            assert (
                await adapter.run("publish", operation, {}, recover=True)
            ).release_id == "v1"
        assert seen == ["PUT", "GET"]

    asyncio.run(scenario())


def test_cycle_rejected() -> None:
    """Reject a plan that can never be scheduled."""
    with pytest.raises(ValidationError, match="cycle"):
        Plan.model_validate(
            {
                "goal": "Goal",
                "rationale": "Plan",
                "stages": [
                    {
                        "id": "a",
                        "executor": "sandbox",
                        "goal": "Feature",
                        "requires": ["a"],
                        "criteria": [
                            {"id": "check", "expected": "Expected", "check": "Test"}
                        ],
                    }
                ],
            }
        )
