"""Validate short/long memory, scope, and resource activation based on receipts."""

import asyncio
from pathlib import Path
from uuid import UUID, uuid4

import pytest

from orchestrator.memory import ChatMessage, Fact, Memory, Summary
from orchestrator.models import (
    Action,
    CreateTask,
    Evidence,
    ExecutionResult,
    ResourceSpec,
    Task,
)
from orchestrator.resources import Registry
from orchestrator.store import Conflict, MissingTask, Store


class SummaryModel:
    """Return deterministic evidence-backed facts using the injected model interface."""

    def __init__(self) -> None:
        """Record which ranges were summarized."""
        self.calls: list[tuple[str, list[UUID]]] = []

    async def summarise(
        self,
        previous: Summary | None,
        messages: list[ChatMessage],
        purpose: str,
    ) -> Summary:
        """Preserve one decision and attribute it to its first source."""
        self.calls.append((purpose, [message.id for message in messages]))
        return Summary(
            summary="Agreed on online delivery",
            facts=[
                Fact(
                    kind="agreement",
                    text="Online delivery approved",
                    sources=[messages[0].id],
                ),
                Fact(kind="agreement", text="Unsubstantiated claim", sources=[uuid4()]),
            ],
        )


class ResourceExecutor:
    """Acknowledge sandbox checks and simulate idempotent resource activation."""

    def __init__(self) -> None:
        """Record operations for duplicate detection."""
        self.calls: list[tuple[Action, UUID]] = []

    async def run(
        self,
        action: Action,
        operation: UUID,
        payload: dict[str, object],
        recover: bool,
    ) -> ExecutionResult:
        """Return typed receipts for each of the three lifecycle actions."""
        self.calls.append((action, operation))
        if action == "prepare_resource":
            return ExecutionResult(
                status="succeeded",
                artifact="sandbox://verified",
                checks=[
                    Evidence(
                        criterion_id="read-test",
                        passed=True,
                        reference="test://read",
                        observed="Passed",
                    ),
                ],
            )
        if action == "activate_resource":
            return ExecutionResult(
                status="succeeded", capability_id="scoped-capability"
            )
        return ExecutionResult(status="succeeded")

    async def cancel(self, operation: UUID) -> ExecutionResult:
        """Acknowledge cancellation of the operation."""
        return ExecutionResult(status="cancelled")


def test_chat_compaction_and_tenant_isolation(tmp_path: Path) -> None:
    """Cover MEM-01 and MEM-02 with persisted evidence and deletions."""

    async def scenario() -> None:
        """Cross the threshold, resume an isolated chat, and remove the source."""
        store = Store(f"sqlite+aiosqlite:///{(tmp_path / 'memory.db').as_posix()}")
        await store.start()
        try:
            model = SummaryModel()
            memory = Memory(store, model, len, window=600, reserve=100)
            chat_id, other_chat = uuid4(), uuid4()
            messages = [
                ChatMessage(id=uuid4(), role="user", content="a" * 85),
                ChatMessage(id=uuid4(), role="assistant", content="b" * 85),
                ChatMessage(id=uuid4(), role="user", content="fresh decision"),
            ]
            for message in messages:
                await memory.append(chat_id, "biz", "alice", message)
            await memory.append(chat_id, "biz", "alice", messages[-1])
            below = await memory.prompt(chat_id, "biz", "alice", "")
            assert below["summary"] is None
            context = await memory.prompt(chat_id, "biz", "alice", "instruction " * 7)
            assert model.calls[0][0] == "short-term"
            assert context["summary"] == "Agreed on online delivery"
            history = context["history"]
            assert (
                isinstance(history, list) and history[-1]["content"] == "fresh decision"
            )
            await memory.finish(chat_id, "biz", "alice")
            assert await memory.extract(chat_id, "biz", "alice")
            assert not await memory.extract(chat_id, "biz", "alice")
            result = await memory.lookup("biz", "alice", "delivery", other_chat)
            assert len(result) == 1 and result[0].sources == [messages[0].id]
            assert not await memory.lookup("biz", "bob", "delivery", other_chat)
            assert not await memory.lookup("other", "alice", "delivery", other_chat)
            with pytest.raises(MissingTask):
                await memory.get(chat_id, "biz", "bob")
            await memory.delete(chat_id, "biz", "alice", messages[0].id)
            assert await memory.lookup("biz", "alice", "delivery", other_chat) == []
        finally:
            await store.engine.dispose()

    asyncio.run(scenario())


def test_agent_resources_provision_idempotently(tmp_path: Path) -> None:
    """Cover the registry side of MEM-03 for each supported resource kind."""

    async def scenario() -> None:
        """Require evidence before activation and verify project isolation."""
        store = Store(f"sqlite+aiosqlite:///{(tmp_path / 'registry.db').as_posix()}")
        await store.start()
        try:
            executor = ResourceExecutor()
            registry = Registry(store, executor)
            task = await store.create(
                Task(
                    business_id="biz",
                    actor_id="owner",
                    request=CreateTask(project_id="demo", request="Prepare resources"),
                )
            )
            for kind in ("storage", "skill", "tool"):
                spec = ResourceSpec(
                    name=kind,
                    kind=kind,
                    purpose="Fixture",
                    definition="Scoped asset",
                    criteria=["read-test"],
                )
                first = await registry.ensure(task, spec)
                assert first.state == "activating" and first.checks == ["test://read"]
                active = await registry.ensure(task, spec)
                assert active.state == "active" and active.capability_id
                assert (await registry.ensure(task, spec)).id == active.id
                with pytest.raises(Conflict):
                    await registry.set_enabled(active.id, "biz", "other", False)
                assert (
                    await registry.set_enabled(active.id, "biz", "demo", False)
                ).state == "disabled"
                assert (
                    await registry.set_enabled(active.id, "biz", "demo", True)
                ).state == "active"
            assert len(await registry.list("biz", "demo")) == 3
            assert await registry.list("other", "demo") == []
            assert len(executor.calls) == 12
            assert len({operation for _, operation in executor.calls}) == 12
        finally:
            await store.engine.dispose()

    asyncio.run(scenario())
