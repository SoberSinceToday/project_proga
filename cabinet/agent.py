"""Local template agent. Every accepted revision is built and tested by Docker."""

import asyncio
import json
import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx

from infrastructure.host import DockerHost, Process
from infrastructure.spec import Registration
from infrastructure.state import Rejected as HostError
from orchestrator.adapters import Rejected
from orchestrator.models import BusinessContext, ExecutionResult, Task

TEMPLATE = Path(__file__).parent / "template"
CHECKS = {"site": ("/", "Цветочная мастерская"), "bot": ("/bot", "Telegram")}
QUESTION = "Как называется мастерская? Укажите предложение с ценой и контакт для заказа. Разделите три ответа точкой с запятой."


def profile(data):
    """Interpret the owner's latest answer without executing user-supplied code."""
    notes = data["clarifications"]
    fields = [part.strip() for part in notes[-1].split(";")] if notes else []
    if len(fields) != 3 or any(not value or len(value) > 180 for value in fields):
        return None
    return dict(zip(("name", "offer", "contact"), fields), bot="/bot")


class Agent:
    def __init__(self, root: Path, client: httpx.AsyncClient):
        self.root = root
        self.client = client
        self.host = DockerHost(Process(), client, root, "postgres:17-alpine")

    async def load(self, task: Task) -> BusinessContext:
        return BusinessContext(sources=[])

    async def cancel(self, *args):
        return ExecutionResult(status="cancelled")

    async def run(self, role, operation, prompt, recover):
        """Dispatch both role handoffs and delivery actions for the local worker."""
        try:
            if isinstance(prompt, dict):
                return await self.deliver(role, operation, prompt)
            data = json.loads(prompt)["input"]
            return json.dumps(await self.handoff(role, data))
        except (HostError, OSError, httpx.HTTPError, TimeoutError) as error:
            raise Rejected(
                "Проверка Docker не удалась. Проверьте Docker Desktop и повторите запуск."
            ) from error

    async def handoff(self, role, data):
        settings = profile(data)
        if role == "planner":
            request = data["request"].lower()
            if "сайт" not in request or "бот" not in request:
                raise Rejected(
                    "Укажите в запросе сайт и бота для цветочной мастерской."
                )
            if "stage" in data:
                return {
                    "goal": data["stage"]["spec"]["goal"],
                    "rationale": "Повторная проверка",
                }
            stages = []
            for key, goal in (("site", "Сайт мастерской"), ("bot", "Telegram-бот")):
                stages.append(
                    {
                        "id": key,
                        "goal": goal,
                        "executor": "docker",
                        "access": [] if settings else ["profile"],
                        "criteria": [
                            {"id": key, "expected": goal, "check": "Проверка в Docker"}
                        ],
                    }
                )
            return {
                "goal": "Сайт и бот для цветочной мастерской",
                "rationale": "Оба канала используют один профиль",
                "inputs": [] if settings else [{"key": "profile", "prompt": QUESTION}],
                "stages": stages,
            }
        stage = data["stage"]
        key = stage["spec"]["id"]
        if role == "architect":
            return {
                "specification": stage["spec"]["goal"],
                "rationale": "Общий каталог",
            }
        if role == "developer":
            repo = self.root / data["task_id"] / str(data["plan_version"]) / key
            if not repo.exists():
                shutil.copytree(
                    TEMPLATE, repo, ignore=shutil.ignore_patterns("__pycache__")
                )
                (repo / "profile.json").write_text(
                    json.dumps(settings), encoding="utf8"
                )
                manifest = {
                    "test": ["python", "-B", "check.py"],
                    "checks": {
                        name: {"path": path, "contains": word}
                        for name, (path, word) in CHECKS.items()
                    },
                }
                (repo / ".ukassa.json").write_text(
                    json.dumps(manifest), encoding="utf8"
                )
                await self.host.git(repo, "init", "-q")
                await self.host.git(repo, "add", ".")
                await self.host.git(repo, "commit", "-qm", "Generate project")
            revision = (await self.host.git(repo, "rev-parse", "HEAD")).decode().strip()
            return {"revision": revision, "summary": stage["spec"]["goal"]}
        revision = stage["revision"]["revision"]
        if role == "tester":
            # The isolated Python checks exercise the generated profile, including bot replies.
            repo = self.root / data["task_id"] / str(data["plan_version"]) / key
            await self.host.process.run("python", "-B", str(repo / "check.py"))
            return {
                "revision": revision,
                "checks": [
                    {
                        "criterion_id": key,
                        "passed": True,
                        "reference": "check.py",
                        "observed": "Проверен профиль и ответы бота",
                    }
                ],
            }
        return {
            "revision": revision,
            "accepted": all(c["passed"] for c in stage["test"]["checks"]),
            "rationale": "Проверены результаты для текущей версии",
        }

    async def deliver(self, action, operation, data):
        """Build one shared image and verify both public routes on loopback."""
        run = self.host.process.run
        task = data["task_id"]
        repo = self.root / task / str(data["plan_version"]) / "site"
        project = Registration(
            business_id=data["business_id"],
            project_id=data["project_id"],
            repository=repo,
        )
        name = "studio-" + task
        if action == "sandbox":
            # The two independently generated working trees must match before publication.
            tree = await self.host.git(repo, "rev-parse", "HEAD^{tree}")
            other = await self.host.git(repo.parent / "bot", "rev-parse", "HEAD^{tree}")
            if tree != other:
                raise Rejected("Версии сайта и бота расходятся")
            artifact = await self.host.compile(
                operation, project, {"site": data["revisions"]["site"]}
            )
            test = "check-" + operation.hex
            try:
                if not await self.host.execute(
                    test, artifact.image, artifact.manifest.test
                ):
                    raise Rejected("Проверка приложения в песочнице не прошла")
            finally:
                await run("docker", "rm", "-f", test, optional=True)
            return ExecutionResult(
                status="succeeded",
                artifact=artifact.image,
                expires_at=datetime.now(UTC) + timedelta(hours=1),
            )
        if action == "assemble":
            await run("docker", "image", "inspect", data["artifact"])
            return ExecutionResult(status="succeeded", artifact=data["artifact"])
        if action == "publish":
            if not await self.host.inspect(name):
                await run(
                    "docker",
                    "run",
                    "-d",
                    "--name",
                    name,
                    "-p",
                    "127.0.0.1::8080",
                    *self.host.constraints(),
                    data["artifact"],
                )
            url = await self.origin(name)
            # Docker publishes the port before the application starts listening.
            for _ in range(40):
                if await self.host.probe(url, "/health", 200, "ok"):
                    return ExecutionResult(status="succeeded", url=url, release_id=name)
                await asyncio.sleep(0.25)
            await run("docker", "rm", "-f", name, optional=True)
            raise Rejected("Контейнер не ответил на проверку готовности.")
        if action == "rollback":
            await run("docker", "rm", "-f", name, optional=True)
            return ExecutionResult(status="succeeded")
        origin = await self.origin(name)
        if action == "verify":
            checks = []
            for key, (path, expected) in CHECKS.items():
                passed = await self.host.probe(origin, path, 200, expected)
                if key == "bot" and passed:
                    answer = await self.client.post(
                        origin + path, json={"message": {"text": "/price"}}
                    )
                    settings = json.loads((repo / "profile.json").read_text())
                    passed = passed and answer.json()["text"] == settings["offer"]
                checks.append(
                    {
                        "criterion_id": key,
                        "passed": passed,
                        "reference": origin + path,
                        "observed": "HTTP и содержимое"
                        if passed
                        else "Ошибка проверки",
                    }
                )
            return ExecutionResult(status="succeeded", checks=checks)
        if action == "monitor":
            if not await self.host.probe(origin, "/health", 200, "ok"):
                raise Rejected("Сервис не отвечает")
            return ExecutionResult(status="succeeded", monitoring_id=name)
        raise Rejected("Неизвестная операция")

    async def origin(self, name):
        address = await self.host.process.run("docker", "port", name, "8080/tcp")
        return "http://" + address.decode().strip()
