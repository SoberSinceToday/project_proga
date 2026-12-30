"""Loopback-only owner interface backed by the persistent orchestrator."""

import os
from pathlib import Path
from uuid import UUID

import httpx
from fastapi import HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse
from sqlalchemy import select

from orchestrator.api import Service, make_app
from orchestrator.models import Clarification, CreateTask, Task
from orchestrator.store import Store, events, tasks
from orchestrator.worker import Worker
from orchestrator.workflow import snapshot

from .agent import QUESTION, Agent

WEB = Path(__file__).parent / "web"
OWNER = "local-owner"


def application():
    root = Path(os.getenv("STUDIO_DIRECTORY", ".studio")).resolve()
    root.mkdir(exist_ok=True, parents=True)
    store = Store(f"sqlite+aiosqlite:///{root.as_posix()}/studio.db")
    client = httpx.AsyncClient(trust_env=False, timeout=8)
    agent = Agent(root, client)
    worker = Worker(store, agent, agent, agent, poll_interval=0.25)
    app = make_app(store, worker, os.urandom(32).hex(), client)
    service = Service(store)

    @app.middleware("http")
    async def loopback(request: Request, call_next):
        if (
            request.url.hostname != "127.0.0.1"
            or not request.client
            or request.client.host != "127.0.0.1"
            or request.method == "POST"
            and request.headers.get("origin") != str(request.base_url).rstrip("/")
        ):
            return JSONResponse({"detail": "Loopback only"}, 403)
        response = await call_next(request)
        response.headers["Content-Security-Policy"] = (
            "default-src 'self'; frame-ancestors 'none'"
        )
        return response

    @app.get("/")
    async def home():
        return FileResponse(WEB / "index.html")

    @app.get("/assets/{name}")
    async def asset(name: str):
        if name not in {"chat.js", "style.css", "valley.png"}:
            raise HTTPException(404)
        return FileResponse(WEB / name)

    @app.get("/studio")
    async def projects():
        """List the owner's latest conversations using their creation events."""
        query = (
            select(tasks.c.body)
            .join(events, events.c.task_id == tasks.c.id)
            .where(tasks.c.business_id == OWNER, events.c.sequence == 1)
            .order_by(events.c.body["occurred_at"].as_string().desc())
            .limit(50)
        )
        async with store.engine.connect() as connection:
            rows = await connection.scalars(query)
            return [
                {
                    "id": row["id"],
                    "title": row["notes"][-1].split(";")[0]
                    if row["notes"]
                    else row["request"]["request"],
                    "status": row["status"],
                }
                for row in rows
            ]

    @app.post("/studio")
    async def start(note: Clarification):
        task = Task(
            business_id=OWNER,
            actor_id=OWNER,
            request=CreateTask(project_id="flowers", request=note.text),
        )
        return snapshot(await store.create(task))

    @app.post("/studio/{task_id}")
    async def answer(task_id: UUID, note: Clarification):
        task = await store.get(task_id, OWNER)
        if task.status != "waiting_input":
            raise HTTPException(409)
        return snapshot(await service.clarify(task_id, OWNER, note))

    @app.get("/studio/{task_id}")
    async def read(task_id: UUID):
        task = await store.get(task_id, OWNER)
        return {
            "state": snapshot(task),
            "request": task.request.request,
            "notes": task.notes,
            "question": QUESTION,
        }

    return app
