"""Persist chat requests and proxy only tasks that belong to an authorized thread."""

from collections.abc import AsyncIterator, Callable, Coroutine
from typing import Annotated, Any, Literal
from uuid import UUID

import httpx
from cryptography.fernet import Fernet
from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import TypeAdapter, ValidationError
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from orchestrator.memory import ChatMessage, MemoryQuery, MemoryView, SourceCorrection
from orchestrator.models import Clarification, ConnectionProvided, CreateTask, Event
from orchestrator.workflow import Snapshot

from .connections import store_connection
from .models import ChatInput, NoteInput, ProtectedConnectionInput, TaskConnectionInput
from .store import ChatClient, ChatNote, ChatThread, Connection, InputReceipt, Member, Session

EVENTS = TypeAdapter(list[Event])
PAGE = 100


class TaskGateway:
    """Use the configured private orchestrator, with scoped server-side headers."""

    def __init__(self, client: httpx.AsyncClient, token: str | None) -> None:
        """Reuse a pooled async HTTP client without exposing service credentials to browsers."""
        self.client = client
        self.token = token

    async def request(self, method: str, path: str, thread: ChatThread, *,
                      body: dict[str, Any] | None = None, params: dict[str, int | str] | None = None,
                      idempotency_key: str | None = None) -> httpx.Response:
        """Translate unavailable or rejected upstream requests into safe browser responses."""
        if not self.token:
            raise HTTPException(503, "Оркестратор для ЛК ещё не настроен")
        headers = {"Authorization": f"Bearer {self.token}", "X-Business-Id": thread.business_id,
                   "X-Actor-Id": thread.actor_id}
        if thread.client_id:
            headers["X-Client-Id"] = thread.client_id
        if idempotency_key:
            headers["Idempotency-Key"] = idempotency_key
        try:
            response = await self.client.request(method, path, headers=headers, json=body, params=params)
            response.raise_for_status()
        except httpx.HTTPStatusError as error:
            if path.startswith("/chats/") and error.response.status_code == 404:
                raise HTTPException(404, "Запись памяти недоступна") from None
            if path.startswith("/chats/") and error.response.status_code == 503:
                raise HTTPException(503, "Память оркестратора не настроена или временно недоступна") from None
            if error.response.status_code == 409:
                raise HTTPException(409, "Состояние задачи изменилось. Проверьте карточку и повторите действие") from None
            raise HTTPException(502, "Оркестратор не выполнил запрос") from None
        except httpx.RequestError:
            raise HTTPException(503, "Нет связи с оркестратором. Запись сохранена в ЛК") from None
        return response

    async def snapshot(self, method: str, path: str, thread: ChatThread, *,
                       body: dict[str, Any] | None = None, create: bool = False) -> Snapshot:
        """Validate the task ID and typed snapshot before recording or returning it."""
        response = await self.request(method, path, thread, body=body,
                                      idempotency_key=thread.id if create else None)
        try:
            value = Snapshot.model_validate_json(response.content)
            UUID(value.id)
            if thread.task_id and value.id != thread.task_id:
                raise ValueError("unexpected task")
        except (ValidationError, ValueError):
            raise HTTPException(502, "Оркестратор вернул некорректное состояние задачи") from None
        return value

    async def page(self, thread: ChatThread, after: int, through: int) -> list[Event]:
        """Return contiguous scoped events up to the snapshot's committed cursor."""
        if after >= through:
            return []
        response = await self.request("GET", f"/tasks/{thread.task_id}/events", thread,
                                      params={"after": after, "limit": PAGE})
        try:
            events = EVENTS.validate_json(response.content)
            for expected, item in enumerate(events, after + 1):
                if (item.sequence, str(item.task_id), item.business_id, item.project_id) != (
                    expected, thread.task_id, thread.business_id, thread.project_id,
                ):
                    raise ValueError("unexpected event scope or sequence")
            if len(events) < min(PAGE, through - after):
                raise ValueError("incomplete committed page")
        except (ValidationError, ValueError):
            raise HTTPException(502, "Оркестратор вернул некорректную историю задачи") from None
        return [item for item in events if item.sequence <= through]

    async def memory(self, thread: ChatThread, query: str = "") -> MemoryView:
        """Read and validate the memory associated with the cabinet thread."""
        response = await self.request("POST" if query else "GET", f"/chats/{thread.id}/memory/manage",
                                      thread, body={"query": query} if query else None)
        try:
            view = MemoryView.model_validate_json(response.content)
        except ValidationError:
            raise HTTPException(502, "Оркестратор вернул некорректную память") from None
        if view.business != thread.business_id or view.client != thread.client_id:
            raise HTTPException(502, "Оркестратор вернул память другого чата")
        return view


def thread_view(thread: ChatThread) -> dict[str, object]:
    """Return metadata used to restore an owner's selected conversation."""
    return {"id": thread.id, "project_id": thread.project_id, "request": thread.request,
            "mode": thread.mode, "task_id": thread.task_id, "created_at": thread.created_at,
            "client_id": thread.client_id}


def mount_chat(
    router: APIRouter, gateway: TaskGateway, dialect: str,
    database: Callable[[], AsyncIterator[AsyncSession]], current: Callable[..., Coroutine[Any, Any, Session]],
    authorize: Callable[[AsyncSession, Session, str], Coroutine[Any, Any, Any]],
    verify_project: Callable[[AsyncSession, str, str], Coroutine[Any, Any, None]],
    cipher: Fernet,
) -> None:
    """Register the chat endpoints with the cabinet's existing session and scope checks."""
    DB = Annotated[AsyncSession, Depends(database)]
    Browser = Annotated[Session, Depends(current)]
    prefix = "/api/businesses/{business_id}/chats"
    insert = sqlite_insert if dialect == "sqlite" else pg_insert

    async def load(db: AsyncSession, session: Session, business_id: UUID, chat_id: UUID) -> ChatThread:
        """Resolve task identity from durable cabinet data after verifying business ownership."""
        await authorize(db, session, str(business_id))
        row = await db.get(ChatThread, str(chat_id))
        if row is None or row.business_id != str(business_id):
            raise HTTPException(404, "Чат недоступен")
        if row.client_scope:
            client = await db.get(Member, (row.business_id, row.client_scope.account_id))
            if row.client_scope.business_id != row.business_id or not client or client.role != "buyer":
                raise HTTPException(404, "Чат недоступен")
        return row

    def task_path(row: ChatThread) -> str:
        """Require a confirmed submission before task commands or polling."""
        if not row.task_id:
            raise HTTPException(409, "Сначала отправьте запрос оркестратору")
        return f"/tasks/{row.task_id}"

    @router.get(prefix)
    async def list_threads(business_id: UUID, db: DB, session: Browser) -> list[dict[str, object]]:
        """Return chats belonging to the selected business, newest first."""
        scope = str(business_id)
        await authorize(db, session, scope)
        rows = await db.scalars(select(ChatThread).where(ChatThread.business_id == scope)
                                .order_by(ChatThread.created_at.desc(), ChatThread.id.desc()))
        return [thread_view(row) for row in rows]

    @router.put(prefix + "/{chat_id}", status_code=202)
    async def submit(business_id: UUID, chat_id: UUID, data: ChatInput, db: DB,
                     session: Browser) -> dict[str, object]:
        """Persist the request first and retry upstream creation with the same idempotency key."""
        scope = str(business_id)
        await authorize(db, session, scope)
        await verify_project(db, scope, str(data.project_id))
        actor_id = session.account_id
        client_id = str(data.client_id) if data.client_id else None
        if client_id:
            client = await db.get(Member, (scope, client_id))
            if not client or client.role != "buyer":
                raise HTTPException(404, "Клиент недоступен")
        created = await db.scalar(insert(ChatThread).values(id=str(chat_id), business_id=scope,
                                  actor_id=actor_id, project_id=str(data.project_id), request=data.request, mode=data.mode)
                                  .on_conflict_do_nothing(index_elements=[ChatThread.id]).returning(ChatThread.id))
        if created and client_id:
            await db.execute(insert(ChatClient).values(chat_id=created, business_id=scope, account_id=client_id))
        row = await load(db, session, business_id, chat_id)
        if (row.actor_id, row.project_id, row.request, row.mode, row.client_id) != (
            actor_id, str(data.project_id), data.request, data.mode, client_id,
        ):
            raise HTTPException(409, "Этот запрос уже сохранён с другими данными")
        await db.commit()
        if not row.task_id:
            task = CreateTask(project_id=row.project_id, request=data.request, mode=data.mode,
                              chat_id=chat_id, client_id=row.client_id)
            result = await gateway.snapshot("POST", "/tasks", row, body=task.model_dump(mode="json"), create=True)
            row.task_id = result.id
            await db.commit()
        return thread_view(row)

    @router.get(prefix + "/{chat_id}")
    async def read_thread(business_id: UUID, chat_id: UUID, db: DB, session: Browser) -> dict[str, object]:
        """Keep the stored transcript accessible during an orchestrator outage."""
        row = await load(db, session, business_id, chat_id)
        notes = await db.scalars(select(ChatNote).where(ChatNote.chat_id == row.id)
                                 .order_by(ChatNote.created_at, ChatNote.id))
        return {**thread_view(row), "notes": [
            {"id": note.id, "text": note.content, "created_at": note.created_at, "sent": note.sent}
            for note in notes
        ]}

    @router.get(prefix + "/{chat_id}/memory")
    async def view_memory(business_id: UUID, chat_id: UUID, db: DB, session: Browser) -> MemoryView:
        """Read the owner-authorized chat's sources, local facts, and remembered facts."""
        row = await load(db, session, business_id, chat_id)
        task_path(row)
        await db.commit()
        return await gateway.memory(row)

    @router.post(prefix + "/{chat_id}/memory/search")
    async def search_memory(business_id: UUID, chat_id: UUID, query: MemoryQuery, db: DB,
                            session: Browser) -> MemoryView:
        """Search only within the persisted client context."""
        row = await load(db, session, business_id, chat_id)
        task_path(row)
        await db.commit()
        return await gateway.memory(row, query.query)

    @router.post(prefix + "/{chat_id}/memory/finish", status_code=204)
    async def finish_memory(business_id: UUID, chat_id: UUID, db: DB, session: Browser) -> None:
        """Ask the orchestrator to extract the prepared conversation for future recall."""
        row = await load(db, session, business_id, chat_id)
        task_path(row)
        assert row.task_id is not None
        notes = await db.scalars(select(ChatNote).where(ChatNote.chat_id == row.id, ChatNote.sent.is_(True))
                                 .order_by(ChatNote.created_at, ChatNote.id))
        sources = [ChatMessage(id=UUID(row.task_id), role="user", content=row.request)]
        sources.extend(ChatMessage(id=UUID(note.id), role="user", content=note.content) for note in notes)
        await db.commit()
        # Older cabinet threads may predate memory. Stable source IDs also preserve later edits and deletions.
        for source in sources:
            await gateway.request("PUT", f"/chats/{row.id}/messages", row, body=source.model_dump(mode="json"))
        await gateway.request("POST", f"/chats/{row.id}/finish", row)

    async def update_memory(business_id: UUID, chat_id: UUID, item: UUID,
                            kind: Literal["sources", "facts"], db: AsyncSession, session: Session,
                            note: NoteInput | None = None) -> None:
        """Allow edits only for owned memory and only to actionable user sources."""
        row = await load(db, session, business_id, chat_id)
        task_path(row)
        await db.commit()
        suffix = "memory/facts"
        if kind == "sources":
            memory = await gateway.memory(row)
            if not any(item == source.id for source in memory.sources):
                if note is None:
                    return
                raise HTTPException(404, "Источник памяти недоступен")
            suffix = "messages"
        update = SourceCorrection(content=note.text).model_dump(mode="json") if note else None
        await gateway.request("PATCH" if note else "DELETE", f"/chats/{row.id}/{suffix}/{item}", row, body=update)

    @router.patch(prefix + "/{chat_id}/memory/{kind}/{item}", status_code=204)
    async def correct_memory(business_id: UUID, chat_id: UUID, kind: Literal["sources", "facts"], item: UUID,
                             note: NoteInput, db: DB, session: Browser) -> None:
        """Correct a memory fact or source within this chat's persisted scope."""
        await update_memory(business_id, chat_id, item, kind, db, session, note)

    @router.delete(prefix + "/{chat_id}/memory/{kind}/{item}", status_code=204)
    async def delete_memory(business_id: UUID, chat_id: UUID, kind: Literal["sources", "facts"], item: UUID,
                            db: DB, session: Browser) -> None:
        """Delete a memory fact or remove an input for future extraction."""
        await update_memory(business_id, chat_id, item, kind, db, session)

    @router.get(prefix + "/{chat_id}/state")
    async def state(business_id: UUID, chat_id: UUID, db: DB, session: Browser,
                    after: Annotated[int, Query(ge=0)] = 0) -> dict[str, object]:
        """Read a coherent snapshot and next page without skipping commits during polling."""
        row = await load(db, session, business_id, chat_id)
        path = task_path(row)
        await db.commit()
        snap = await gateway.snapshot("GET", path, row)
        events = await gateway.page(row, after, snap.last_event)
        return {"snapshot": snap, "events": events}

    @router.put(prefix + "/{chat_id}/notes/{note_id}", status_code=204)
    async def clarify(business_id: UUID, chat_id: UUID, note_id: UUID, data: NoteInput,
                      db: DB, session: Browser) -> None:
        """Persist a clarification and mark it delivered only after an idempotent reply."""
        row = await load(db, session, business_id, chat_id)
        path = task_path(row)
        note_key = (row.id, str(note_id))
        await db.execute(insert(ChatNote).values(chat_id=row.id, id=str(note_id), content=data.text)
                         .on_conflict_do_nothing(index_elements=[ChatNote.chat_id, ChatNote.id]))
        note = await db.get(ChatNote, note_key)
        assert note is not None
        if note.content != data.text:
            raise HTTPException(409, "Уточнение уже сохранено с другим текстом")
        await db.commit()
        if not note.sent:
            command = Clarification(text=note.content, command_id=note_id)
            await gateway.snapshot("POST", path + "/clarify", row, body=command.model_dump(mode="json"))
            note.sent = True
            await db.commit()

    @router.post(prefix + "/{chat_id}/commands/{command}", response_model=Snapshot)
    async def control(business_id: UUID, chat_id: UUID, command: Literal["stop", "verify"],
                      db: DB, session: Browser) -> Snapshot:
        """Forward only the supported cancellation and verification commands."""
        row = await load(db, session, business_id, chat_id)
        path = task_path(row)
        await db.commit()
        return await gateway.snapshot("POST", f"{path}/{command}", row)

    @router.post(prefix + "/{chat_id}/connections", response_model=Snapshot)
    async def provide(business_id: UUID, chat_id: UUID, data: TaskConnectionInput,
                      db: DB, session: Browser) -> Snapshot:
        """Resolve a connection from this business and send the task only an opaque reference."""
        row = await load(db, session, business_id, chat_id)
        path = task_path(row)
        identity = (row.id, str(data.event_id))
        receipt = await db.get(InputReceipt, identity)
        if receipt is None:
            await db.commit()
            snap = await gateway.snapshot("GET", path, row)
            declared = next((item for item in snap.plan.inputs if item.key == data.key), None) if snap.plan else None
            if declared is None:
                raise HTTPException(409, "Задача больше не ждёт это подключение")
            if declared.kind not in (None, data.kind):
                raise HTTPException(422, "Выберите подключение запрошенного типа")
            reference = await db.scalar(select(Connection.reference).where(
                Connection.business_id == row.business_id, Connection.kind == data.kind,
            ))
            if not reference:
                raise HTTPException(409, "Сначала сохраните это подключение в настройках бизнеса")
            await db.execute(insert(InputReceipt).values(chat_id=row.id, event_id=identity[1], key=data.key,
                kind=data.kind, reference=reference).on_conflict_do_nothing(
                    index_elements=[InputReceipt.chat_id, InputReceipt.event_id]))
            receipt = await db.get(InputReceipt, identity)
        if not receipt or receipt.key != data.key or receipt.kind != data.kind or not receipt.reference:
            raise HTTPException(409, "Команда ввода уже используется")
        command = ConnectionProvided(event_id=data.event_id, key=receipt.key, reference=UUID(receipt.reference))
        await db.commit()
        return await gateway.snapshot("POST", path + "/connections", row, body=command.model_dump(mode="json"))

    @router.post(prefix + "/{chat_id}/protected-input", response_model=Snapshot)
    async def protected_input(business_id: UUID, chat_id: UUID, data: ProtectedConnectionInput,
                              db: DB, session: Browser) -> Snapshot:
        """Save a requested credential once and retry delivery of its opaque reference."""
        row = await load(db, session, business_id, chat_id)
        path = task_path(row)
        identity = (row.id, str(data.event_id))
        receipt = await db.get(InputReceipt, identity)
        if receipt is None:
            await db.commit()
            snap = await gateway.snapshot("GET", path, row)
            pending = next((item for item in snap.pending_inputs if item.get("key") == data.key), None)
            if pending is None:
                # Another request may have delivered the same freshly committed input while we read the task.
                receipt = await db.get(InputReceipt, identity)
                if receipt is None:
                    raise HTTPException(409, "Задача больше не ждёт это подключение")
            else:
                if pending.get("kind") not in (None, data.connection.kind):
                    raise HTTPException(422, "Выберите подключение запрошенного типа")
                inserted = await db.scalar(insert(InputReceipt).values(chat_id=row.id, event_id=identity[1],
                    key=data.key, kind=data.connection.kind).on_conflict_do_nothing(
                        index_elements=[InputReceipt.chat_id, InputReceipt.event_id]).returning(InputReceipt.event_id))
                receipt = await db.get(InputReceipt, identity)
                assert receipt is not None
                if inserted:
                    connection = await store_connection(db, dialect, cipher, session, row.business_id, data.connection)
                    receipt.reference = connection.reference
        if not receipt or receipt.key != data.key or receipt.kind != data.connection.kind or not receipt.reference:
            raise HTTPException(409, "Команда ввода уже используется")
        command = ConnectionProvided(event_id=data.event_id, key=receipt.key, reference=UUID(receipt.reference))
        await db.commit()
        return await gateway.snapshot("POST", path + "/connections", row, body=command.model_dump(mode="json"))
