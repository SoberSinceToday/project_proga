"""Persist cabinet accounts, role assignments, scoped settings and audit records."""

import hashlib
import hmac
import secrets
from asyncio import Semaphore, to_thread
from time import time
from typing import Any, Optional
from uuid import uuid4

from sqlalchemy import BigInteger, ForeignKey, ForeignKeyConstraint, String, UniqueConstraint, event
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

from .models import Kind, LimitedRole, Role, SourceKind


def identifier() -> str:
    """Allocate a public identifier independently of user-supplied names."""
    return str(uuid4())


def epoch() -> int:
    """Return UTC epoch seconds for database-independent expiry checks."""
    return int(time())


class Base(DeclarativeBase):
    """Keep the cabinet tables separate from schemas owned by other services."""


class Account(Base):
    """Store identity, password verification material and installation-level power."""

    __tablename__ = "cabinet_accounts"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=identifier)
    email: Mapped[str] = mapped_column(String(254), unique=True)
    password_hash: Mapped[str] = mapped_column(String(97))
    installation_admin: Mapped[bool] = mapped_column(default=False)
    can_create_business: Mapped[bool] = mapped_column(default=False)


class Business(Base):
    """Represent the boundary for membership, projects and settings."""

    __tablename__ = "cabinet_businesses"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=identifier)
    name: Mapped[str] = mapped_column(String(120))


class Member(Base):
    """Grant a user exactly one role in one business."""

    __tablename__ = "cabinet_members"
    business_id: Mapped[str] = mapped_column(ForeignKey(Business.id), primary_key=True)
    account_id: Mapped[str] = mapped_column(ForeignKey(Account.id), primary_key=True, index=True)
    role: Mapped[Role] = mapped_column(String(16))


class Project(Base):
    """Provide the persisted project-to-business mapping used by integrations."""

    __tablename__ = "cabinet_projects"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=identifier)
    business_id: Mapped[str] = mapped_column(ForeignKey(Business.id), index=True)
    name: Mapped[str] = mapped_column(String(120))


class Session(Base):
    """Persist a hashed browser token and the current audited test identity."""

    __tablename__ = "cabinet_sessions"
    token_hash: Mapped[str] = mapped_column(String(64), primary_key=True)
    account_id: Mapped[str] = mapped_column(ForeignKey(Account.id), index=True)
    expires_at: Mapped[int] = mapped_column(index=True)
    test_business_id: Mapped[str | None] = mapped_column(String(36))
    test_account_id: Mapped[str | None] = mapped_column(String(36))
    test_role: Mapped[LimitedRole | None] = mapped_column(String(16))
    __table_args__ = (
        ForeignKeyConstraint(
            ["test_business_id", "test_account_id"],
            [Member.business_id, Member.account_id],
        ),
    )


class SourceRow(Base):
    """Store editable business content with structured catalogue fields when needed."""

    __tablename__ = "cabinet_sources"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=identifier)
    business_id: Mapped[str] = mapped_column(ForeignKey(Business.id), index=True)
    kind: Mapped[SourceKind] = mapped_column(String(16))
    title: Mapped[str] = mapped_column(String(120))
    content: Mapped[str] = mapped_column(String(8000))
    amount_minor: Mapped[int | None] = mapped_column(BigInteger)
    currency: Mapped[str | None] = mapped_column(String(3))
    active: Mapped[bool] = mapped_column(default=True)


class Connection(Base):
    """Store visible connection metadata and an encrypted, write-only credential."""

    __tablename__ = "cabinet_connections"
    __table_args__ = (UniqueConstraint("business_id", "kind"),)
    reference: Mapped[str] = mapped_column(String(36), primary_key=True, default=identifier)
    business_id: Mapped[str] = mapped_column(ForeignKey(Business.id))
    kind: Mapped[Kind] = mapped_column(String(16))
    label: Mapped[str] = mapped_column(String(200))
    ciphertext: Mapped[bytes]


class RetiredShop(Base):
    """Keep the original store reference of orders placed before a shop replacement."""

    __tablename__ = "cabinet_retired_shops"
    reference: Mapped[str] = mapped_column(String(36), primary_key=True)
    business_id: Mapped[str] = mapped_column(ForeignKey(Business.id), index=True)
    label: Mapped[str] = mapped_column(String(200))
    ciphertext: Mapped[bytes]


class Audit(Base):
    """Record actual and effective identity for settings and test-session actions."""

    __tablename__ = "cabinet_audit"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=identifier)
    business_id: Mapped[str] = mapped_column(ForeignKey(Business.id), index=True)
    actor_id: Mapped[str] = mapped_column(ForeignKey(Account.id))
    effective_id: Mapped[str] = mapped_column(ForeignKey(Account.id))
    role: Mapped[Role] = mapped_column(String(16))
    test: Mapped[bool]
    action: Mapped[str] = mapped_column(String(64))
    target: Mapped[str | None] = mapped_column(String(36))
    at: Mapped[int] = mapped_column(default=epoch)


class ChatThread(Base):
    """Persist an owner request before its asynchronous task is submitted."""

    __tablename__ = "cabinet_chat_threads"
    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    business_id: Mapped[str] = mapped_column(ForeignKey(Business.id), index=True)
    project_id: Mapped[str] = mapped_column(ForeignKey(Project.id))
    actor_id: Mapped[str] = mapped_column(ForeignKey(Account.id))
    request: Mapped[str] = mapped_column(String(8000))
    mode: Mapped[str] = mapped_column(String(10))
    task_id: Mapped[str | None] = mapped_column(String(36))
    created_at: Mapped[int] = mapped_column(default=epoch)
    client_scope: Mapped[Optional["ChatClient"]] = relationship(lazy="selectin")

    @property
    def client_id(self) -> str | None:
        """Use a persisted scope for every request that reaches the memory service."""
        return self.client_scope.account_id if self.client_scope else None


class ChatClient(Base):
    """Attach an authorized buyer to a chat without altering old thread rows."""

    __tablename__ = "cabinet_chat_clients"
    chat_id: Mapped[str] = mapped_column(ForeignKey(ChatThread.id), primary_key=True)
    business_id: Mapped[str] = mapped_column(String(36))
    account_id: Mapped[str] = mapped_column(String(36))
    __table_args__ = (ForeignKeyConstraint(["business_id", "account_id"], [Member.business_id, Member.account_id]),)


class ChatNote(Base):
    """Keep clarification text and its delivery receipt across lost responses."""

    __tablename__ = "cabinet_chat_notes"
    chat_id: Mapped[str] = mapped_column(ForeignKey(ChatThread.id), primary_key=True)
    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    content: Mapped[str] = mapped_column(String(8000))
    created_at: Mapped[int] = mapped_column(default=epoch)
    sent: Mapped[bool] = mapped_column(default=False)


class InputReceipt(Base):
    """Remember a protected input without retaining or replaying raw credentials."""

    __tablename__ = "cabinet_chat_inputs"
    chat_id: Mapped[str] = mapped_column(ForeignKey(ChatThread.id), primary_key=True)
    event_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    key: Mapped[str] = mapped_column(String(80))
    kind: Mapped[Kind] = mapped_column(String(16))
    reference: Mapped[str | None] = mapped_column(String(36))


class OrderMessage(Base):
    """Store a retryable order conversation independently of the payments service."""

    __tablename__ = "cabinet_order_messages"
    business_id: Mapped[str] = mapped_column(ForeignKey(Business.id), primary_key=True)
    project_id: Mapped[str] = mapped_column(ForeignKey(Project.id), primary_key=True)
    order_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    actor_id: Mapped[str] = mapped_column(ForeignKey(Account.id))
    effective_id: Mapped[str] = mapped_column(ForeignKey(Account.id))
    role: Mapped[Role] = mapped_column(String(16))
    test: Mapped[bool]
    text: Mapped[str] = mapped_column(String(8000))
    created_at: Mapped[int] = mapped_column(default=epoch)


def digest_token(token: str) -> str:
    """Hash the random browser token before looking it up or persisting it."""
    return hashlib.sha256(token.encode()).hexdigest()


def password_digest(password: str, salt: bytes) -> str:
    """Derive a salted scrypt hash with an explicit memory ceiling."""
    return hashlib.scrypt(password.encode(), salt=salt, n=2**15, r=8, p=1,
                          maxmem=64 * 1024**2, dklen=32).hex()


def sqlite_foreign_keys(connection: Any, _: Any) -> None:
    """Enforce the same foreign keys in SQLite that PostgreSQL enforces by default."""
    cursor = connection.cursor()
    cursor.execute("PRAGMA foreign_keys=ON")
    cursor.close()


class Store:
    """Supply asynchronous transactions and limit expensive password work."""

    def __init__(self, url: str) -> None:
        """Build the async engine for PostgreSQL or file-backed SQLite."""
        self.engine = create_async_engine(url, hide_parameters=True, pool_pre_ping=True)
        self.dialect = self.engine.dialect.name
        if self.dialect == "sqlite":
            event.listen(self.engine.sync_engine, "connect", sqlite_foreign_keys)
        self.sessions = async_sessionmaker(self.engine, expire_on_commit=False)
        self.password_slots = Semaphore(4)

    async def open(self) -> None:
        """Create missing tables before accepting requests."""
        async with self.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

    async def encode_password(self, password: str) -> str:
        """Compute a salted hash off the event loop for a new account."""
        salt = secrets.token_bytes(16)
        async with self.password_slots:
            digest = await to_thread(password_digest, password, salt)
        return f"{salt.hex()}:{digest}"

    async def verify_password(self, password: str, encoded: str | None) -> bool:
        """Use a dummy hash for an unknown account and compare in constant time."""
        salt, expected = (encoded or ("0" * 32 + ":" + "0" * 64)).split(":")
        async with self.password_slots:
            digest = await to_thread(password_digest, password, bytes.fromhex(salt))
        return hmac.compare_digest(digest, expected) and encoded is not None
