"""Persist protected credentials and keep shop references tied to their stores."""

from cryptography.fernet import Fernet
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from .models import Kind, ModelInput, ShopInput
from .store import Audit, Connection, RetiredShop, Session, identifier


async def store_connection(db: AsyncSession, dialect: str, cipher: Fernet, session: Session,
                           business: str, data: ModelInput | ShopInput) -> Connection:
    """Write a credential and its audit entry in the caller's authorized transaction."""
    kind: Kind
    if isinstance(data, ModelInput):
        kind, label, value = "model", data.model, data.api_key.get_secret_value()
    else:
        kind, label, value = "shop", data.shop_id, data.secret_key.get_secret_value()
    encrypted = cipher.encrypt(f"{business}:{kind}:{value}".encode())
    insert = sqlite_insert if dialect == "sqlite" else pg_insert
    # SQLite serializes the writer at the INSERT. PostgreSQL then locks the current row.
    await db.execute(insert(Connection).values(reference=identifier(), business_id=business, kind=kind,
                     label=label, ciphertext=encrypted).on_conflict_do_nothing(
                         index_elements=[Connection.business_id, Connection.kind]))
    row = (await db.scalars(select(Connection).where(Connection.business_id == business, Connection.kind == kind)
                            .with_for_update().execution_options(populate_existing=True))).one()
    if kind == "shop" and row.label != label:
        # A previous order can still reconcile through its original shop's retained reference.
        db.add(RetiredShop(reference=row.reference, business_id=business, label=row.label, ciphertext=row.ciphertext))
        row.reference = identifier()
    if kind == "shop":
        # Rotating a key for the same shop also updates references retained from earlier switches.
        previous = await db.scalars(select(RetiredShop).where(RetiredShop.business_id == business,
                                                            RetiredShop.label == label))
        for item in previous:
            item.ciphertext = encrypted
    row.label, row.ciphertext = label, encrypted
    db.add(Audit(business_id=business, actor_id=session.account_id, effective_id=session.account_id,
                 role="owner", test=False, action=f"{kind}.save", target=row.reference))
    return row
