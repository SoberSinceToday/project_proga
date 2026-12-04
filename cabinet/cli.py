"""Provision the first owner or installation administrator from a trusted console."""

import argparse
import asyncio
import os
from getpass import getpass

from pydantic import ValidationError
from sqlalchemy.exc import IntegrityError

from .models import Credentials
from .store import Account, Store


async def provision(store: Store, credentials: Credentials, installation_admin: bool = False) -> str:
    """Create a fresh business creator with an optional installation-wide grant."""
    account = Account(email=credentials.email, can_create_business=True,
                      installation_admin=installation_admin,
                      password_hash=await store.encode_password(credentials.password.get_secret_value()))
    async with store.sessions.begin() as db:
        db.add(account)
    return account.id


async def run(credentials: Credentials, installation_admin: bool) -> None:
    """Initialize schema and provision an account using the same database as the app."""
    url = os.environ.get("CABINET_DATABASE_URL") or os.environ["CONTROL_DATABASE_URL"]
    store = Store(url)
    try:
        await store.open()
        await provision(store, credentials, installation_admin)
    except IntegrityError:
        raise SystemExit("Учётная запись с этим email уже существует") from None
    finally:
        await store.engine.dispose()


def main() -> None:
    """Read passwords interactively so they stay out of process arguments and shell history."""
    parser = argparse.ArgumentParser(description="Создать учётную запись владельца ЛК")
    parser.add_argument("email")
    parser.add_argument("--installation-admin", action="store_true")
    args = parser.parse_args()
    password = getpass("Пароль (от 12 символов): ")
    if password != getpass("Повторите пароль: "):
        raise SystemExit("Пароли не совпадают")
    try:
        credentials = Credentials(email=args.email, password=password)
    except ValidationError:
        raise SystemExit("Проверьте email и длину пароля (от 12 до 256 символов)") from None
    asyncio.run(run(credentials, args.installation_admin))
    print("Учётная запись создана")


if __name__ == "__main__":
    main()
