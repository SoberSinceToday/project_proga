"""Prepare private cabinet configuration and the initial Caddy routes for Linux."""

import argparse
import base64
import binascii
import os
import secrets
from pathlib import Path
from tempfile import NamedTemporaryFile

from .host import Caddy, Process
from .spec import dns_name


def setting(contents: str, name: str, default: str = "") -> str:
    """Read the final single-line environment assignment without evaluating it."""
    for line in reversed(contents.splitlines()):
        key, separator, value = line.partition("=")
        if separator and key.strip() == name:
            value = value.strip()
            if len(value) > 1 and value[0] == value[-1] and value[0] in "\"'":
                return value[1:-1]
            return value
    return default


def cabinet_address(contents: str) -> tuple[str, int]:
    """Use the persisted cabinet host and port so upgrades retain the same address."""
    host = dns_name(setting(contents, "CABINET_HOST"))
    port = int(setting(contents, "CABINET_UPSTREAM_PORT", "8080"))
    if not 1 <= port <= 65535:
        raise ValueError("Invalid cabinet port")
    return host, port


def ensure_cabinet_key(platform: str, path: Path) -> None:
    """Keep the deployed key, migrate an existing key, or generate one for a new cabinet."""
    exists = path.exists()
    contents = path.read_text(encoding="utf8") if exists else ""
    private = setting(contents, "CABINET_ENCRYPTION_KEY")
    key = private or setting(platform, "CABINET_ENCRYPTION_KEY")
    if not key:
        if exists:
            raise ValueError("Missing encryption key in the existing cabinet environment file")
        # Fernet expects a URL-safe base64-encoded key with 32 bytes of entropy.
        key = base64.urlsafe_b64encode(secrets.token_bytes(32)).decode("ascii")
    try:
        if len(base64.b64decode(key, altchars=b"-_", validate=True)) != 32:
            raise ValueError
    except (ValueError, binascii.Error):
        raise ValueError("Invalid cabinet encryption key in the installer configuration") from None
    if private:
        path.chmod(0o600)
        return

    # Rename a private temporary file on the same filesystem to avoid partial credentials.
    temporary = NamedTemporaryFile(mode="w", encoding="utf8", dir=path.parent, delete=False)
    pending = Path(temporary.name)
    try:
        with temporary:
            if contents and not contents.endswith("\n"):
                contents += "\n"
            temporary.write(f"{contents}CABINET_ENCRYPTION_KEY={key}\n")
        pending.chmod(0o600)
        os.replace(pending, path)
    finally:
        pending.unlink(missing_ok=True)


def main() -> None:
    """Provide the installer's key creation, address and base Caddy commands."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("platform", type=Path)
    mode = parser.add_subparsers(dest="action", required=True)
    key = mode.add_parser("cabinet-key")
    key.add_argument("path", type=Path)
    mode.add_parser("address")
    mode.add_parser("caddy")
    args = parser.parse_args()
    contents = args.platform.read_text(encoding="utf8")
    try:
        if args.action == "cabinet-key":
            ensure_cabinet_key(contents, args.path)
        else:
            host, port = cabinet_address(contents)
            if args.action == "address":
                print(host, port)
            else:
                grafana = setting(contents, "OPERATIONS_GRAFANA_HOST")
                caddy = Caddy(Process(), Path("/etc/caddy/Caddyfile"), host, port, grafana or None)
                print(caddy.render([]), end="")
    except ValueError as error:
        raise SystemExit(str(error)) from None


if __name__ == "__main__":
    main()
