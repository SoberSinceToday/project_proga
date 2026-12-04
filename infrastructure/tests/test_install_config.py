"""Verify cabinet key upgrades and the Caddy routes produced by installation."""

import base64
import os
from pathlib import Path

import pytest

from infrastructure.host import Caddy, Process
from infrastructure.install_config import cabinet_address, ensure_cabinet_key, setting
from infrastructure.spec import Manifest, Release


def test_cabinet_key_is_private_stable_and_migrates(tmp_path: Path) -> None:
    """Keep the deployed key on reinstall and adopt the key from a manual deployment."""
    path = tmp_path / "cabinet.env"
    ensure_cabinet_key("", path)
    first = path.read_text(encoding="utf8")
    assert len(base64.urlsafe_b64decode(setting(first, "CABINET_ENCRYPTION_KEY"))) == 32
    if os.name == "posix":
        assert path.stat().st_mode & 0o777 == 0o600
    ensure_cabinet_key("", path)
    assert path.read_text(encoding="utf8") == first

    previous = base64.urlsafe_b64encode(bytes(range(32))).decode()
    legacy = f"CABINET_ENCRYPTION_KEY='{previous}'\n"
    ensure_cabinet_key(legacy, path)
    assert path.read_text(encoding="utf8") == first
    deployment = tmp_path / "manual.env"
    deployment.write_text("CABINET_PAYMENTS_URL=http://127.0.0.1:8093", encoding="utf8")
    ensure_cabinet_key(legacy, deployment)
    contents = deployment.read_text(encoding="utf8")
    assert setting(contents, "CABINET_ENCRYPTION_KEY") == previous
    assert setting(contents, "CABINET_PAYMENTS_URL") == "http://127.0.0.1:8093"


def test_invalid_existing_encryption_key_is_never_replaced(tmp_path: Path) -> None:
    """Fail on malformed credentials without rotating another deployment's key."""
    path = tmp_path / "cabinet.env"
    contents = "CABINET_ENCRYPTION_KEY=invalid-fixture-key\n"
    path.write_text(contents, encoding="utf8")
    with pytest.raises(ValueError, match="Invalid cabinet encryption key"):
        ensure_cabinet_key("", path)
    assert path.read_text(encoding="utf8") == contents
    path.write_text("CABINET_ENCRYPTION_KEY=\n", encoding="utf8")
    with pytest.raises(ValueError, match="Missing encryption key"):
        ensure_cabinet_key("", path)
    assert setting(path.read_text(encoding="utf8"), "CABINET_ENCRYPTION_KEY") == ""


def test_caddy_routing_keeps_releases_and_exposes_only_public_paths() -> None:
    """Keep the cabinet path policy across both initial install and release reloads."""
    settings = "CABINET_HOST=cabinet.example.test\nCABINET_UPSTREAM_PORT='8180'\n"
    host, port = cabinet_address(settings)
    assert (host, port) == ("cabinet.example.test", 8180)
    assert cabinet_address("CABINET_HOST=cabinet.example.test\n")[1] == 8080
    caddy = Caddy(Process(), Path("Caddyfile"), host, port, "grafana.example.test")
    release = Release(business_id="biz", project_id="shop", id="published", container="app",
                      ingress="proxy", image="app-image", port=18080, hostname="shop.apps.example.test",
                      manifest=Manifest(test=["pytest"]))
    base = caddy.render([])
    deployed = caddy.render([release])
    for config in (base, deployed):
        assert "handle /__ukassa_health {\n        rewrite * /health\n        reverse_proxy 127.0.0.1:8180" in config
        assert "@cabinet_public path / /assets/* /api/*" in config
        assert "handle {\n        respond 404\n    }" in config
        assert "/internal" not in config
        assert "grafana.example.test {\n    reverse_proxy 127.0.0.1:3000" in config
    assert "shop.apps.example.test {\n    reverse_proxy 127.0.0.1:18080" in deployed
