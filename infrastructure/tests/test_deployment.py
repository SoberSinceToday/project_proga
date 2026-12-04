"""Contract and optional live Docker regression coverage for infrastructure."""

import asyncio
import json
import os
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from fastapi.testclient import TestClient

from infrastructure.host import Caddy, DockerHost, Process
from infrastructure.resources import Capabilities, Invocation
from infrastructure.service import Infrastructure, make_app
from infrastructure.spec import Command, Health, Manifest, Registration, Release, Scope, Selection
from infrastructure.state import State
from orchestrator.models import ResourceSpec


class Router:
    """Capture route changes to exercise the deployment state machine."""

    def __init__(self) -> None:
        """Keep the observable route revisions."""
        self.routes: list[list[str]] = []

    async def apply(self, selected: list[Release]) -> None:
        """Record all candidates in the current proxy snapshot."""
        self.routes.append([release.id for release in selected])


class VerifyHost(DockerHost):
    """Use fixed HTTPS outcomes to test the production route state machine."""

    def __init__(self, client: httpx.AsyncClient, path: Path) -> None:
        """Track the exact release discarded on rollback."""
        super().__init__(Process(), client, path, "postgres:17-alpine")
        self.good = True
        self.discarded: list[str] = []

    async def probe(
        self, origin: str, path: str, expected: int, contains: str | None = None
    ) -> bool:
        """Return the supplied smoke state."""
        return self.good

    async def health(self, scope: Scope, release: Release | None) -> Health:
        """Verify the restored route through the same recovery interface."""
        return Health(
            **scope.model_dump(),
            release_id=release.id if release else None,
            healthy=self.good,
        )

    async def discard_release(self, identity: str) -> None:
        """Record removal of the failed release only."""
        self.discarded.append(identity)


class LabHost(DockerHost):
    """Resolve the test's nominal HTTPS origin to its actual local ingress port."""

    test_port: int | None = None

    async def probe(
        self, origin: str, path: str, expected: int, contains: str | None = None
    ) -> bool:
        """Use the live loopback Caddy ingress without assuming public DNS in the test."""
        if origin == "https://shop.example.test" and self.test_port:
            origin = f"http://127.0.0.1:{self.test_port}"
        return await super().probe(origin, path, expected, contains)


def sqlite_url(directory: Path) -> str:
    """Use separate durable temporary storage for each test."""
    return f"sqlite+aiosqlite:///{(directory / 'test.db').as_posix()}"


def test_failed_verification_restores_previous_route(tmp_path: Path) -> None:
    """Restore the exact previous release after an unsuccessful HTTPS check."""

    async def scenario() -> None:
        """Drive the production service against a route recorder and durable state."""
        state = State(sqlite_url(tmp_path), "infrastructure", 31)
        scope = Scope(business_id="acme", project_id="shop")
        repo = Registration(**scope.model_dump(), repository=tmp_path)
        router = Router()
        async with httpx.AsyncClient() as client, state.open():
            host = VerifyHost(client, tmp_path)
            service = Infrastructure(state, host, router, [repo], "apps.example.test")
            for tag in ("previous", "candidate"):
                release = Release(
                    **scope.model_dump(),
                    id=tag,
                    container=f"app-{tag}",
                    ingress=f"ingress-{tag}",
                    image="fixture",
                    port=18080,
                    hostname="shop.apps.example.test",
                    manifest=Manifest(test=["pytest"]),
                )
                await service.releases.save(f"{scope.key}/{tag}", release)
                await service._select(scope, release)
            host.good = False
            probe = await service.handle(
                uuid4(),
                Command(**scope.model_dump(), action="verify", release_id="candidate"),
            )
            assert probe.status == "failed"
            host.good = True
            rollback = Command(
                **scope.model_dump(), action="rollback", release_id="candidate"
            )
            assert (await service.handle(uuid4(), rollback)).release_id == "previous"
            assert (await service.handle(uuid4(), rollback)).release_id == "previous"
            assert router.routes == [
                ["previous"],
                ["candidate"],
                ["previous"],
                ["previous"],
            ]
            assert set(host.discarded) == {"candidate"}

    asyncio.run(scenario())


def test_start_reconciles_current_routes_from_state(tmp_path: Path) -> None:
    """When the installed executor restarts, restore only the selected deployment routes."""
    state = State(sqlite_url(tmp_path), "infrastructure", 31)
    scope = Scope(business_id="acme", project_id="shop")
    project = Registration(**scope.model_dump(), repository=tmp_path)
    router = Router()
    client = httpx.AsyncClient()
    service = Infrastructure(state, VerifyHost(client, tmp_path), router, [project], "apps.example.test")

    async def store_release() -> None:
        """Persist a deployment before booting a fresh executor lifespan."""
        async with state.open():
            release = Release(**scope.model_dump(), id="current", container="app", ingress="proxy", image="app-image",
                              port=18080, hostname="shop.apps.example.test", manifest=Manifest(test=["pytest"]))
            await service.releases.save(f"{scope.key}/{release.id}", release)
            await service.selection.save(scope.key, Selection(current=release.id))

    asyncio.run(store_release())
    with TestClient(make_app(state, service, "fixture-token", client, reconcile_routes=True)) as app:
        assert app.get("/health").status_code == 200
        assert router.routes == [["current"]]


async def repository(process: Process, path: Path, with_db: bool) -> str:
    """Create committed test input with a real Dockerfile, server and smoke manifest."""
    path.mkdir()
    (path / "Dockerfile").write_text(
        'FROM python:3.12-alpine\nWORKDIR /app\nCOPY app.py .\nCMD ["python", "-B", "app.py"]\n',
        encoding="utf8",
    )
    (path / "app.py").write_text(
        "from http.server import BaseHTTPRequestHandler, HTTPServer\n"
        "class Handler(BaseHTTPRequestHandler):\n"
        " def do_GET(self):\n"
        "  self.send_response(200); self.end_headers(); self.wfile.write(b'healthy')\n"
        "HTTPServer(('0.0.0.0', 8080), Handler).serve_forever()\n",
        encoding="utf8",
    )
    (path / ".ukassa.json").write_text(
        json.dumps(
            {
                "test": ["python", "-c", "print('sandbox tested')"],
                "health": "/health",
                "database": with_db,
                "checks": {
                    "served": {"path": "/health", "status": 200, "contains": "healthy"}
                },
            }
        ),
        encoding="utf8",
    )
    await process.run("git", "init", str(path))
    await process.run("git", "-C", str(path), "add", "--", ".")
    await process.run(
        "git",
        "-C",
        str(path),
        "-c",
        "user.name=Fixture",
        "-c",
        "user.email=fixture@localhost",
        "commit",
        "-m",
        "Fixture",
    )
    return (
        (await process.run("git", "-C", str(path), "rev-parse", "HEAD") or b"")
        .decode()
        .strip()
    )


def test_host_api_validates_scope_and_idempotence(tmp_path: Path) -> None:
    """Reject unauthenticated, foreign, or mismatched operations before host execution."""
    state = State(sqlite_url(tmp_path), "infrastructure", 31)
    host = DockerHost(Process(), httpx.AsyncClient(), tmp_path, "postgres:17-alpine")
    project = Registration(business_id="acme", project_id="shop", repository=tmp_path)
    service = Infrastructure(state, host, Router(), [project], "apps.example.test")
    with TestClient(make_app(state, service, "peer", host.client)) as client:
        path = f"/operations/{uuid4()}"
        headers = {"Authorization": "Bearer peer"}
        command = {
            "business_id": "acme",
            "project_id": "shop",
            "action": "assemble",
            "artifact": "sandbox:" + uuid4().hex,
        }
        assert client.put(path, json=command).status_code == 401
        assert (
            client.put(
                path, json=command | {"business_id": "other"}, headers=headers
            ).status_code
            == 404
        )
        assert client.put(path, json=command, headers=headers).status_code == 202
        assert (
            client.put(
                path, json=command | {"artifact": "wrong"}, headers=headers
            ).status_code
            == 409
        )
        assert client.get(path, headers=headers).status_code == 200


@pytest.mark.skipif(
    os.getenv("UKASSA_DOCKER_TEST") != "1", reason="requires local Docker"
)
def test_live_sandbox_release_backup_and_restore(tmp_path: Path) -> None:
    """Build and run constrained Linux containers, then restore an actual PostgreSQL row."""

    async def scenario() -> None:
        """Run on Docker without touching non-test services or volumes."""
        process = Process()
        source = tmp_path / "repository"
        revision = await repository(process, source, True)
        project = Registration(
            business_id="fixture", project_id=uuid4().hex, repository=source
        )
        artifact_id, release_id, backup_id, restore_id, ctl_id = (
            uuid4() for _ in range(5)
        )
        db = f"{project.slug}-db"
        control = f"control-{ctl_id.hex}"
        async with httpx.AsyncClient(timeout=2, trust_env=False) as client:
            host = LabHost(process, client, tmp_path, "postgres:17-alpine")
            try:
                artifact = await host.compile(
                    artifact_id, project, {"feature": revision}
                )
                assert await host.execute(
                    f"sandbox-{artifact_id.hex}", artifact.image, artifact.manifest.test
                )
                release = await host.deploy(
                    release_id, project, artifact, "shop.example.test"
                )
                assert release.id == release_id.hex
                assert await host.probe(
                    f"http://127.0.0.1:{release.port}", "/health", 200, "healthy"
                )
                host.test_port = release.port
                recovery_state = State(sqlite_url(tmp_path), "live-recovery", 101)
                async with recovery_state.open():
                    service = Infrastructure(
                        recovery_state, host, Router(), [project], "example.test"
                    )
                    await service.releases.save(f"{project.key}/{release.id}", release)
                    await service._select(project, release)
                    await process.run("docker", "stop", release.container)
                    assert not (await service.health(project)).healthy
                    identity = uuid4()
                    receipt = await service.handle(
                        identity,
                        Command(
                            business_id=project.business_id,
                            project_id=project.project_id,
                            action="recover",
                            release_id=release.id,
                        ),
                    )
                    assert receipt.status == "succeeded"
                    for _ in range(15):
                        if (await service.health(project)).healthy:
                            break
                        await asyncio.sleep(0.5)
                    assert (await service.health(project)).healthy
                await process.run(
                    "docker",
                    "exec",
                    db,
                    "psql",
                    "-U",
                    "project",
                    "-c",
                    "CREATE TABLE proof (value text); INSERT INTO proof VALUES ('consistent');",
                )
                await host.backup(project, backup_id)
                restored = await host.restore(project, restore_id, backup_id)
                evidence = await process.run(
                    "docker",
                    "exec",
                    db,
                    "psql",
                    "-U",
                    "project",
                    "-d",
                    restored,
                    "-Atc",
                    "SELECT value FROM proof",
                )
                assert (evidence or b"").strip() == b"consistent"

                # Test the persistent control service against real PostgreSQL as well.
                await process.run(
                    "docker",
                    "run",
                    "-d",
                    "--name",
                    control,
                    "-p",
                    "127.0.0.1::5432",
                    "-e",
                    "POSTGRES_PASSWORD=test-control-only",
                    "postgres:17-alpine",
                )
                address = (
                    (await process.run("docker", "port", control, "5432/tcp") or b"")
                    .decode()
                    .strip()
                )
                for _ in range(30):
                    if (
                        await process.run(
                            "docker",
                            "exec",
                            control,
                            "pg_isready",
                            "-U",
                            "postgres",
                            "-h",
                            "127.0.0.1",
                            optional=True,
                        )
                        is not None
                    ):
                        break
                    await asyncio.sleep(1)
                state = State(
                    f"postgresql+psycopg://postgres:test-control-only@{address}/postgres",
                    "probe",
                    99,
                )

                async def postgres_roundtrip() -> None:
                    """Check durable control records across service restarts."""
                    async with state.open():
                        assert await state.table("health", Health).create(
                            "fixture", Health(business_id="test", project_id="live")
                        )
                    async with state.open():
                        assert (
                            await state.table("health", Health).get("fixture")
                            is not None
                        )

                def check_postgres() -> None:
                    """Give psycopg a selector loop while Docker stays on the subprocess loop."""
                    with asyncio.Runner(
                        loop_factory=asyncio.SelectorEventLoop
                    ) as runner:
                        runner.run(postgres_roundtrip())

                await asyncio.to_thread(check_postgres)

                # Check a generated tool against its real JSON schema and sandbox case.
                capability_state = State(
                    sqlite_url(tmp_path), "capability-fixture", 100
                )
                async with capability_state.open():
                    capabilities = Capabilities(
                        capability_state,
                        process,
                        lambda _: project,
                        "python:3.12-alpine",
                    )
                    resource = uuid4()
                    scope = Scope(
                        business_id=project.business_id, project_id=project.project_id
                    )
                    prepared = await capabilities.handle(
                        uuid4(),
                        Command(
                            **scope.model_dump(),
                            action="prepare_resource",
                            resource_id=resource,
                            specification=ResourceSpec(
                                name="double",
                                kind="tool",
                                purpose="Double a test integer",
                                criteria=["double"],
                                definition=json.dumps(
                                    {
                                        "source": "def run(value):\n    return value * 2",
                                        "input_schema": {"type": "integer"},
                                        "output_schema": {"type": "integer"},
                                        "tests": {
                                            "double": {"input": 3, "expected": 6}
                                        },
                                    }
                                ),
                            ),
                        ),
                    )
                    assert prepared.status == "succeeded" and prepared.checks[0].passed
                    await capabilities.handle(
                        uuid4(),
                        Command(
                            **scope.model_dump(),
                            action="activate_resource",
                            resource_id=resource,
                            artifact=prepared.artifact,
                        ),
                    )
                    assert (
                        await capabilities.invoke(
                            scope,
                            resource.hex,
                            Invocation(action="run", input=5),
                        )
                    ).output == 10

                # Use Caddy's own parser for the real generated configuration.
                caddy = Caddy(
                    process, tmp_path / "Caddyfile", "cabinet.example.test", 8080
                )
                config = caddy.render([release])
                await caddy.cli.run(
                    "docker",
                    "run",
                    "--rm",
                    "-i",
                    "--entrypoint",
                    "caddy",
                    "caddy:2-alpine",
                    "adapt",
                    "--config",
                    "-",
                    "--adapter",
                    "caddyfile",
                    stdin=config.encode(),
                )
            finally:
                for name in (
                    control,
                    f"ingress-{release_id.hex}",
                    f"release-{release_id.hex}",
                    f"sandbox-{artifact_id.hex}",
                    db,
                ):
                    await process.run("docker", "rm", "-fv", name, optional=True)
                await process.run(
                    "docker", "network", "rm", project.slug, optional=True
                )
                await process.run(
                    "docker", "network", "rm", project.slug + "-edge", optional=True
                )
                await process.run("docker", "volume", "rm", db, optional=True)
                await process.run(
                    "docker",
                    "image",
                    "rm",
                    f"ukassa/{project.slug}:{artifact_id.hex}",
                    optional=True,
                )

    asyncio.run(scenario())
