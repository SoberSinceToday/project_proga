"""Async Linux host, Git, Docker, and Caddy primitives."""

import asyncio
import json
import os
import re
from collections.abc import Sequence
from pathlib import Path
from typing import BinaryIO
from uuid import UUID

import httpx

from .spec import Artifact, Health, Manifest, Registration, Release, Scope, dns_name
from .state import Rejected


class Process:
    """Execute only explicit argument vectors and hide raw diagnostics from callers."""

    async def run(
        self,
        *argv: str,
        timeout: float = 45,
        stdin: bytes | None = None,
        input_file: BinaryIO | None = None,
        output_file: BinaryIO | None = None,
        optional: bool = False,
        output_limit: int | None = None,
        merged: bool = False,
    ) -> bytes | None:
        """Run one host operation with bounded wait and no shell interpolation."""
        child = await asyncio.create_subprocess_exec(
            *argv,
            stdin=input_file
            or (
                asyncio.subprocess.PIPE
                if stdin is not None
                else asyncio.subprocess.DEVNULL
            ),
            stdout=output_file or asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT if merged else asyncio.subprocess.DEVNULL,
        )

        async def bounded() -> tuple[bytes, None]:
            """Read a bounded output stream and stop oversized commands."""
            assert child.stdout is not None and output_limit is not None
            if child.stdin is not None:
                child.stdin.write(stdin or b"")
                await child.stdin.drain()
                child.stdin.close()
            output = bytearray()
            while chunk := await child.stdout.read(
                min(8192, output_limit + 1 - len(output))
            ):
                output.extend(chunk)
                if len(output) > output_limit:
                    raise Rejected("Host command exceeded its output limit")
            await child.wait()
            return bytes(output), None

        try:
            exchange = child.communicate(stdin) if output_limit is None else bounded()
            output, _ = await asyncio.wait_for(exchange, timeout=timeout)
        except (TimeoutError, asyncio.CancelledError, Rejected, OSError):
            if child.returncode is None:
                child.kill()
            await child.wait()
            raise
        if child.returncode:
            if optional:
                return None
            raise Rejected(f"{Path(argv[0]).name} operation failed")
        return output or b""


class DockerHost:
    """Build registered revisions and run constrained containers on the controlled host."""

    def __init__(
        self,
        process: Process,
        client: httpx.AsyncClient,
        directory: Path,
        postgres: str,
        ingress_image: str = "caddy:2-alpine",
    ) -> None:
        """Use a private state directory for artifacts, secrets, and backup files."""
        self.process = process
        self.client = client
        self.directory = directory.resolve()
        self.postgres = postgres
        self.ingress_image = ingress_image

    async def git(self, repo: Path, *args: str) -> bytes:
        """Operate on a host-registered repository with a fixed builder identity."""
        return (
            await self.process.run(
                "git",
                "-C",
                str(repo),
                "-c",
                "user.name=UKassa builder",
                "-c",
                "user.email=builder@localhost",
                *args,
            )
            or b""
        )

    async def compile(
        self, operation: UUID, project: Registration, revisions: dict[str, str]
    ) -> Artifact:
        """Merge compatible committed branches and build an isolated image."""
        commits = [
            (
                await self.git(
                    project.repository, "rev-parse", "--verify", f"{ref}^{{commit}}"
                )
            )
            .decode()
            .strip()
            for ref in dict.fromkeys(value for _, value in sorted(revisions.items()))
        ]
        current = commits[0]
        for commit in commits[1:]:
            # Merge trees without checkout, executing hooks, or touching the user's working branch.
            tree = (
                (
                    await self.git(
                        project.repository,
                        "merge-tree",
                        "--write-tree",
                        current,
                        commit,
                    )
                )
                .decode()
                .splitlines()[0]
            )
            current = (
                (
                    await self.git(
                        project.repository,
                        "commit-tree",
                        tree,
                        "-p",
                        current,
                        "-p",
                        commit,
                        "-m",
                        "Integrate checked revisions",
                    )
                )
                .decode()
                .strip()
            )
        manifest = Manifest.model_validate_json(
            await self.git(project.repository, "show", f"{current}:.ukassa.json")
        )
        image = f"ukassa/{project.slug}:{operation.hex}"
        if (
            await self.process.run("docker", "image", "inspect", image, optional=True)
            is None
        ):
            archive = self.directory / f"{operation.hex}.tar"
            # Archive only committed source. A build receives no production credentials or Docker socket.
            try:
                await self.git(
                    project.repository,
                    "archive",
                    "--format=tar",
                    f"--output={archive}",
                    current,
                )
                with archive.open("rb") as bundle:
                    await self.process.run(
                        "docker",
                        "build",
                        "--network=none",
                        "--tag",
                        image,
                        "-",
                        input_file=bundle,
                        timeout=600,
                    )
            finally:
                archive.unlink(missing_ok=True)
        return Artifact(
            business_id=project.business_id,
            project_id=project.project_id,
            image=image,
            manifest=manifest,
            revision=current,
        )

    @staticmethod
    def constraints(cpu: str = "1", memory: str = "512m") -> tuple[str, ...]:
        """Apply least privilege to untrusted project containers."""
        return (
            "--user",
            "65532:65532",
            "--read-only",
            "--tmpfs",
            "/tmp:rw,nosuid,nodev,noexec,size=64m",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges",
            "--pids-limit=96",
            "--cpus",
            cpu,
            "--memory",
            memory,
            "--log-opt",
            "max-size=5m",
            "--log-opt",
            "max-file=2",
        )

    async def inspect(self, container: str) -> dict[str, object] | None:
        """Inspect a known container name instead of launching a duplicate."""
        result = await self.process.run(
            "docker", "container", "inspect", container, optional=True
        )
        if result is None:
            return None
        decoded = json.loads(result)
        return dict(decoded[0])

    async def execute(
        self,
        name: str,
        image: str,
        command: Sequence[str],
        *,
        network: str = "none",
        env: Path | None = None,
        timeout: int = 90,
    ) -> bool:
        """Run or resume a fixed-name one-shot container and read its real exit code."""
        prior = await self.inspect(name)
        if not prior:
            environment = ("--env-file", str(env)) if env else ()
            await self.process.run(
                "docker",
                "create",
                "--name",
                name,
                "--network",
                network,
                *self.constraints(),
                *environment,
                "--entrypoint",
                command[0],
                image,
                *command[1:],
            )
            prior = await self.inspect(name)
        assert prior is not None
        state = prior["State"]
        assert isinstance(state, dict)
        if state.get("Status") == "created":
            await self.process.run("docker", "start", name)
        observed = await self.process.run("docker", "wait", name, timeout=timeout)
        return (observed or b"").strip() == b"0"

    async def remove(self, name: str) -> None:
        """Remove an exact sandbox or failed candidate by its derived name."""
        await self.process.run("docker", "rm", "-f", name, optional=True)

    async def discard_release(self, identity: str) -> None:
        """Remove only the two containers owned by a release."""
        await self.remove(f"ingress-{identity}")
        await self.remove(f"release-{identity}")

    async def _ingress(
        self, identity: str, upstream: str, app_port: int, project_network: str
    ) -> str:
        """Publish a trusted reverse proxy while leaving the app on the project bridge."""
        network = project_network + "-edge"
        if (
            await self.process.run(
                "docker", "network", "inspect", network, optional=True
            )
            is None
        ):
            await self.process.run("docker", "network", "create", network)
        ingress = f"ingress-{identity}"
        if not await self.inspect(ingress):
            await self.process.run(
                "docker",
                "run",
                "-d",
                "--name",
                ingress,
                "--network",
                network,
                *self.constraints(cpu="0.5", memory="128m"),
                "--tmpfs",
                "/config:rw,nosuid,nodev,noexec,size=4m,mode=1777",
                "--tmpfs",
                "/data:rw,nosuid,nodev,noexec,size=4m,mode=1777",
                "--restart",
                "unless-stopped",
                "-p",
                "127.0.0.1::8080",
                self.ingress_image,
                "caddy",
                "reverse-proxy",
                "--from",
                "http://:8080",
                "--to",
                f"http://{upstream}:{app_port}",
                timeout=120,
            )
        members = json.loads(
            await self.process.run("docker", "network", "inspect", project_network)
            or b"[]"
        )
        if not any(
            item.get("Name") == ingress
            for item in members[0].get("Containers", {}).values()
        ):
            await self.process.run(
                "docker", "network", "connect", project_network, ingress
            )
        return ingress

    async def net(self, project: Registration) -> str:
        """Create a private project network with explicit opt-in to outbound access."""
        network = project.slug
        if (
            await self.process.run(
                "docker", "network", "inspect", network, optional=True
            )
            is None
        ):
            flags = () if project.public_network else ("--internal",)
            await self.process.run("docker", "network", "create", *flags, network)
        return network

    async def database(self, project: Registration) -> tuple[str, Path]:
        """Provision a persistent PostgreSQL volume and write only project-local credentials."""
        import secrets

        network = await self.net(project)
        db = f"{project.slug}-db"
        db_env = self.directory / f"{db}.env"
        app_env = self.directory / f"{project.slug}-app.env"
        if not db_env.exists():
            password = secrets.token_hex(32)
            atomic_text(
                db_env,
                f"POSTGRES_DB=project\nPOSTGRES_USER=project\nPOSTGRES_PASSWORD={password}\n",
            )
        password = (
            db_env.read_text(encoding="utf8").split("POSTGRES_PASSWORD=", 1)[1].strip()
        )
        atomic_text(
            app_env, f"DATABASE_URL=postgresql://project:{password}@{db}:5432/project\n"
        )
        if not await self.inspect(db):
            await self.process.run(
                "docker",
                "run",
                "-d",
                "--name",
                db,
                "--network",
                network,
                "--restart",
                "unless-stopped",
                "--memory",
                "512m",
                "--pids-limit",
                "128",
                "--env-file",
                str(db_env),
                "--volume",
                f"{db}:/var/lib/postgresql/data",
                self.postgres,
                timeout=160,
            )
        else:
            await self.process.run("docker", "start", db)
        for _ in range(30):
            if (
                await self.process.run(
                    "docker", "exec", db, "pg_isready", "-U", "project", optional=True
                )
                is not None
            ):
                return db, app_env
            await asyncio.sleep(1)
        raise Rejected("Project database is unavailable")

    async def deploy(
        self, operation: UUID, project: Registration, artifact: Artifact, hostname: str
    ) -> Release:
        """Start or reconcile a candidate release behind an unpublished loopback port."""
        network = await self.net(project)
        env = None
        if artifact.manifest.database:
            _, env = await self.database(project)
        if artifact.manifest.migrate and not await self.execute(
            f"migration-{operation.hex}",
            artifact.image,
            artifact.manifest.migrate,
            network=network,
            env=env,
        ):
            raise Rejected("Backward-compatible migration failed")
        name = f"release-{operation.hex}"
        if not await self.inspect(name):
            environment = ("--env-file", str(env)) if env else ()
            await self.process.run(
                "docker",
                "run",
                "-d",
                "--name",
                name,
                "--network",
                network,
                *self.constraints(),
                "--restart",
                "unless-stopped",
                *environment,
                artifact.image,
            )
        ingress = await self._ingress(
            operation.hex, name, artifact.manifest.port, network
        )
        port = (
            (await self.process.run("docker", "port", ingress, "8080/tcp") or b"")
            .decode()
            .strip()
        )
        match = re.fullmatch(r"127\.0\.0\.1:(\d{4,5})", port)
        if match is None:
            raise Rejected("Candidate has no permitted loopback port")
        mapped = int(match.group(1))
        for _ in range(25):
            if await self.probe(
                f"http://127.0.0.1:{mapped}", artifact.manifest.health, 200
            ):
                return Release(
                    business_id=project.business_id,
                    project_id=project.project_id,
                    id=operation.hex,
                    container=name,
                    ingress=ingress,
                    image=artifact.image,
                    port=mapped,
                    hostname=hostname,
                    manifest=artifact.manifest,
                )
            await asyncio.sleep(1)
        await self.discard_release(operation.hex)
        raise Rejected("Candidate did not pass the loopback smoke check")

    async def probe(
        self, origin: str, path: str, expected: int, contains: str | None = None
    ) -> bool:
        """Check a known target without redirects and limit how much response data is read."""
        if path.startswith("//") or ".." in path.split("/"):
            return False
        try:
            async with self.client.stream(
                "GET", origin + path, follow_redirects=False
            ) as response:
                if response.status_code != expected:
                    return False
                if contains is None:
                    return True
                data = bytearray()
                async for chunk in response.aiter_bytes(chunk_size=4096):
                    data.extend(chunk)
                    if len(data) >= 65_536:
                        break
                return contains.encode() in data
        except httpx.HTTPError:
            return False

    async def health(self, scope: Scope, release: Release | None) -> Health:
        """Report current running state, HTTPS health, and sanitized error counts."""
        from time import monotonic

        if release is None:
            return Health(business_id=scope.business_id, project_id=scope.project_id)
        started = monotonic()
        container = await self.inspect(release.container)
        state = container.get("State", {}) if container else {}
        running = isinstance(state, dict) and bool(state.get("Running"))
        origin = f"https://{release.hostname}"
        okay = running and await self.probe(origin, release.manifest.health, 200)
        logs = (
            await self.process.run(
                "docker",
                "logs",
                "--tail",
                "80",
                release.container,
                optional=True,
                merged=True,
            )
            or b""
        )
        errors = sum(b"error" in line.lower() for line in logs.splitlines())
        return Health(
            business_id=scope.business_id,
            project_id=scope.project_id,
            release_id=release.id,
            url=origin,
            running=running,
            healthy=okay,
            error_lines=errors,
            duration_ms=int((monotonic() - started) * 1000),
        )

    async def backup(self, project: Registration, operation: UUID) -> Path:
        """Dump the project database into a private file and verify its table of contents."""
        db, _ = await self.database(project)
        path = self.directory / f"{project.slug}-{operation.hex}.dump"
        partial = path.with_suffix(".partial")
        if not path.exists():
            with partial.open("wb") as output:
                await self.process.run(
                    "docker",
                    "exec",
                    db,
                    "pg_dump",
                    "-U",
                    "project",
                    "-Fc",
                    "project",
                    output_file=output,
                    timeout=300,
                )
            with partial.open("rb") as backup:
                await self.process.run(
                    "docker",
                    "exec",
                    "-i",
                    db,
                    "pg_restore",
                    "--list",
                    input_file=backup,
                )
            partial.replace(path)
        return path

    async def restore(
        self, project: Registration, operation: UUID, artifact: UUID
    ) -> str:
        """Restore a verified backup into a separate database without overwriting production."""
        db, _ = await self.database(project)
        path = self.directory / f"{project.slug}-{artifact.hex}.dump"
        if not path.is_file():
            raise Rejected("Scoped backup does not exist")
        destination = "verified_" + operation.hex
        # Recreate only the stable operation-specific verification database on a resumed job.
        await self.process.run(
            "docker", "exec", db, "dropdb", "--if-exists", "-U", "project", destination
        )
        await self.process.run(
            "docker", "exec", db, "createdb", "-U", "project", destination
        )
        with path.open("rb") as source:
            await self.process.run(
                "docker",
                "exec",
                "-i",
                db,
                "pg_restore",
                "--exit-on-error",
                "-U",
                "project",
                "-d",
                destination,
                input_file=source,
                timeout=300,
            )
        await self.process.run(
            "docker",
            "exec",
            db,
            "psql",
            "-U",
            "project",
            "-d",
            destination,
            "-c",
            "SELECT 1",
        )
        return destination


def atomic_text(path: Path, value: str) -> None:
    """Write a private configuration file atomically on the same filesystem."""
    temporary = path.with_suffix(path.suffix + ".new")
    temporary.write_text(value, encoding="utf8")
    os.chmod(temporary, 0o600)
    temporary.replace(path)


class Caddy:
    """Materialize authorized HTTPS routes behind the host's Caddy service."""

    def __init__(
        self,
        cli: Process,
        config: Path,
        cabinet: str,
        upstream_port: int,
        grafana_host: str | None = None,
    ) -> None:
        """Fix the base route to the registered cabinet host and loopback upstream."""
        self.cli = cli
        self.config = config
        self.cabinet = dns_name(cabinet)
        self.upstream_port = upstream_port
        self.grafana = dns_name(grafana_host) if grafana_host else None

    def render(self, selected: list[Release]) -> str:
        """Render the cabinet, external liveness endpoint, and exact project hosts."""
        routes = {dns_name(release.hostname): release.port for release in selected}
        if self.grafana:
            routes[self.grafana] = 3000
        base = (
            "{\n    admin 127.0.0.1:2019\n}\n"
            f"{self.cabinet} {{\n"
            "    handle /__ukassa_health {\n"
            f"        rewrite * /health\n        reverse_proxy 127.0.0.1:{self.upstream_port}\n    }}\n"
            "    @cabinet_public path / /assets/* /api/*\n"
            f"    handle @cabinet_public {{\n        reverse_proxy 127.0.0.1:{self.upstream_port}\n    }}\n"
            "    handle {\n        respond 404\n    }\n}\n"
        )
        return base + "".join(
            f"{hostname} {{\n    reverse_proxy 127.0.0.1:{port}\n}}\n"
            for hostname, port in sorted(routes.items())
        )

    async def apply(self, selected: list[Release]) -> None:
        """Validate an entirely generated config and reload without dropping prior routes."""
        config = self.render(selected)
        new = self.config.with_suffix(".candidate")
        atomic_text(new, config)
        # The Caddy system service reads this generated config as its own user.
        os.chmod(new, 0o644)
        try:
            await self.cli.run(
                "caddy", "validate", "--config", str(new), "--adapter", "caddyfile"
            )
            await self.cli.run(
                "caddy", "reload", "--config", str(new), "--adapter", "caddyfile"
            )
            new.replace(self.config)
        finally:
            new.unlink(missing_ok=True)
