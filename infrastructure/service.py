"""Durable host deployment workflow behind the orchestrator's private API."""

import asyncio
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Annotated, Protocol
from uuid import UUID

import httpx
from fastapi import FastAPI, Header, HTTPException
from pydantic import TypeAdapter

from orchestrator.models import Evidence, ExecutionResult

from .host import Caddy, DockerHost, Process
from .resources import Capabilities, Invocation, InvocationResult
from .spec import (
    Artifact,
    Command,
    Health,
    RecoveryCursor,
    Registration,
    Release,
    Scope,
    Selection,
    dns_name,
)
from .state import Queue, Rejected, State, authorize, mount_queue

ACTIONS = {
    "sandbox",
    "assemble",
    "publish",
    "verify",
    "rollback",
    "recover",
    "backup",
    "restore",
    "prepare_resource",
    "activate_resource",
    "disable_resource",
}


class Router(Protocol):
    """Materialize only the declared HTTPS release selection."""

    async def apply(self, selected: list[Release]) -> None:
        """Replace the active routes with the given durable selection."""
        ...


class Infrastructure:
    """Own project execution, runtime diagnostics and release selection."""

    def __init__(
        self,
        state: State,
        host: DockerHost,
        router: Router,
        projects: list[Registration],
        domain: str,
        ttl_seconds: int = 3600,
        tool_image: str = "python:3.12-alpine",
        workspace: Path | None = None,
    ) -> None:
        """Bind projects to repositories and initialize the durable deployment collections."""
        self.host = host
        self.router = router
        self.projects = {project.key: project for project in projects}
        if len(self.projects) != len(projects):
            raise ValueError("Duplicate project registration")
        self.domain = dns_name(domain)
        self.ttl = timedelta(seconds=ttl_seconds)
        self.workspace = workspace.resolve() if workspace else None
        self.selection = state.table("selection", Selection)
        self.releases = state.table("releases", Release)
        self.artifacts = state.table("artifacts", Artifact)
        self.recovery = state.table("recovery", RecoveryCursor)
        self.routes_guard = asyncio.Lock()
        self.capabilities = Capabilities(state, host.process, self.project, tool_image)
        self.queue = Queue(state, self.handle, self.abort)

    def project(self, scope: Scope) -> Registration:
        """Require host registration before touching a repository or runtime."""
        project = self.projects.get(scope.key)
        if project is None and self.workspace is not None:
            candidate = (self.workspace / scope.slug).resolve()
            if candidate.parent == self.workspace and (
                (candidate / ".git").is_dir() or (candidate / "objects").is_dir()
            ):
                project = Registration(**scope.model_dump(), repository=candidate)
        if project is None:
            raise HTTPException(
                status_code=404, detail="Project is not registered on this host"
            )
        return project

    def admit(self, scope: Scope) -> None:
        """Validate a scope asserted by a trusted peer."""
        self.project(scope)

    async def active(self, scope: Scope) -> Release | None:
        """Read the desired release for a registered project."""
        selection = await self.selection.get(scope.key)
        return (
            await self.releases.get(f"{scope.key}/{selection.current}")
            if selection and selection.current
            else None
        )

    async def health(self, scope: Scope) -> Health:
        """Inspect only the actual current registered release."""
        self.admit(scope)
        return await self.host.health(scope, await self.active(scope))

    async def _reconcile_routes(self) -> None:
        """Apply all persisted routes while holding the Caddy-wide update lock."""
        selected = []
        for key, selection in await self.selection.all():
            if selection.current:
                release = await self.releases.get(f"{key}/{selection.current}")
                if release:
                    selected.append(release)
        await self.router.apply(selected)

    async def _select(self, scope: Scope, candidate: Release) -> None:
        """Save intent before applying routes and retry the same selection after a crash."""
        async with self.routes_guard:
            selected = await self.selection.get(scope.key) or Selection()
            if selected.current != candidate.id:
                selected = Selection(current=candidate.id, previous=selected.current)
                await self.selection.save(scope.key, selected)
            try:
                await self._reconcile_routes()
            except (Rejected, OSError, TimeoutError):
                # Return to the previous target if route installation could not be confirmed.
                await self.selection.save(
                    scope.key, Selection(current=selected.previous, undone=candidate.id)
                )
                await self._reconcile_routes()
                raise

    async def _undo(self, command: Command) -> ExecutionResult:
        """Withdraw a failed release without replacing a newer one."""
        async with self.routes_guard:
            selected = await self.selection.get(command.scope.key) or Selection()
            if selected.current == command.release_id:
                selected = Selection(
                    current=selected.previous, undone=command.release_id
                )
                await self.selection.save(command.scope.key, selected)
            elif selected.undone != command.release_id:
                raise Rejected("Rollback release is no longer current")
            await self._reconcile_routes()
        release = await self.active(command.scope)
        if release and not (await self.host.health(command.scope, release)).healthy:
            raise Rejected(
                "Previous release was selected but did not pass its HTTPS check"
            )
        if command.release_id:
            await self.host.discard_release(command.release_id)
        return ExecutionResult(
            status="succeeded",
            release_id=release.id if release else None,
            reason="Previous release verified"
            if release
            else "Failed first release withdrawn",
        )

    async def _test(
        self, operation: UUID, command: Command, project: Registration
    ) -> ExecutionResult:
        """Build immutable source, execute real sandbox tests, and save bounded evidence."""
        key = f"{command.scope.key}/{operation.hex}"
        artifact = await self.artifacts.get(key)
        if artifact is None:
            artifact = await self.host.compile(operation, project, command.revisions)
            await self.artifacts.save(key, artifact)
        name = f"sandbox-{operation.hex}"
        if not artifact.tested:
            try:
                okay = await self.host.execute(
                    name, artifact.image, artifact.manifest.test
                )
            except TimeoutError:
                await self.host.remove(name)
                raise Rejected("Sandbox time limit exceeded") from None
            output = await self.host.process.run(
                "docker", "logs", "--tail", "100", name, optional=True, merged=True
            )
            log = self.host.directory / f"sandbox-{operation.hex}.log"
            log.write_bytes((output or b"")[-65_536:])
            if not okay:
                raise Rejected("Sandbox tests failed; scoped sandbox log available")
            artifact.tested = True
            await self.artifacts.save(key, artifact)
        # Use the persisted artifact's original deadline on repeated equivalent operations.
        timestamp = (
            (self.host.directory / f"sandbox-{operation.hex}.log").stat().st_mtime
        )
        return ExecutionResult(
            status="succeeded",
            artifact=f"sandbox:{operation.hex}",
            expires_at=datetime.fromtimestamp(timestamp, UTC) + self.ttl,
        )

    async def _artifact(self, command: Command) -> Artifact:
        """Resolve a scoped, tested sandbox image from an opaque reference."""
        if not command.artifact or not command.artifact.startswith("sandbox:"):
            raise Rejected("A checked sandbox artifact is required")
        operation = UUID(command.artifact.split(":", 1)[1])
        artifact = await self.artifacts.get(f"{command.scope.key}/{operation.hex}")
        if artifact is None or not artifact.tested:
            raise Rejected("Checked artifact is missing or belongs to another project")
        log = self.host.directory / f"sandbox-{operation.hex}.log"
        if (
            not log.exists()
            or datetime.now(UTC)
            >= datetime.fromtimestamp(log.stat().st_mtime, UTC) + self.ttl
        ):
            raise Rejected("Sandbox artifact has expired")
        return artifact

    async def handle(self, operation: UUID, command: Command) -> ExecutionResult:
        """Execute one typed infrastructure operation."""
        project = self.project(command.scope)
        match command.action:
            case "sandbox":
                return await self._test(operation, command, project)
            case "assemble":
                await self._artifact(command)
                return ExecutionResult(status="succeeded", artifact=command.artifact)
            case "publish":
                key = f"{command.scope.key}/{operation.hex}"
                release = await self.releases.get(key)
                if release is None:
                    artifact = await self._artifact(command)
                    release = await self.host.deploy(
                        operation, project, artifact, f"{project.slug}.{self.domain}"
                    )
                    await self.releases.save(key, release)
                await self._select(command.scope, release)
                return ExecutionResult.model_validate(
                    {
                        "status": "succeeded",
                        "release_id": release.id,
                        "url": f"https://{release.hostname}",
                    }
                )
            case "verify":
                return await self._verify(command)
            case "rollback":
                return await self._undo(command)
            case "recover":
                release = await self.active(command.scope)
                if not release or release.id != command.release_id:
                    raise Rejected("Recovery applies only to the current release")
                health = await self.host.health(command.scope, release)
                if not health.healthy:
                    inspected = await self.host.inspect(release.container)
                    runtime = inspected.get("State") if inspected else None
                    marker = (
                        str(runtime.get("StartedAt", ""))
                        if isinstance(runtime, dict)
                        else ""
                    )
                    prior = await self.recovery.get(str(operation))
                    if prior is None:
                        await self.recovery.create(
                            str(operation), RecoveryCursor(started_at=marker)
                        )
                    # Restart/start only this registered release and restore its persisted route.
                    if prior is None or prior.started_at == marker:
                        await self.host.process.run(
                            "docker",
                            "restart" if health.running else "start",
                            release.container,
                        )
                    await self.host.process.run("docker", "start", release.ingress)
                    async with self.routes_guard:
                        await self._reconcile_routes()
                return ExecutionResult(status="succeeded", release_id=release.id)
            case "backup":
                await self.host.backup(project, operation)
                return ExecutionResult(
                    status="succeeded", artifact=f"backup:{operation.hex}"
                )
            case "restore":
                if not command.artifact or not command.artifact.startswith("backup:"):
                    raise Rejected("A verified backup reference is required")
                recovered = await self.host.restore(
                    project, operation, UUID(command.artifact[7:])
                )
                return ExecutionResult(
                    status="succeeded", artifact=f"database:{recovered}"
                )
            case "prepare_resource" | "activate_resource" | "disable_resource":
                return await self.capabilities.handle(operation, command)
            case _:
                raise Rejected("Unsupported host action")

    async def _verify(self, command: Command) -> ExecutionResult:
        """Check real HTTPS and produce one evidence record for each specified criterion."""
        release = await self.active(command.scope)
        if not release or release.id != command.release_id:
            raise Rejected("Only the current release can be verified")
        origin = f"https://{release.hostname}"
        healthy = await self.host.probe(origin, release.manifest.health, 200)
        evidence = []
        for criterion in command.criteria:
            test = release.manifest.checks.get(criterion.id)
            passed = bool(
                test
                and await self.host.probe(origin, test.path, test.status, test.contains)
            )
            evidence.append(
                Evidence(
                    criterion_id=criterion.id,
                    passed=passed and healthy,
                    reference=origin + (test.path if test else release.manifest.health),
                    observed="HTTPS check passed"
                    if passed and healthy
                    else "Probe failed or not declared in .ukassa.json",
                )
            )
        passed = healthy and all(item.passed for item in evidence)
        return ExecutionResult(
            status="succeeded" if passed else "failed",
            release_id=release.id,
            checks=evidence,
        )

    async def abort(self, operation: UUID, command: Command) -> ExecutionResult:
        """Stop only names created by this operation and preserve any active deployment."""
        if command.action == "sandbox":
            await self.host.remove(f"sandbox-{operation.hex}")
        if command.action == "publish":
            current = await self.active(command.scope)
            if not current or current.id != operation.hex:
                await self.host.discard_release(operation.hex)
            else:
                # A completed publication stays visible to the caller even if it raced with stop.
                await self._reconcile_routes()
                return ExecutionResult.model_validate(
                    {
                        "status": "succeeded",
                        "release_id": current.id,
                        "url": f"https://{current.hostname}",
                    }
                )
        return ExecutionResult(status="cancelled")

    async def cleanup(self) -> None:
        """Reclaim expired test containers and bounded logs without touching active images."""
        while True:
            deadline = datetime.now(UTC).timestamp() - self.ttl.total_seconds()
            for log in self.host.directory.glob("sandbox-*.log"):
                try:
                    identity = UUID(log.stem.removeprefix("sandbox-"))
                except ValueError:
                    continue
                if log.stat().st_mtime < deadline:
                    await self.host.remove(f"sandbox-{identity.hex}")
                    log.unlink(missing_ok=True)
            await asyncio.sleep(20)


def make_app(
    state: State,
    service: Infrastructure,
    token: str,
    client: httpx.AsyncClient | None = None,
    operations_url: str = "",
    *,
    reconcile_routes: bool = False,
) -> FastAPI:
    """Construct the private infrastructure API and its background worker."""

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        """Start durable work under the service lock."""
        try:
            async with state.open():
                if reconcile_routes:
                    # Preserve the selected releases while updating the public cabinet routes.
                    await service._reconcile_routes()
                workers = [
                    asyncio.create_task(service.queue.run()),
                    asyncio.create_task(service.cleanup()),
                ]
                if client is not None and operations_url:
                    workers.append(
                        asyncio.create_task(
                            service.capabilities.export(client, operations_url, token)
                        )
                    )
                try:
                    yield
                finally:
                    for worker in workers:
                        worker.cancel()
                    await asyncio.gather(*workers, return_exceptions=True)
        finally:
            if client is not None:
                await client.aclose()

    app = FastAPI(title="UKassa host execution", lifespan=lifespan)
    mount_queue(app, service.queue, token, ACTIONS, service.admit)

    @app.get("/health")
    async def health() -> dict[str, str]:
        """Expose a simple host-runtime liveness endpoint."""
        return {"status": "ok"}

    @app.get("/projects/{business}/{project}/health", response_model=Health)
    async def project_health(
        business: str,
        project: str,
        authorization: Annotated[str | None, Header()] = None,
    ) -> Health:
        """Return sanitized diagnostics for a registered tenant and project."""
        authorize(authorization, token)
        return await service.health(Scope(business_id=business, project_id=project))

    @app.get("/projects/{business}/{project}/sandboxes/{operation}/log")
    async def log(
        business: str,
        project: str,
        operation: UUID,
        authorization: Annotated[str | None, Header()] = None,
    ) -> dict[str, str]:
        """Read bounded sandbox output only in its executing project."""
        authorize(authorization, token)
        scope = Scope(business_id=business, project_id=project)
        service.admit(scope)
        job = await service.queue.jobs.get(str(operation))
        path = service.host.directory / f"sandbox-{operation.hex}.log"
        if (
            not job
            or job.command.scope != scope
            or job.command.action != "sandbox"
            or not path.is_file()
        ):
            raise HTTPException(status_code=404)
        return {"log": path.read_text(encoding="utf8", errors="replace")}

    @app.post(
        "/projects/{business}/{project}/capabilities/{capability}",
        response_model=InvocationResult,
    )
    async def invocation(
        business: str,
        project: str,
        capability: str,
        request: Invocation,
        authorization: Annotated[str | None, Header()] = None,
    ) -> InvocationResult:
        """Invoke an active project resource through its restricted runtime."""
        authorize(authorization, token)
        scope = Scope(business_id=business, project_id=project)
        service.admit(scope)
        try:
            return await service.capabilities.invoke(scope, capability, request)
        except Rejected as error:
            raise HTTPException(status_code=422, detail=str(error)) from None

    return app


def application() -> FastAPI:
    """Load host-owned registration and run with private peer credentials."""
    state = State(os.environ["CONTROL_DATABASE_URL"], "infrastructure", 850594231)
    path = Path(os.environ["INFRA_PROJECTS_FILE"])
    projects = TypeAdapter(list[Registration]).validate_json(path.read_bytes())
    root = Path(os.environ["INFRA_DATA_DIRECTORY"]).resolve()
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    cli = Process()
    client = httpx.AsyncClient(timeout=5, trust_env=False)
    host = DockerHost(
        cli, client, root, os.getenv("INFRA_POSTGRES_IMAGE", "postgres:17-alpine")
    )
    router = Caddy(
        cli,
        Path(os.environ["INFRA_CADDY_CONFIG"]),
        os.environ["CABINET_HOST"],
        int(os.getenv("CABINET_UPSTREAM_PORT", "8080")),
        os.getenv("OPERATIONS_GRAFANA_HOST"),
    )
    service = Infrastructure(
        state,
        host,
        router,
        projects,
        os.environ["INFRA_APPS_DOMAIN"],
        int(os.getenv("INFRA_SANDBOX_TTL", "3600")),
        workspace=Path(value) if (value := os.getenv("INFRA_WORKSPACE_ROOT")) else None,
    )
    return make_app(
        state,
        service,
        os.environ["ORCHESTRATOR_PEER_TOKEN"],
        client,
        os.getenv("ORCHESTRATOR_MONITORING_URL", ""),
        reconcile_routes=True,
    )
