"""Local operator CLI; model execution always requires an explicit run command."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import shutil
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Annotated, Any
from uuid import uuid4

import httpx
import tomli_w
import typer
import uvicorn

from .. import allocator, cgroups, offload
from .api import ProjectOwner, create_app
from .config import initialize, load_config
from .errors import HubError
from .local_operator import bearer, is_loopback, loopback_url, operator_token
from .models import (
    Actor,
    CodexConfig,
    Command,
    GitSyncConfig,
    ProjectConfig,
    RepositoryConfig,
    Role,
    TaskContract,
    ValidationReport,
)
from .plugins import load_plugin
from .runtime.process import raise_open_files_limit
from .storage import atomic_write

# The service's interpreter switch interval, in seconds (Python's default is 0.005); see serve.
# TASKHUB_SWITCH_INTERVAL overrides it.
SWITCH_INTERVAL = 0.0002

app = typer.Typer(no_args_is_help=True, help="Persistent, domain-independent task coordination.")
tasks_app = typer.Typer(no_args_is_help=True)
workers_app = typer.Typer(no_args_is_help=True)
continuations_app = typer.Typer(no_args_is_help=True)
artifacts_app = typer.Typer(no_args_is_help=True)
records_app = typer.Typer(no_args_is_help=True, help="Administrative access to all historical records.")
notes_app = typer.Typer(no_args_is_help=True, help="Inspect private and public research notes.")
library_app = typer.Typer(no_args_is_help=True, help="Inspect the accepted mathematical Library.")
wiki_app = typer.Typer(no_args_is_help=True, help="Inspect public notes/wiki at the Library commit.")
talk_app = typer.Typer(no_args_is_help=True, help="Inspect private conversations as the operator.")
run_app = typer.Typer(no_args_is_help=True)
backend_app = typer.Typer(no_args_is_help=True,
                          help="Choose Codex or Claude for the workers created next, and the decision model.")
repository_app = typer.Typer(no_args_is_help=True, help="Manage the review publication repository.")
sync_app = typer.Typer(no_args_is_help=True, help="Publish reviewed source and shared TaskHub state through optional Git sync.")
store_app = typer.Typer(no_args_is_help=True, help=(
    "The content store's tree manifests: stored whole, or packed as differences (tree_blobs)."))
app.add_typer(tasks_app, name="tasks")
app.add_typer(workers_app, name="workers")
app.add_typer(continuations_app, name="continuations")
app.add_typer(artifacts_app, name="artifacts")
app.add_typer(records_app, name="records")
app.add_typer(notes_app, name="notes")
app.add_typer(library_app, name="library")
app.add_typer(wiki_app, name="wiki")
app.add_typer(talk_app, name="talk")
app.add_typer(run_app, name="run")
app.add_typer(backend_app, name="backend")
app.add_typer(repository_app, name="repository")
app.add_typer(sync_app, name="sync")
app.add_typer(store_app, name="store")
library_edit_app = typer.Typer(no_args_is_help=True, help=(
    "Operator edits of the Library from outside the task pipeline: a change set against a base commit, "
    "checked against the head and published through the Integrator's door (docs/library-edits.md)."))
library_app.add_typer(library_edit_app, name="edit")


@dataclass
class Settings:
    root: Path
    url: str | None = None


@app.callback()
def main(
    ctx: typer.Context,
    project: Annotated[Path, typer.Option("--project", "-p", help="Project directory.")] = Path("."),
    url: Annotated[
        str | None, typer.Option(help="Connect to an already running loopback service.")
    ] = None,
):
    try:
        ctx.obj = Settings(project.resolve(), loopback_url(url) if url else None)
    except ValueError as error:
        raise typer.BadParameter(str(error), param_hint="--url") from error


def _service_logging() -> None:
    """Timestamp framework diagnostics in UTC so they line up with events and receipts."""
    package = logging.getLogger("formal_geyser")
    if any(getattr(handler, "_taskhub_service", False) for handler in package.handlers):
        return
    handler = logging.StreamHandler()
    formatter = logging.Formatter("%(asctime)s.%(msecs)03dZ %(levelname)s %(name)s: %(message)s",
                                  "%Y-%m-%dT%H:%M:%S")
    formatter.converter = time.gmtime
    handler.setFormatter(formatter)
    handler._taskhub_service = True  # type: ignore[attr-defined]
    package.addHandler(handler)
    package.setLevel(logging.INFO)
    package.propagate = False


def _emit(value: Any) -> None:
    typer.echo(json.dumps(value, indent=2, ensure_ascii=False, allow_nan=False, default=str))


def _perform(function):
    try:
        return function()
    except (HubError, OSError, ValueError, RuntimeError, httpx.HTTPError) as error:
        detail = error.as_dict() if isinstance(error, HubError) else {
            "code": "operator_error", "message": str(error)
        }
        typer.echo(json.dumps({"error": detail}, ensure_ascii=False), err=True)
        raise typer.Exit(1) from error


def _request(settings: Settings, method: str, path: str, **kwargs):
    assert settings.url is not None
    with httpx.Client(
        base_url=settings.url,
        timeout=30,
        trust_env=False,
        follow_redirects=False,
        headers=bearer(settings.root, "taskhub"),
    ) as client:
        response = client.request(method, path, **kwargs)
    if response.is_error:
        try:
            detail = response.json()
        except ValueError:
            detail = {"message": response.text[:2000]}
        raise HubError("api_error", json.dumps(detail, ensure_ascii=False), response.status_code)
    return response.json()


async def _local(settings: Settings, function):
    from .hub import Hub

    # Check the project before creating a lock directory in an unrelated location.
    config = load_config(settings.root)
    with ProjectOwner(settings.root):
        hub = Hub(settings.root, config=config)
        try:
            return await function(hub)
        finally:
            await hub.close()


def _query(ctx: typer.Context, method: str, api_path: str, *args, **kwargs):
    settings: Settings = ctx.obj
    if settings.url:
        return _request(settings, "GET", api_path, params={k: v for k, v in kwargs.items() if v is not None})

    async def read(hub):
        return await getattr(hub, method)(*args, **kwargs)

    return asyncio.run(_local(settings, read))


async def _drive(hub, run_id: str):
    from .git_sync import GitSyncService
    from .runtime import WorkerRunner

    service = GitSyncService(hub)
    sync_task = asyncio.create_task(service.run()) if hub.config.sync.enabled else None
    try:
        result = await WorkerRunner(hub).run_until_idle(run_id)
    finally:
        service.stop()
        if sync_task is not None:
            sync_task.cancel()
            await asyncio.gather(sync_task, return_exceptions=True)
    if hub.config.sync.enabled:
        result["git_sync"] = await service.once()
    return result


def _command(
    ctx: typer.Context,
    name: str,
    payload: dict[str, Any],
    *,
    key: str | None = None,
    drive: bool = False,
):
    settings: Settings = ctx.obj
    command = Command(name=name, key=key or str(uuid4()), payload=payload)
    if settings.url:
        result = _request(
            settings, "POST", "/v1/commands", json=command.model_dump(mode="json")
        )
        if drive:
            run_id = result.get("run_id") or result.get("id", payload.get("run_id"))
            driver = _request(settings, "POST", f"/v1/runs/{run_id}/drive")
            return {"run": result, "driver": driver}
        return result

    async def execute(hub):
        result = await hub.execute(command, Actor(role=Role.OPERATOR))
        if drive:
            run_id = result.get("run_id") or result.get("id", payload.get("run_id"))
            return {"run": result, "driver": await _drive(hub, run_id)}
        return result

    return asyncio.run(_local(settings, execute))


ADOPT_BUILD_HELP = ("A Lake project already built from the same sources with the same toolchain and libraries: "
                    "the modules of the initial Library that it compiled from the same source are taken from "
                    "its .lake/build. Kernel replay is deferred by default. May be given several times.")


@app.command()
def init(
    ctx: typer.Context,
    directory: Annotated[Path | None, typer.Argument(help="Defaults to --project.")] = None,
    name: str = "FormalGeyser",
    domain: str = "general",
    repository: Annotated[
        bool, typer.Option(help="Enable managed Git review publication; then run repository initialize.")
    ] = False,
    github_sync: Annotated[str | None, typer.Option(
        "--github-sync", help="Enable optional Git sync to OWNER/REPO or an absolute local bare remote.")
    ] = None,
    codex_home: Annotated[Path | None, typer.Option(help="Isolated Codex home; defaults to the selected domain's home when supplied.")] = None,
    from_library: Annotated[Path | None, typer.Option(
        "--from-library", help="Import existing Lean/Markdown source as the initial Library of a Lean instance.")
    ] = None,
    codex_executable: Annotated[str | None, typer.Option(
        "--codex-executable", help="Existing supported native Codex binary for a new Lean instance; no installation.")
    ] = None,
    lean_lock: Annotated[Path | None, typer.Option(
        "--lean-lock", help="A lean-environment.lock.json naming the Lean/Mathlib baseline and any pinned packages "
                            "of a new Lean instance; by default the one in --from-library, else the default baseline.")
    ] = None,
    adopt_build: Annotated[list[Path] | None, typer.Option(
        "--adopt-build", help=ADOPT_BUILD_HELP)
    ] = None,
    seed_replay: Annotated[bool | None, typer.Option(
        "--seed-replay/--no-seed-replay", help="Replay the initial Library through the kernel. "
        "Defaults to on for a source build and off with --adopt-build.")
    ] = None,
):
    """Create an instance; Lean instances also prepare their pinned shared dependencies."""
    def create():
        root = (directory or ctx.obj.root).resolve()
        load_plugin(domain)
        if (from_library is not None or lean_lock is not None or adopt_build) and domain != "lean":
            raise ValueError("--from-library, --lean-lock and --adopt-build require --domain lean")
        if seed_replay is not None and domain != "lean":
            raise ValueError("--seed-replay and --no-seed-replay require --domain lean")
        adopt: list[Path] = []
        if domain == "lean":
            # Before anything is created: an unusable lock leaves no half-made instance behind.
            from formal_geyser.bootstrap import seed_lock
            from formal_geyser.lake_adopt import check_projects

            seed_lock(from_library.expanduser().resolve() if from_library is not None else None,
                      lean_lock.expanduser().resolve() if lean_lock is not None else None)
            adopt = check_projects(adopt_build or [])
        codex_config = CodexConfig(home=str(codex_home) if codex_home is not None else None)
        if domain == "lean":
            from formal_geyser.bootstrap_codex import select_bootstrap_codex

            executable, version = select_bootstrap_codex(codex_executable)
            codex_config = codex_config.model_copy(update={"executable": executable, "version": version})
        elif codex_executable is not None:
            raise ValueError("--codex-executable on init requires --domain lean")
        config = ProjectConfig(name=name, domain=domain,
            repository=RepositoryConfig(enabled=domain == "lean" or repository or github_sync is not None),
            sync=GitSyncConfig(enabled=github_sync is not None, remote=github_sync),
            codex=codex_config)
        if seed_replay is not None:
            if adopt:
                config.lean_service.replay_adopted = seed_replay
            else:
                config.lean_service.replay_initial = seed_replay
        target = initialize(root, config)
        result: dict[str, Any] = {"project": str(target), "domain": domain}
        if domain == "lean":
            from formal_geyser.bootstrap import prepare_project

            async def prepare(hub):
                return await prepare_project(hub, from_library=from_library, lean_lock=lean_lock, adopt=adopt,
                    progress=lambda message: typer.echo(message, err=True))
            try:
                result["initialization"] = asyncio.run(_local(Settings(root), prepare))
            except (HubError, OSError, ValueError, RuntimeError) as error:
                raise ValueError(f"Initialization is not ready: {error}. "
                                 f'Retry with taskctl --project "{root}" prepare; no workers were started.') from error
        elif repository or github_sync is not None:
            result["repository"] = {
                "enabled": True, "initialized": False,
                "next_action": "Run taskctl --project <project> repository initialize.",
            }
        return result

    _emit(_perform(create))


def _content_store(ctx: typer.Context):
    """The project's content store, opened on its directory: these commands take no project lock
    and may run beside the service."""
    from .storage import BlobStore

    root = ctx.obj.root / ".task-based" / "objects" / "sha256"
    if not root.is_dir():
        raise ValueError(f"No content store at {root}")
    return BlobStore(root)


def _store_progress(counts: dict[str, int]) -> None:
    typer.echo(json.dumps(counts, ensure_ascii=False), err=True)


@store_app.command("status")
def store_status(ctx: typer.Context):
    """Whether the store packs the manifests it writes, and what it holds in each form. Reads
    only; it stats every blob of the store."""
    _emit(_perform(lambda: _content_store(ctx).packing_status()))


@store_app.command("packing")
def store_packing(
    ctx: typer.Context,
    state: Annotated[str, typer.Argument(help="on or off.")],
):
    """Turn the packing of newly written manifests on or off. Turn it on only when every process
    that reads the store runs code that reads packed manifests: the service, its bookkeeping
    processes and the Lean service, all started from this code. Takes effect at once, without a
    restart."""
    from . import tree_blobs

    def change():
        if state not in ("on", "off"):
            raise ValueError("State must be on or off")
        store = _content_store(ctx)
        tree_blobs.set_packing(store.root, state == "on")
        return {"packing": tree_blobs.packing(store.root)}

    _emit(_perform(change))


@store_app.command("pack")
def store_pack(
    ctx: typer.Context,
    limit: Annotated[int | None, typer.Option(min=1, help="Stop after this many manifests.")] = None,
    seconds: Annotated[float | None, typer.Option(min=1, help="Stop after this many seconds.")] = None,
):
    """Pack the manifests that are stored whole, the oldest first; a later run goes on where this
    one stopped. Each plain file is removed only after its packed file was read back. The same
    condition as for `store packing on`."""
    _emit(_perform(lambda: _content_store(ctx).pack_stored(limit=limit, seconds=seconds, report=_store_progress)))


@store_app.command("unpack")
def store_unpack(
    ctx: typer.Context,
    limit: Annotated[int | None, typer.Option(min=1, help="Stop after this many manifests.")] = None,
    seconds: Annotated[float | None, typer.Option(min=1, help="Stop after this many seconds.")] = None,
):
    """Store the packed manifests whole again, for a return to code that does not read them.
    Refused while packing is on. Needs the manifests' full bytes of free space (`store status`)."""
    _emit(_perform(lambda: _content_store(ctx).unpack_stored(limit=limit, seconds=seconds, report=_store_progress)))


@app.command("export-core")
def export_core_command(
    ctx: typer.Context,
    destination: Annotated[Path, typer.Argument(help="A new directory outside the project.")],
):
    """Write this instance's core (open tasks, the current Library, drafts, DAGs, literature) for
    import-core; reads only, and may run while the service serves."""
    from .core_transfer import export_core

    _emit(_perform(lambda: export_core(ctx.obj.root, destination)))


@app.command("vendor-package")
def vendor_package_command(
    checkout: Annotated[Path, typer.Argument(help="A local checkout of the other library, at the commit to keep.")],
    library: Annotated[Path, typer.Argument(help="The directory of the Library's sources, as --from-library names it.")],
    name: Annotated[str, typer.Option(help="The package's name, which names its directory under external/.")],
    repository: Annotated[str, typer.Option(help="Where the checkout comes from: https://github.com/OWNER/NAME.")],
    root: Annotated[list[str], typer.Option(help="A module the Library may import; repeat the option for more.")],
    source_directory: Annotated[str, typer.Option(help="Where the package's modules start in its repository.")] = "",
    lean_options: Annotated[str | None, typer.Option(
        help="The Lean options the package is compiled with, as a JSON object; by default those of its "
             "lakefile.toml.")] = None,
):
    """Copy the import closure of the root modules from a local checkout into LIBRARY/external/NAME,
    unchanged, and print the package's entry for the Library's lean-environment.lock.json. Fetches
    nothing; the instance initialized from LIBRARY then needs no repository but Mathlib's."""
    from ..bootstrap import vendor_package

    def copy():
        options = json.loads(lean_options) if lean_options is not None else None
        return vendor_package(checkout, library, name=name, repository=repository, roots=list(root),
                              source_directory=source_directory, options=options).document()
    _emit(_perform(copy))


@app.command("import-core")
def import_core_command(
    ctx: typer.Context,
    bundle: Annotated[Path, typer.Argument(help="A directory export-core wrote.")],
    migrated: Annotated[bool, typer.Option(
        "--migrated", help="The instance was initialized from a Library the operator made of the bundle's "
                           "(another Lean/Mathlib baseline, or any other revision): it is taken as it is, "
                           "and nothing is compared with the bundle's.")
    ] = False,
):
    """Seed this fresh instance with another's core, with the service stopped. Initialize it first
    from the bundle's library/ (init --domain lean --from-library BUNDLE/library); no run starts."""
    def run():
        if ctx.obj.url:
            raise ValueError("Import locally while the service is stopped; --url is not supported")
        from .core_transfer import import_core

        return asyncio.run(_local(ctx.obj, lambda hub: import_core(hub, bundle, migrated=migrated)))
    _emit(_perform(run))


@app.command("keep-worker-numbers")
def keep_worker_numbers_command(
    ctx: typer.Context,
    bundle: Annotated[Path, typer.Argument(help="The bundle this instance was seeded from.")],
):
    """For a seeded instance whose carried tasks did not keep their numbers, with the service
    stopped: each carried task that had a worker keeps its number X for its first executor,
    Worker X, and the workers are renumbered to match."""
    def run():
        if ctx.obj.url:
            raise ValueError("Renumber locally while the service is stopped; --url is not supported")
        from .core_transfer import keep_carried_worker_numbers

        return asyncio.run(_local(ctx.obj, lambda hub: keep_carried_worker_numbers(hub, bundle)))
    _emit(_perform(run))


@app.command("prepare")
def prepare_instance(
    ctx: typer.Context,
    from_library: Annotated[Path | None, typer.Option(
        "--from-library", help="Initial source directory, only before the baseline is frozen.")
    ] = None,
    lean_lock: Annotated[Path | None, typer.Option(
        "--lean-lock", help="The Lean environment lock, only before the initial Library is frozen.")
    ] = None,
    adopt_build: Annotated[list[Path] | None, typer.Option(
        "--adopt-build", help=ADOPT_BUILD_HELP)
    ] = None,
):
    """Finish or verify pinned Lean initialization while the local service is stopped."""
    def prepare():
        if ctx.obj.url:
            raise ValueError("Prepare locally while the service is stopped; --url is not supported")
        from formal_geyser.bootstrap import prepare_project

        async def run(hub):
            return await prepare_project(hub, from_library=from_library, lean_lock=lean_lock,
                adopt=adopt_build or [], progress=lambda message: typer.echo(message, err=True))
        return asyncio.run(_local(ctx.obj, run))
    _emit(_perform(prepare))


@app.command("replay-initial")
def replay_initial_library(ctx: typer.Context):
    """Replay the initial Library of an instance whose initial check deferred kernel replay.

    One official check in the instance's Lean service; it may run while the instance works."""
    def replay():
        if ctx.obj.url:
            raise ValueError("Replay from the machine of the instance; --url is not supported")
        from formal_geyser.bootstrap import replay_initial

        return asyncio.run(replay_initial(ctx.obj.root.resolve()))
    _emit(_perform(replay))


def _save_config(root: Path, config: ProjectConfig) -> None:
    atomic_write(root / "project.toml", tomli_w.dumps(config.model_dump(exclude_none=True)).encode("utf-8"),
                 prefix=".project-")


@sync_app.command("configure")
def sync_configure(
    ctx: typer.Context,
    remote: str,
    poll_seconds: float = 15.0,
    credential_helper: str | None = None,
):
    """Configure while the local service is stopped; contact no remote and start no run."""
    def configure():
        settings: Settings = ctx.obj
        if settings.url:
            raise ValueError("Stop the service and configure this local project without --url")
        config = load_config(settings.root)
        sync = GitSyncConfig(enabled=True, remote=remote,
                             poll_seconds=poll_seconds, credential_helper=credential_helper)
        values = config.model_dump()
        values["sync"] = sync.model_dump()
        values["repository"]["enabled"] = True
        updated = ProjectConfig.model_validate(values)
        with ProjectOwner(settings.root):
            _save_config(settings.root, updated)
        return {"configured": True, "sync": sync.model_dump(),
                "next_action": "Initialize the managed repository if necessary, then start taskctl serve or sync watch."}
    _emit(_perform(configure))


@sync_app.command("disable")
def sync_disable(ctx: typer.Context):
    """Disable automatic synchronization in a stopped project's configuration."""
    def disable():
        settings: Settings = ctx.obj
        if settings.url:
            raise ValueError("Stop the service and disable synchronization without --url")
        config = load_config(settings.root)
        values = config.model_dump()
        values["sync"]["enabled"] = False
        updated = ProjectConfig.model_validate(values)
        with ProjectOwner(settings.root):
            _save_config(settings.root, updated)
        return {"enabled": False, "history_preserved": True}
    _emit(_perform(disable))


@sync_app.command("status")
def sync_status(ctx: typer.Context):
    def inspect():
        settings: Settings = ctx.obj
        if settings.url:
            return _request(settings, "GET", "/v1/sync")
        from .git_sync import GitSyncService

        return asyncio.run(_local(settings, lambda hub: GitSyncService(hub).status()))
    _emit(_perform(inspect))


@sync_app.command("adopt")
def sync_adopt(ctx: typer.Context, commit: str):
    """Before the first synchronization of a stopped project, continue the remote branch's history
    from its present head COMMIT (its full id); the next synchronization publishes onto it."""
    def adopt():
        settings: Settings = ctx.obj
        if settings.url:
            raise ValueError("Stop the service and adopt the remote head without --url")
        from .git_sync import GitSyncService

        return asyncio.run(_local(settings, lambda hub: GitSyncService(hub).adopt(commit)))
    _emit(_perform(adopt))


@sync_app.command("once")
def sync_once(ctx: typer.Context):
    """Publish reviewed source and public state without starting models or compilers."""
    def synchronize():
        settings: Settings = ctx.obj
        if settings.url:
            return _request(settings, "POST", "/v1/sync", timeout=600)
        from .git_sync import GitSyncService

        return asyncio.run(_local(settings, lambda hub: GitSyncService(hub).once()))
    result = _perform(synchronize)
    _emit(result)
    if result.get("state") == "error":
        raise typer.Exit(1)


@sync_app.command("watch")
def sync_watch(ctx: typer.Context):
    """Own the local project and continuously sync; serve already includes this loop."""
    def watch():
        settings: Settings = ctx.obj
        if settings.url:
            raise ValueError("The configured service already runs its synchronization loop")
        from .git_sync import GitSyncService

        async def follow(hub):
            if not hub.config.sync.enabled:
                raise ValueError("Enable synchronization before starting the watch loop")
            await GitSyncService(hub).run()
        asyncio.run(_local(settings, follow))
    _perform(watch)


@repository_app.command("initialize")
def repository_initialize(
    ctx: typer.Context,
    snapshot: Annotated[
        str | None, typer.Option(help="Existing immutable workspace snapshot SHA; omit for an empty tree.")
    ] = None,
    key: Annotated[str | None, typer.Option(help="Idempotency key for initialization.")] = None,
):
    """Initialize the configured managed repository without starting model work."""
    _emit(_perform(lambda: _command(
        ctx, "repository.initialize", {"snapshot": snapshot} if snapshot is not None else {}, key=key)))


@repository_app.command("status")
def repository_status(ctx: typer.Context):
    """Read managed repository state and publication history."""
    _emit(_perform(lambda: _query(ctx, "repository_status", "/v1/repository")))


@app.command()
def dashboard(ctx: typer.Context, port: Annotated[int, typer.Option(min=1, max=65535)] = 8765):
    """Print the link that signs a browser in to this project's dashboard. It holds the
    project's operator token: open it only in your own browser."""
    token = operator_token(ctx.obj.root, "taskhub")
    if token is None:
        typer.echo(json.dumps({"error": {"code": "operator_error", "message": (
            "The service has no operator token yet; start it with taskctl serve")}}), err=True)
        raise typer.Exit(1)
    typer.echo((ctx.obj.url or f"http://127.0.0.1:{port}") + "/login?token=" + token)


@app.command()
def doctor(ctx: typer.Context):
    """Check configuration, plugin loading, and Codex version without model inference."""
    def inspect():
        root = ctx.obj.root
        checks: dict[str, Any] = {"project": str(root)}
        try:
            config = load_config(root)
            checks["configuration"] = {"ok": True, "domain": config.domain,
                                       "codex_home": config.codex.home,
                                       "sqlite_home": config.codex.home}
        except (OSError, ValueError) as error:
            checks["configuration"] = {"ok": False, "message": str(error)}
            config = ProjectConfig(codex=CodexConfig())
        try:
            load_plugin(config.domain)
            checks["plugin"] = {"ok": True, "domain": config.domain}
        except (OSError, ValueError) as error:
            checks["plugin"] = {"ok": False, "message": str(error)}
        executable = config.codex.executable
        candidate = Path(executable).expanduser()
        if not candidate.is_absolute() and ("/" in executable or "\\" in executable):
            candidate = root / candidate
        from .runtime import resolve_codex_executable

        try:
            resolved = resolve_codex_executable(
                str(candidate) if candidate.is_file() else executable
            )
        except OSError as error:
            checks["codex"] = {"ok": False, "message": str(error)}
        else:
            try:
                result = subprocess.run(
                    [resolved, "--version"],
                    capture_output=True,
                    text=True,
                    timeout=10,
                    cwd=root if root.exists() else None,
                    check=False,
                )
                reported = (result.stdout + result.stderr).strip()
                match = re.search(r"(?<!\d)(\d+\.\d+\.\d+)(?!\d)", reported)
                checks["codex"] = {
                    "ok": result.returncode == 0 and match is not None
                    and match.group(1) == config.codex.version,
                    "executable": resolved,
                    "expected_version": config.codex.version,
                    "reported": reported[:2000],
                }
            except (OSError, subprocess.SubprocessError) as error:
                checks["codex"] = {"ok": False, "message": str(error)}
        from .native_permissions import INTEROP, wsl_interop

        try:
            checks["process_ownership"] = {"ok": True, "cgroup": str(cgroups.root())}
        except OSError as error:
            checks["process_ownership"] = {"ok": False, "message": str(error)}
        checks["sandbox"] = {"ok": False, "message": INTEROP} if wsl_interop() else {"ok": True}
        checks["ok"] = all(
            value.get("ok", True) for value in checks.values() if isinstance(value, dict)
        )
        return checks

    result = _perform(inspect)
    _emit(result)
    if not result["ok"]:
        raise typer.Exit(1)


@app.command()
def serve(
    ctx: typer.Context,
    host: str = "127.0.0.1",
    port: Annotated[int, typer.Option(min=1, max=65535)] = 8765,
    resume: Annotated[bool, typer.Option(
        "--resume/--no-resume", help="Resume runs that were driven before the service stopped.")] = True,
):
    """Serve the local API. Runs that were being driven resume; new runs start only when driven."""
    def start():
        allocator.limit_arenas()  # Before any thread starts: each would take an arena of its own.
        _service_logging()
        bind_host = "127.0.0.1" if host == "localhost" else host
        if not is_loopback(bind_host):
            raise ValueError("The operator service must bind a loopback IP address")
        loaded = load_config(ctx.obj.root)
        cgroups.root()  # Workers' process trees need it: a system without one fails at once.
        raise_open_files_limit()  # Every worker's process holds pipes.
        # The coordination thread runs many short SQLite statements, each releasing the interpreter
        # lock; taking it back can wait a whole switch interval while another thread runs Python
        # (the agents' tool work). At the default 5 ms, a short admission pass can take many times
        # as long on a busy service; a shorter interval lets it take the lock back sooner.
        sys.setswitchinterval(float(os.environ.get("TASKHUB_SWITCH_INTERVAL", SWITCH_INTERVAL)))
        config = uvicorn.Config(
            create_app(ctx.obj.root, resume_runs=resume, stall_watchdog=True, environment_holds=True,
                       release_memory=True),
            host=bind_host,
            port=port,
            workers=1,
            reload=False,
            loop="asyncio",
            access_log=False,
        )
        server = uvicorn.Server(config)
        # Workspace snapshots run in these processes, outside TaskHub's interpreter lock.
        offload.configure(loaded.coordination.bookkeeping_processes)
        try:
            asyncio.run(server.serve())
        finally:
            offload.shutdown()

    _perform(start)


@tasks_app.command("list")
def tasks_list(ctx: typer.Context):
    _emit(_perform(lambda: _query(ctx, "list_tasks", "/v1/tasks")))


@tasks_app.command("show")
def tasks_show(
    ctx: typer.Context,
    task_id: str,
    revision: Annotated[int | None, typer.Option(min=1, help="An exact historical revision.")] = None,
):
    options = {"revision": revision} if revision is not None else {}
    _emit(_perform(lambda: _query(ctx, "task", f"/v1/tasks/{task_id}", task_id, **options)))


@tasks_app.command("publish")
def tasks_publish(
    ctx: typer.Context,
    contract_file: Annotated[Path, typer.Argument(exists=True, dir_okay=False, readable=True)],
    key: str | None = None,
):
    """Publish a task contract from a JSON file."""
    def publish():
        contract = TaskContract.model_validate_json(contract_file.read_text(encoding="utf-8-sig"))
        domain = load_config(ctx.obj.root).domain
        if contract.domain != domain:
            raise ValueError(f"Task domain {contract.domain!r} does not match project domain {domain!r}")
        load_plugin(domain).validate_contract(contract)
        return _command(ctx, "task.publish", {
            "contract": contract.model_dump(mode="json", exclude_unset=True)}, key=key)

    _emit(_perform(publish))


@workers_app.command("list")
def workers_list(ctx: typer.Context):
    _emit(_perform(lambda: _query(ctx, "list_workers", "/v1/workers")))


@workers_app.command("show")
def workers_show(ctx: typer.Context, worker_id: str):
    _emit(_perform(lambda: _query(ctx, "worker", f"/v1/workers/{worker_id}", worker_id)))


@workers_app.command("subscriptions")
def workers_subscriptions(ctx: typer.Context, worker_id: str):
    """Inspect the tasks and bounded coordination state subscribed to by a worker."""
    _emit(_perform(lambda: _query(
        ctx, "subscriptions", f"/v1/workers/{worker_id}/subscriptions", worker_id)))


@workers_app.command("pause")
def workers_pause(ctx: typer.Context, worker_id: str, run_id: Annotated[str | None, typer.Option()] = None):
    """Pause one worker or reviewer; its running turn is interrupted, others continue."""
    _emit(_perform(lambda: _command(ctx, "worker.pause", {"worker_id": worker_id, "run_id": run_id})))


@workers_app.command("pause-after-turn")
def workers_pause_after_turn(ctx: typer.Context, worker_id: str,
                             run_id: Annotated[str | None, typer.Option()] = None):
    """Pause one worker or reviewer once its running turn ends on its own; others continue."""
    _emit(_perform(lambda: _command(ctx, "worker.pause_after_turn", {"worker_id": worker_id, "run_id": run_id})))


@workers_app.command("resume")
def workers_resume(ctx: typer.Context, worker_id: str, run_id: Annotated[str | None, typer.Option()] = None):
    """Resume one worker or reviewer; in a paused run it continues only its own current work."""
    _emit(_perform(lambda: _command(ctx, "worker.resume", {"worker_id": worker_id, "run_id": run_id}, drive=True)))


@workers_app.command("rotation")
def workers_rotation(
    ctx: typer.Context,
    worker_id: str,
    mode: Annotated[str, typer.Argument(help="conservative, aggressive, or project to follow the project mode")],
):
    """Choose when this worker's conversation is replaced by a new one that continues its task."""
    _emit(_perform(lambda: _command(ctx, "worker.set_rotation_mode", {
        "worker_id": worker_id, "mode": None if mode == "project" else mode})))


@workers_app.command("recover")
def workers_recover(
    ctx: typer.Context,
    worker_id: str,
    reason: Annotated[str, typer.Option(help="Evidence that the previous owned processes stopped.")],
    confirm_stopped: Annotated[
        bool,
        typer.Option(
            "--confirm-stopped",
            help="Confirm that you checked the old owned process tree and it is stopped.",
        ),
    ] = False,
):
    """Recover a crash-held worker only after its old owned processes have stopped."""
    if not confirm_stopped:
        raise typer.BadParameter(
            "Check that the old owned processes have stopped, then pass --confirm-stopped",
            param_hint="--confirm-stopped",
        )
    if not reason.strip():
        raise typer.BadParameter("A nonblank recovery reason is required", param_hint="--reason")
    _emit(_perform(lambda: _command(ctx, "worker.recover", {
        "worker_id": worker_id,
        "process_confirmed_stopped": True,
        "reason": reason,
    })))


@continuations_app.command("list")
def continuations_list(ctx: typer.Context):
    _emit(_perform(lambda: _query(ctx, "list_continuations", "/v1/continuations")))


@artifacts_app.command("list")
def artifacts_list(ctx: typer.Context, kind: str | None = None):
    """List mathematical artifacts, including accepted and withdrawn archives."""
    def records():
        records = _query(ctx, "list_math_artifacts", "/v1/mathematical-artifacts")
        return [record for record in records if kind is None or record["kind"] == kind]
    _emit(_perform(records))


@artifacts_app.command("show")
def artifacts_show(ctx: typer.Context, artifact_id: str):
    _emit(_perform(lambda: _query(ctx, "native_record", f"/v1/records/{artifact_id}",
                                  artifact_id, Actor(role=Role.OPERATOR))))


@records_app.command("list")
def records_list(ctx: typer.Context, kind: str | None = None):
    """List all stored records, including historical administrative/software records."""
    _emit(_perform(lambda: _query(ctx, "list_artifacts", "/v1/records", kind=kind)))


@records_app.command("show")
def records_show(ctx: typer.Context, record_id: str):
    _emit(_perform(lambda: _query(ctx, "native_record", f"/v1/records/{record_id}",
                                  record_id, Actor(role=Role.OPERATOR))))


@notes_app.command("list")
def notes_list(ctx: typer.Context, kind: str | None = None):
    _emit(_perform(lambda: _query(ctx, "list_notes", "/v1/notes", kind=kind)))


@notes_app.command("show")
def notes_show(ctx: typer.Context, record_id: str):
    _emit(_perform(lambda: _query(ctx, "native_record", f"/v1/notes/{record_id}",
                                  record_id, Actor(role=Role.OPERATOR))))


@library_app.command("show")
def library_show(ctx: typer.Context):
    _emit(_perform(lambda: _query(ctx, "library_status", "/v1/library")))


@wiki_app.command("show")
def wiki_show(ctx: typer.Context):
    """Show public knowledge files and their pinned public Library commit."""
    def view():
        status = _query(ctx, "library_status", "/v1/library")
        return {key: value for key, value in status.items() if key != "files"}
    _emit(_perform(view))


# Library edits that have not settled: their check or their publication runs.
EDIT_UNSETTLED = frozenset({"checking", "publishing"})
EDIT_POLL_SECONDS = 2.0
EDIT_WAIT_HELP = ("Through --url: poll up to this many seconds until the edit's check or publication "
                  "settles. Without --url this command does the work itself and returns when it is done.")


def _library_edit(ctx: typer.Context, name: str, payload: dict[str, Any], *, key: str | None = None,
                  wait: int = 0):
    """A library.edit command. Through --url the service does the edit's work and `wait` polls
    until it settles. Without it this process owns the project and does the work itself; a
    publication does not wait at the door then, since no Integrator runs to finish a batch bound
    to the head."""
    settings: Settings = ctx.obj
    if settings.url:
        result = _command(ctx, name, payload, key=key)
        deadline = time.monotonic() + wait
        while result.get("state") in EDIT_UNSETTLED and time.monotonic() < deadline:
            time.sleep(EDIT_POLL_SECONDS)
            result = _request(settings, "GET", "/v1/library/edits", params={"edit_id": result["id"]})
        return result
    command = Command(name=name, key=key or str(uuid4()), payload=payload)

    async def execute(hub):
        result = await hub.execute(command, Actor(role=Role.OPERATOR))
        if result.get("state") in EDIT_UNSETTLED:
            result = await hub.drive_library_edit(result["id"], wait_for_door=False)
        return result

    return asyncio.run(_local(settings, execute))


@library_edit_app.command("stage")
def library_edit_stage(
    ctx: typer.Context,
    base: Annotated[str, typer.Option(help="The full commit ID of the Library the edit was made against.")],
    summary: Annotated[str, typer.Option(help="Why the edit is made; its publication records it.")],
    source: Annotated[Path | None, typer.Option(
        help="A directory whose files are written at the same Library paths (.git, .lake, drafts/ and graphs/ "
             "at its top and the like are skipped).")] = None,
    delete: Annotated[list[str] | None, typer.Option(help="A Library path to delete; may be given several times.")] = None,
    deletions_file: Annotated[Path | None, typer.Option(help="A file naming one Library path to delete a line.")] = None,
    key: Annotated[str | None, typer.Option(help="Idempotency key.")] = None,
    wait: Annotated[int, typer.Option(min=0, help=EDIT_WAIT_HELP)] = 0,
):
    """Stage an edit: its source is read once and its check starts at once."""
    payload: dict[str, Any] = {"base_commit": base, "summary": summary}
    if source is not None:
        payload["source_dir"] = str(source.resolve())
    if delete:
        payload["deletions"] = delete
    if deletions_file is not None:
        payload["deletions_file"] = str(deletions_file.resolve())
    _emit(_perform(lambda: _library_edit(ctx, "library.edit.stage", payload, key=key, wait=wait)))


@library_edit_app.command("check")
def library_edit_check(ctx: typer.Context, edit_id: str,
                       key: Annotated[str | None, typer.Option(help="Idempotency key.")] = None,
                       wait: Annotated[int, typer.Option(min=0, help=EDIT_WAIT_HELP)] = 0):
    """Check a checked or refused edit again against the head of now."""
    _emit(_perform(lambda: _library_edit(ctx, "library.edit.check", {"edit_id": edit_id}, key=key, wait=wait)))


@library_edit_app.command("publish")
def library_edit_publish(
    ctx: typer.Context, edit_id: str,
    hold_minutes: Annotated[int | None, typer.Option(
        min=1, max=2880, help="How long the edit may hold the door before it records its intent (360 unless given).")
    ] = None,
    key: Annotated[str | None, typer.Option(help="Idempotency key.")] = None,
    wait: Annotated[int, typer.Option(min=0, help=EDIT_WAIT_HELP)] = 0,
):
    """Publish a checked edit at the next batch boundary: it holds the door until it is published
    or lets go."""
    payload: dict[str, Any] = {"edit_id": edit_id}
    if hold_minutes is not None:
        payload["hold_minutes"] = hold_minutes
    _emit(_perform(lambda: _library_edit(ctx, "library.edit.publish", payload, key=key, wait=wait)))


@library_edit_app.command("cancel")
def library_edit_cancel(ctx: typer.Context, edit_id: str,
                        reason: Annotated[str | None, typer.Option(help="Why; recorded with the edit.")] = None,
                        key: Annotated[str | None, typer.Option(help="Idempotency key.")] = None):
    """End an edit; one holding the door lets go, unless it is already moving the head."""
    payload: dict[str, Any] = {"edit_id": edit_id}
    if reason is not None:
        payload["reason"] = reason
    _emit(_perform(lambda: _command(ctx, "library.edit.cancel", payload, key=key)))


@library_edit_app.command("status")
def library_edit_status(ctx: typer.Context, edit_id: Annotated[str | None, typer.Argument()] = None):
    """One edit, or the door, the latest edits and their publications."""
    _emit(_perform(lambda: _query(ctx, "library_edit_status", "/v1/library/edits", edit_id=edit_id)))


@talk_app.command("list")
def talk_list(
    ctx: typer.Context, worker_id: Annotated[str, typer.Option(help="Conversation participant.")],
    after_id: str = "", limit: Annotated[int, typer.Option(min=1, max=100)] = 50,
    max_bytes: Annotated[int, typer.Option(min=512, max=65536)] = 8192,
):
    _emit(_perform(lambda: _query(ctx, "peer_conversations", "/v1/talk/conversations",
        Actor(role=Role.OPERATOR), worker_id=worker_id, after_id=after_id,
        limit=limit, max_bytes=max_bytes)))


@talk_app.command("history")
def talk_history(
    ctx: typer.Context, conversation_id: str,
    worker_id: Annotated[str, typer.Option(help="A participant in this conversation.")],
    after_sequence: Annotated[int, typer.Option(min=0)] = 0,
    offset: Annotated[int, typer.Option(min=0)] = 0,
    limit: Annotated[int, typer.Option(min=1, max=100)] = 50,
    max_bytes: Annotated[int, typer.Option(min=512, max=65536)] = 8192,
):
    _emit(_perform(lambda: _query(ctx, "peer_history",
        f"/v1/talk/conversations/{conversation_id}", conversation_id, Actor(role=Role.OPERATOR),
        worker_id=worker_id, after_sequence=after_sequence, offset=offset,
        limit=limit, max_bytes=max_bytes)))


@talk_app.command("inbox")
def talk_inbox(
    ctx: typer.Context, worker_id: Annotated[str, typer.Option(help="Recipient to inspect.")],
    limit: Annotated[int, typer.Option(min=1, max=100)] = 50,
    max_bytes: Annotated[int, typer.Option(min=512, max=65536)] = 8192,
):
    """Inspect unread text without acknowledging it or starting the recipient."""
    _emit(_perform(lambda: _query(ctx, "peer_unread", "/v1/talk/inbox",
        Actor(role=Role.OPERATOR), worker_id=worker_id, limit=limit, max_bytes=max_bytes)))


@artifacts_app.command("accept")
def artifacts_accept(
    ctx: typer.Context,
    artifact_id: str,
    policy: Annotated[str, typer.Option(help="Exact policy identifier.")],
    reason: Annotated[str, typer.Option(help="Operator review evidence.")],
):
    report = ValidationReport(
        verdict="accepted", policy=policy, details={"operator_review": reason},
        qualifications=[],
    )
    _emit(_perform(lambda: _command(ctx, "artifact.accept", {
        "artifact_id": artifact_id, **report.model_dump(mode="json")
    })))


@artifacts_app.command("withdraw")
def artifacts_withdraw(
    ctx: typer.Context,
    artifact_id: str,
    reason: Annotated[str, typer.Option(help="Reason retained with the withdrawal history.")],
):
    """Withdraw an artifact with an explicit reason, preserving its history."""
    if not reason.strip():
        raise typer.BadParameter("A nonblank withdrawal reason is required", param_hint="--reason")
    _emit(_perform(lambda: _command(ctx, "artifact.withdraw", {
        "artifact_id": artifact_id, "reason": reason,
    })))


@app.command()
def events(ctx: typer.Context, after: Annotated[int, typer.Option(min=0)] = 0):
    _emit(_perform(lambda: _query(ctx, "events", "/v1/events", after=after)))


@run_app.command("start")
def run_start(
    ctx: typer.Context,
    key: str | None = None,
):
    """Create and drive eligible work with task-local admission and user controls."""
    _emit(_perform(lambda: _command(ctx, "run.start", {}, key=key, drive=True)))


@run_app.command("pause")
def run_pause(ctx: typer.Context, run_id: str):
    """Pause everyone now; running turns are interrupted."""
    _emit(_perform(lambda: _command(ctx, "run.pause", {"run_id": run_id})))


@run_app.command("pause-after-turn")
def run_pause_after_turn(ctx: typer.Context, run_id: str):
    """Pause everyone once their running turns end on their own; nothing new starts."""
    _emit(_perform(lambda: _command(ctx, "run.pause_after_turn", {"run_id": run_id})))


@run_app.command("resume")
def run_resume(ctx: typer.Context, run_id: str):
    _emit(_perform(lambda: _command(ctx, "run.resume", {"run_id": run_id}, drive=True)))


@run_app.command("pause-group-after-turn")
def run_pause_group_after_turn(ctx: typer.Context, group: str,
                               run_id: Annotated[str | None, typer.Option()] = None):
    """Pause a group once its members' running turns end on their own; nothing new starts for
    them. GROUP is codex, codex.workers, codex.reviewers, claude or integrator (the Integrator
    alone, which no other group includes; it may be paused before it exists)."""
    _emit(_perform(lambda: _command(ctx, "group.pause_after_turn", {"group": group, "run_id": run_id})))


@run_app.command("resume-group")
def run_resume_group(ctx: typer.Context, group: str, run_id: Annotated[str | None, typer.Option()] = None):
    """Resume a group, also while everyone else is paused. GROUP is codex, codex.workers,
    codex.reviewers, claude or integrator."""
    _emit(_perform(lambda: _command(ctx, "group.resume", {"group": group, "run_id": run_id}, drive=True)))


@run_app.command("stop")
def run_stop(ctx: typer.Context, run_id: str):
    _emit(_perform(lambda: _command(ctx, "run.stop", {"run_id": run_id})))


@run_app.command("reconcile-usage")
def run_reconcile_usage(
    ctx: typer.Context,
    run_id: str,
    tokens_used: Annotated[
        int, typer.Option(min=0, help="Reconciled cumulative tokens for this run.")
    ],
    reason: Annotated[str, typer.Option(help="External usage reconciliation evidence.")],
    backend: Annotated[
        str, typer.Option(help="The account that spent the added tokens: codex or claude.")
    ] = "codex",
):
    """Record operator-reviewed usage; execution still requires an explicit resume."""
    if not reason.strip():
        raise typer.BadParameter("A nonblank reconciliation reason is required", param_hint="--reason")
    _emit(_perform(lambda: _command(ctx, "run.reconcile_usage", {
        "run_id": run_id, "tokens_used": tokens_used, "reason": reason, "backend": backend,
    })))


@app.command("cpu-profile")
def cpu_profile(
    ctx: typer.Context,
    seconds: Annotated[float, typer.Option(min=1, max=300, help="How long to sample.")] = 60.0,
):
    """Where the running service spends CPU, by thread and code (needs --url)."""
    def read():
        if not ctx.obj.url:
            raise ValueError("Profile the running service: pass --url")
        return _request(ctx.obj, "GET", "/v1/diagnostics/cpu", params={"seconds": seconds}, timeout=seconds + 60)
    _emit(_perform(read))


@backend_app.command("show")
def backend_show(ctx: typer.Context):
    """The backend for workers created next and the assignment plan, each backend's workers, live
    sessions, usage, and account hold, and the decision model."""
    _emit(_perform(lambda: _query(ctx, "backend_status", "/v1/runtime/backend")))


@backend_app.command("set")
def backend_set(
    ctx: typer.Context,
    backend: Annotated[str, typer.Argument(help="codex or claude")],
):
    """Use this backend for workers created from now on, where the assignment plan names none;
    existing workers keep theirs."""
    _emit(_perform(lambda: _command(ctx, "runtime.select_backend", {"backend": backend})))


@backend_app.command("rotation-summary")
def backend_rotation_summary(ctx: typer.Context):
    """Rotations by reason, mode and handoff outcome, and per mode the first-request uncached tokens
    and largest context of turns and conversations, and the credit units per turn and per review."""
    _emit(_perform(lambda: _query(ctx, "rotation_summary", "/v1/runtime/rotation")))


@backend_app.command("rotation-memory")
def backend_rotation_memory(ctx: typer.Context):
    """Whether new conversations after rotations kept the old ones' working memory."""
    _emit(_perform(lambda: _query(ctx, "rotation_memory_report", "/v1/runtime/rotation/memory")))


@backend_app.command("new-worker-rotation")
def backend_new_worker_rotation(
    ctx: typer.Context,
    mode: Annotated[str, typer.Argument(help="conservative, aggressive, or project to leave new workers to the "
                                             "assignment plan and the project mode")],
):
    """Choose the rotation mode every worker created from now on gets as its own, for all its turns."""
    _emit(_perform(lambda: _command(ctx, "runtime.set_new_worker_rotation", {
        "mode": None if mode == "project" else mode})))


@backend_app.command("rotation-context")
def backend_rotation_context(
    ctx: typer.Context,
    backend: Annotated[str, typer.Argument(help="codex or claude")],
    tokens: Annotated[str, typer.Argument(help="Context size in tokens (20000 to 1000000), or project to "
                                               "return to project.toml's size or the default")],
):
    """Choose the context size at which an aggressive worker's conversation on this backend is asked
    to rotate, from each conversation's next activation on."""
    if tokens != "project" and not (tokens.isascii() and tokens.isdigit()):
        raise typer.BadParameter("Expected a whole number of tokens, or project", param_hint="TOKENS")
    _emit(_perform(lambda: _command(ctx, "runtime.set_rotation_context", {
        "backend": backend, "tokens": None if tokens == "project" else int(tokens)})))


@backend_app.command("rotation")
def backend_rotation(
    ctx: typer.Context,
    mode: Annotated[str, typer.Argument(help="conservative (rotate after idle time) or aggressive "
                                             "(also when the context grows large)")],
):
    """Choose when conversations are replaced by new ones that continue the same task, from now on."""
    _emit(_perform(lambda: _command(ctx, "runtime.set_rotation_mode", {"mode": mode})))


@backend_app.command("usage-recording")
def backend_usage_recording(
    ctx: typer.Context,
    mode: Annotated[str, typer.Argument(help="live (each usage sample as it comes), turn (a turn's samples "
                                             "when it ends), off (none), or project for project.toml's")],
):
    """Choose how much of the agents' token usage TaskHub records, from their next samples on."""
    _emit(_perform(lambda: _command(ctx, "runtime.set_usage_recording", {"mode": None if mode == "project" else mode})))


@backend_app.command("team-mode")
def backend_team_mode(
    ctx: typer.Context,
    mode: Annotated[str, typer.Argument(help="single-worker (a task keeps its one worker), two-worker (a task "
                                             "may recruit one collaborator after its first turn), or project "
                                             "for project.toml's")],
):
    """Choose how many workers an ordinary task may have. Single-worker closes the recruitment
    decisions and collaborator places still open; tasks that already have two executors keep them."""
    _emit(_perform(lambda: _command(ctx, "runtime.set_team_mode", {"mode": None if mode == "project" else mode})))


@backend_app.command("review-scope")
def backend_review_scope(
    ctx: typer.Context,
    scope: Annotated[str, typer.Argument(help="all (every staged candidate gets a reviewer), definitions (only "
                                              "one that adds, changes or removes a definition or a statement), "
                                              "none (no candidate), or project for project.toml's")],
):
    """Choose which staged candidates get an independent reviewer, for those staged from now on.
    A candidate without one still needs its machine validation and the Integrator's batch."""
    _emit(_perform(lambda: _command(ctx, "runtime.set_review_scope", {"scope": None if scope == "project" else scope})))


@backend_app.command("waker-model")
def backend_waker_model(
    ctx: typer.Context,
    model: Annotated[str, typer.Argument(help="Model for wake decisions on the backend named")],
    effort: Annotated[str, typer.Option(help="low, medium, high, xhigh or max; on Codex also ultra")],
    backend: Annotated[str, typer.Option(help="codex or claude: the account this choice is for")] = "codex",
):
    """Use this model for the wake decisions started on that backend from now on. Which backend
    they run on is the Waker's own choice (role-backend)."""
    _emit(_perform(lambda: _command(ctx, "runtime.set_waker_model", {"model": model, "effort": effort,
                                                                     "backend": backend})))


@backend_app.command("decision-model")
def backend_decision_model(
    ctx: typer.Context,
    model: Annotated[str, typer.Argument(help="Model for assignment and recruitment decisions on the backend named")],
    effort: Annotated[str, typer.Option(help="low, medium, high, xhigh or max; on Codex also ultra")],
    backend: Annotated[str, typer.Option(help="codex or claude: the account this choice is for")] = "codex",
):
    """Use this cheap model for the assignment and recruitment decisions started on that backend
    from now on. Which backend they run on is the Dispatcher's own choice (role-backend)."""
    _emit(_perform(lambda: _command(ctx, "runtime.set_decision_model", {"model": model, "effort": effort,
                                                                        "backend": backend})))


@backend_app.command("role-backend")
def backend_role_backend(
    ctx: typer.Context,
    role: Annotated[str, typer.Argument(help="review, integrator, dispatcher or waker")],
    backend: Annotated[str, typer.Argument(help="codex or claude, or none for no choice (Codex)")],
):
    """Choose the backend a role runs on, once it has a model and effort there: new reviewers start
    on it and reviewers that exist stay where they are, the Dispatcher's and the Waker's next
    decisions run on it, and the Integrator moves between turns, or when its next batch begins
    if a turn of it runs."""
    _emit(_perform(lambda: _command(ctx, "runtime.set_role_backend", {
        "role": role, "backend": None if backend == "none" else backend})))


@backend_app.command("claude-key")
def backend_claude_key(
    ctx: typer.Context,
    profile: Annotated[str, typer.Argument(
        help="A Claude profile named in claude.api_key_profiles or claude.openai_profiles")],
    remove: Annotated[bool, typer.Option("--remove", help="Delete the profile's key instead")] = False,
    label: Annotated[str | None, typer.Option(
        "--label", help="The name the Claude tab shows for the key (default: when it was stored)")] = None,
):
    """Store the key a Claude key profile bills, read from standard input (typed without echo at a
    terminal), and use it; or delete the key it uses: a Claude Console API key for a profile in
    claude.api_key_profiles, an OpenAI API key for one in claude.openai_profiles. The key is also
    kept among the profile's keys, which the Claude tab lists and switches between (claude_keys).
    Claude Code reads a Console key file again within a minute and the OpenAI gateway reads its
    key file for every request, so running conversations change keys too; nothing restarts, and
    the key is never printed or sent to TaskHub. A limit the old key reached ends with the new
    one. Run it as the service's user."""
    import getpass

    from .claude_keys import save_key
    from .claude_profiles import api_key_file, key_provider

    def store() -> dict[str, Any]:
        config = load_config(ctx.obj.root).claude
        path = api_key_file(config, profile)
        if path is None:
            raise ValueError(f"{profile!r} is not named in claude.api_key_profiles or claude.openai_profiles "
                             "(or claude.home is unset)")
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        path.parent.chmod(0o700)
        if remove:
            path.unlink(missing_ok=True)
            return {"profile": profile, "key_file": str(path), "stored": False}
        kind = "OpenAI API key" if key_provider(config, profile) == "openai" else "Claude Console API key"
        text = getpass.getpass(kind + ": ") if sys.stdin.isatty() else sys.stdin.read()
        now = int(time.time() * 1000)
        name = label or "Stored " + datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        # Written whole in one step (mkstemp makes it 0600): Claude Code never reads half a key.
        kept = save_key(config, profile, text, name, use=True, now=now)
        return {"profile": profile, "key_file": str(path), "stored": True, "label": kept["label"]}
    _emit(_perform(store))


@run_app.command("list")
def run_list(ctx: typer.Context):
    _emit(_perform(lambda: _query(ctx, "list_runs", "/v1/runs")))


@run_app.command("show")
def run_show(ctx: typer.Context, run_id: str):
    _emit(_perform(lambda: _query(ctx, "run", f"/v1/runs/{run_id}", run_id)))


def _copy_tree(source: Path, target: Path) -> None:
    if source.is_symlink():
        raise ValueError(f"Cannot include a linked path in a backup: {source}")
    if source.is_dir():
        target.mkdir(exist_ok=False)
        for item in source.iterdir():
            _copy_tree(item, target / item.name)
    else:
        shutil.copy2(source, target)


@app.command()
def backup(
    ctx: typer.Context,
    destination: Annotated[Path, typer.Argument(help="A new backup directory.")],
):
    """Back up authoritative native files, the ledger, and private local project state."""
    def create():
        if ctx.obj.url:
            raise ValueError("Backups require local ownership; stop the service and omit --url")
        target = destination.resolve()

        async def copy(hub):
            if target.exists():
                raise FileExistsError(f"Backup destination already exists: {target}")
            native_roots = [hub.root / name for name in (
                "tasks", "notes", "staging", "artifacts", "submission-history", "library",
                "wiki", "literature", "correspondence", "drafts", "graphs")]
            if any(target.is_relative_to(path.resolve()) for path in [hub.state_dir, *native_roots]):
                raise ValueError("The backup destination may not be inside project state or native content")
            await hub.reconcile_peer_talk()
            target.mkdir(parents=True)
            shutil.copy2(hub.root / "project.toml", target / "project.toml")
            state = target / ".task-based"
            state.mkdir()
            database = hub.db.path
            await hub.db.backup(state / database.name)
            excluded = {database.name, database.name + "-wal", database.name + "-shm", "hub.lock"}
            for item in hub.state_dir.iterdir():
                if item.name not in excluded:
                    _copy_tree(item, state / item.name)
            for directory in native_roots:
                if directory.exists():
                    _copy_tree(directory, target / directory.name)
            return {"backup": str(target)}

        return asyncio.run(_local(ctx.obj, copy))

    _emit(_perform(create))
