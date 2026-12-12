"""Persistent Lake builds of frozen source, with instance-local shared caches.

Lake owns project dependency tracking. Registered external libraries are immutable
prebuilt inputs: their exact manifests partition both workspaces and artifact caches.
No dependency checkout or third-party build runs from a validation workspace.
"""
from __future__ import annotations

import asyncio
import functools
import hashlib
import json
import math
import os
import shutil
import stat
import tempfile
import time
import weakref
from contextlib import asynccontextmanager, contextmanager, nullcontext
from pathlib import Path
from typing import Iterator, Sequence

import portalocker

from . import offload
from .coordination.storage import collected_thread_call, digest
from .lake_cache import collect, drop_setup_files, lock_file
from .lake_cache import remove_tree as _remove_tree
from .lake_slot import (
    IR,
    LIB,
    SOURCE,
    Changes,
    InvalidBuildEntry,
    Inventory,
    SlotAccess,
    compiled,
    file_identity,
)
from .paths import module_name, module_path, relative_path, safe_child
from .process import process_environment
from .registry import EnvironmentUnavailable, RegistryError, file_sha256

METHOD = "lake-build"
RECIPE_VERSION = 2  # Bump only when build semantics or cache compatibility changes.
REPLAY_VERSION = 1  # Bump only when what a recorded kernel replay establishes changes.
OLEAN_PARTS = (".olean", ".olean.server", ".olean.private")
SLOT_POLL_SECONDS = 0.5  # While another process holds a slot under the limit.
# Lake prints a line for each module it builds and every message Lean reports, so a fresh build of a
# large Library prints far past the environment's output bound, which stops the process. A build's
# bound grows by this much for each Lean source it may compile, so only runaway output stops it.
BUILD_OUTPUT_PER_SOURCE = 4096


def build_output_limit(output_bytes: int, sources: dict[str, bytes]) -> int:
    """The output a build of `sources` may print before it is stopped (BUILD_OUTPUT_PER_SOURCE)."""
    return max(output_bytes, BUILD_OUTPUT_PER_SOURCE * sum(path.endswith(".lean") for path in sources))


def _replay_keys(build_directory: Path, sources: dict[str, bytes], modules: Sequence[str],
                 identity: str, receipt: dict | None = None, hashed: dict | None = None) -> dict[str, str]:
    """Replay keys for the requested modules and every project module they import, in import
    order: each module after the project modules it imports (_replay_groups relies on it).

    Replay re-checks a module's own declarations and trusts its imports as compiled,
    so a key names the module's compiled parts and, recursively, those of the project
    modules it imports. Registered libraries are integrity-checked apart.

    `receipt` is the slot's receipt as the checkpoint has just written it. A single-link part
    whose file has the identity recorded there takes its hash from the receipt; any other part
    is hashed, as every part is without a receipt, so the keys are the same either way. Hashing the
    parts of the whole closure for every validation would cost far more than the replay of the
    one module a validation usually replays.

    `hashed`, when given, takes an entry of the receipt's form for every single-link part this
    call hashed whose identity was the same before and after: a caller that hashes on its own,
    without a receipt, gives it back as `receipt` the next time and hashes no unchanged file twice.
    """
    from .mathematical_artifacts import module_imports

    project = {module_name(relative): body for relative, body in sources.items()}
    recorded = receipt or {}
    keys: dict[str, str] = {}

    def part_sha256(name: str, part: Path) -> str:
        entry, before = recorded.get(name), None
        if entry is not None or hashed is not None:
            info = part.stat()
            if info.st_nlink == 1:
                before = file_identity(info)
                if entry is not None and entry["identity"] == before:
                    return entry["sha256"]
        value = file_sha256(part)
        if hashed is not None and before is not None and file_identity(part.stat()) == before:
            hashed[name] = {"sha256": value, "identity": before}
        return value

    def key(module: str, chain: tuple[str, ...] = ()) -> str:
        if module in keys:
            return keys[module]
        if module in chain:
            raise RegistryError("Project modules import each other cyclically: " + module)
        value = hashlib.sha256(json.dumps([REPLAY_VERSION, identity, module]).encode())
        stem = module_path(module)[:-5]  # The receipt names a file by its path below the build directory.
        for suffix in OLEAN_PARTS:
            part = build_directory / (stem + suffix)
            value.update(suffix.encode() + (part_sha256(stem + suffix, part).encode() if part.is_file() else b"absent"))
        for imported in sorted(module_imports(project[module].decode("utf-8-sig"))):
            if imported in project:
                value.update(key(imported, (*chain, module)).encode())
        keys[module] = value.hexdigest()
        return keys[module]

    for module in modules:
        key(module)
    return keys


def _pending_replays(store: Path, keys: dict[str, str]) -> list[str]:
    return [module for module, key in keys.items() if not (store / key).is_file()]


def _record_replays(store: Path, keys: Sequence[str]) -> None:
    """A marker records only that this exact compiled closure passed kernel replay."""
    store.mkdir(parents=True, exist_ok=True)
    for key in keys:
        (store / key).touch()


# A replay process loads the environment its modules import, then sends each module's own
# declarations to the kernel, trusting its compiled imports, the replayed ones included: each
# module is checked once whichever process checks it. Ordinary validations split long replays among up to
# `threads` processes, using the 100-module threshold since each loads its environment
# again. One edit to a widely imported module leaves thousands of modules to
# replay.
#
# A group must not reach one name twice (KernelReplay.lean): no member may be reached through an
# import outside the group, and no two modules it reaches may declare one name. A group is a run of
# consecutive modules in import order, so whatever lies on an import path between two members is a
# member too. Order cannot help where the Library declares one name in two modules that never import
# each other. So a group that reaches a name twice is replayed again as its two halves, down to
# single modules, which replay as leanchecker replays them.
#
# A process also keeps the memory its heaviest declaration took until it ends, so a few processes
# of large groups can exhaust the machine's memory, and a stopped check loses every group still
# running. So a group has at most REPLAY_GROUP_MOST_MODULES; more groups than processes wait their
# turn, each process ends soon after its heaviest declaration, and a stop loses only the groups then
# running.
REPLAY_GROUP_MODULES = 100
REPLAY_GROUP_MOST_MODULES = 250
# Integrator batches can have a long tail. Leave several groups per worker, while
# amortizing the import environment across a few modules even in a small batch.
INTEGRATOR_REPLAY_MIN_GROUP = 4
INTEGRATOR_REPLAY_MAX_GROUP = 32
INTEGRATOR_GROUPS_PER_WORKER = 4


def integrator_replay_groups(count: int, width: int) -> int:
    """Size the initial queue for the number of uncached modules and the available workers."""
    target = math.ceil(count / (width * INTEGRATOR_GROUPS_PER_WORKER)) if width > 1 else count
    size = min(INTEGRATOR_REPLAY_MAX_GROUP, max(INTEGRATOR_REPLAY_MIN_GROUP, target))
    return math.ceil(count / size)


async def _all_or_none(coroutines) -> list:
    """Run `coroutines` at once. The first error, or a cancellation, stops the others too and is
    raised as it was."""
    running = [asyncio.ensure_future(coroutine) for coroutine in coroutines]
    try:
        return list(await asyncio.gather(*running))
    except BaseException:
        for task in running:
            task.cancel()
        await asyncio.gather(*running, return_exceptions=True)
        raise


async def _replay_groups(tooling, build_directory: Path, pending: list[str], libraries, threads: int,
                         record, *, integrator_pool: int | None = None) -> dict:
    """Each free worker takes the next import-order group and runs one supervised Lean process.
    A successful group's evidence is committed before that worker takes another group."""
    count = len(pending)
    assert count  # A completely cached closure starts no pool.
    width = min(count, max(1, threads if integrator_pool is None else integrator_pool))
    if integrator_pool is None:
        groups = max(1, min(width, count // REPLAY_GROUP_MODULES), math.ceil(count / REPLAY_GROUP_MOST_MODULES))
    else:
        groups = integrator_replay_groups(count, width)
        width = min(width, groups)

    queue: asyncio.Queue[tuple[int, int] | None] = asyncio.Queue()
    for i in range(groups):
        queue.put_nowait((count * i // groups, count * (i + 1) // groups))
    verdicts: dict[int, tuple[int, bool, int | None]] = {}
    split: list[tuple[int, int, str]] = []
    primary_report: dict | None = None
    primary_start = count

    async def worker():
        nonlocal primary_start, primary_report
        while (bounds := await queue.get()) is not None:
            start, end = bounds
            part = pending[start:end]
            report = await tooling.kernel_replay(build_directory, part, libraries)
            if not report["ok"] and len(part) > 1 and isinstance(report.get("held_name"), str):
                split.append((start, end, report["held_name"]))
                middle = (start + end) // 2
                queue.put_nowait((start, middle))
                queue.put_nowait((middle, end))
            else:
                if report["ok"]:
                    await record(part)
                verdicts[start] = (len(part), report["ok"], report.get("constants"))
                # Retain the full diagnostics of the first failure in import order, or
                # the first success if all pass. Other groups need only their summaries.
                if primary_report is None or (report["ok"], start) < (primary_report["ok"], primary_start):
                    primary_start, primary_report = start, report
            queue.task_done()
        queue.task_done()  # The stop signal.

    async def finish():
        # Add split children before acknowledging their parent. An empty queue may
        # still have running groups whose children idle workers must be able to take.
        await queue.join()
        for _ in range(width):
            queue.put_nowait(None)

    await _all_or_none([finish(), *(worker() for _ in range(width))])
    assert primary_report is not None
    if len(verdicts) == 1:
        return primary_report
    ordered = [verdicts[start] for start in sorted(verdicts)]
    merged = {**primary_report, "replayed_modules": list(pending),
              "groups": [{"modules": size, "ok": ok} for size, ok, _ in ordered]}
    if split:
        merged["split_groups"] = [{"modules": end - start, "held_name": name}
                                  for start, end, name in sorted(split, key=lambda item: (item[0], -item[1]))]
    if primary_report["ok"]:
        constants = [n for _, _, n in ordered if isinstance(n, int)]
        merged["constants"] = sum(constants) if len(constants) == len(ordered) else None
    return merged


@contextmanager
def timed(timings: dict[str, float], step: str) -> Iterator[None]:
    """Add the seconds the block took to `timings[step]`. A check's result keeps its timings."""
    started = time.monotonic()
    try:
        yield
    finally:
        timings[step] = round(timings.get(step, 0.0) + time.monotonic() - started, 3)


async def _disk(function, *args):
    """Keep a slot locked until a cancelled filesystem mutation has finished, however often the
    build is cancelled meanwhile. Run in the Lean service's bookkeeping processes when it has
    them (offload), else in a thread."""
    return await offload.call(function, *args)


@asynccontextmanager
async def _namespace_lock(root: Path, namespace: str):
    """Wait for idle maintenance without blocking the service's event loop."""
    path = root / "locks" / (namespace + ".lock")
    while True:
        with lock_file(path, shared=True) as held:
            if held:
                yield
                return
        await asyncio.sleep(0.1)


@asynccontextmanager
async def _maintenance(root: Path, namespace: str, slot_limit: int | None = None):
    """Size and collect older caches, and the old idle slots of the build's own namespace,
    alongside the build, under its namespace lock. Past `slot_limit`, idle slots are cleared
    at once: no build takes them again."""
    status = {"state": "scheduled"}
    async def run():
        try:
            return await _disk(functools.partial(collect, root, active_namespace=namespace,
                                                 slot_limit=slot_limit))
        except (OSError, ValueError) as error:
            return {"error": str(error)}  # Retention cannot invalidate mathematics.
    task = asyncio.create_task(run())
    try:
        yield status
    finally:
        # Never let a detached filesystem mutation outlive the protective lock.
        try:
            result = await asyncio.shield(task)
        except asyncio.CancelledError:
            await task
            raise
        status.clear()
        status.update(result)


def _write(path: Path, body: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not path.exists() or path.read_bytes() != body:
        path.write_bytes(body)


def _replace(path: Path, body: bytes) -> None:
    """Replace the name. Writing through a pre-existing hard link would change its other owners."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(body)
        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)


@contextmanager
def _workspace(root: Path, limit: int | None = None) -> Iterator[Path | None]:
    """Take a free persistent slot; unrelated validations never wait on this lock. With
    `limit`, only slots 0 to limit - 1 are taken, and None is given while each is held."""
    root.mkdir(parents=True, exist_ok=True)
    index = 0
    while True:
        if limit is not None and index >= limit:
            yield None
            return
        directory = root / str(index)
        directory.mkdir(exist_ok=True)
        if directory.is_symlink():
            raise RegistryError("Build workspaces must not be links")
        lock = (directory / "build.lock").open("a+b")
        try:
            portalocker.lock(lock, portalocker.LOCK_EX | portalocker.LOCK_NB)
        except portalocker.exceptions.LockException:
            lock.close()
            index += 1
            continue
        try:
            (directory / "last-used").touch()
            root.touch()
            yield directory
        finally:
            try:
                (directory / "last-used").touch()
                root.touch()
            finally:
                portalocker.unlock(lock)
                lock.close()
        return


def _part_order(item: tuple[str, str]) -> list[str]:
    return item[0].split("/")


def _sources(directory: Path) -> dict[str, bytes]:
    """The .lean files below `directory` by relative path: hidden entries are skipped, linked
    directories are not entered and a linked source file is refused. One walk serves in
    place of a path resolution (safe_child) for every file."""
    root, found = str(directory), []
    for base, directories, names in os.walk(root, followlinks=False):
        directories[:] = [name for name in directories if not name.startswith(".")]
        for name in names:
            if name.startswith(".") or not name.endswith(".lean"):
                continue
            path = os.path.join(base, name)
            relative = os.path.relpath(path, root).replace(os.sep, "/")
            if relative == "lakefile.lean":
                continue  # Only the coordinator supplies the build configuration.
            relative_path(relative)
            if os.path.islink(path):
                raise ValueError("Linked artifact paths are not allowed")
            found.append((relative, path))
    return {relative: Path(path).read_bytes() for relative, path in sorted(found, key=_part_order)}


def _same_sources(directory: Path, sources: dict[str, bytes]) -> bool:
    """Whether the .lean files below `directory` are exactly `sources`."""
    return _sources(directory) == sources


def _has_sources(directory: Path) -> bool:
    return bool(_sources(directory))


def library_names(sources: dict[str, bytes]) -> tuple[list[str], list[str]]:
    """The `roots` and `globs` by which the generated lakefile names the sources' modules.

    Lake asks of every import whether the library holds the module, and answers by walking
    both lists (LeanLibConfig.isBuildableModule of Lake 4.35). With one root a module, a build
    in a Library of tens of thousands of modules walks them for each of its imports, which costs
    minutes of a core even when every target is up to date.

    A top-level name is written as one prefix (`Name.*`) when no source imports a module under
    it that the sources do not hold. Lake asks about a build's targets and about the imports of
    the sources, and for each of those the prefix answers as one root a module does. A
    top-level name with such an import keeps one root a module, and so does every name when a
    source's imports cannot be read."""
    from .mathematical_artifacts import module_imports

    modules = sorted(module_name(relative) for relative in sources)
    held, outside = set(modules), set[str]()
    try:
        for body in sources.values():
            outside.update(name.split(".")[0] for name in module_imports(body.decode("utf-8-sig"))
                           if name not in held)
    except (ValueError, UnicodeDecodeError):
        return modules, modules
    prefixes = sorted({module.split(".")[0] for module in modules} - outside)
    exact = [module for module in modules if module.split(".")[0] in outside]
    return prefixes + exact, [name + ".*" for name in prefixes] + exact


def _private_removed_facets(root, removed):
    for relative in removed:
        module = Path(relative[:-5])
        for base in (root / LIB, root / IR):
            parent = base / module.parent
            if parent.exists():
                for output in parent.iterdir():
                    if output.is_file() and output.name.startswith(module.name + "."):
                        yield safe_child(base, output.relative_to(base).as_posix())


def _synchronize(root: Path, sources: dict[str, bytes], environment_key: str, libraries: Sequence[Path],
                 inventory: Inventory | None = None) -> None:
    source_root = root / "source"
    source_root.mkdir(exist_ok=True)
    # One walk: a linked entry anywhere below refuses the projection, so no path written or
    # removed below passes through a link, which safe_child checked path by path.
    top, old = str(source_root), set[str]()
    if inventory is None:
        for folder, directories, names in os.walk(top, followlinks=False):
            for name in [*directories, *names]:
                if os.path.islink(os.path.join(folder, name)):
                    raise ValueError("Linked artifact paths are not allowed")
            old.update(os.path.relpath(os.path.join(folder, name), top).replace(os.sep, "/")
                       for name in names if name.endswith(".lean"))
    else:
        old = inventory.sources
    removed = old - sources.keys()
    for relative in removed:
        source_root.joinpath(*relative_path(relative).split("/")).unlink()
    # Remove all facets of deleted modules, not unrelated valid outputs. Lake
    # invalidates downstream import traces when it resolves the new source graph.
    facets = (_private_removed_facets(root, removed) if inventory is None
              else (root / name for name in inventory.retired_facets))
    for output in facets:
        if inventory is None or os.name == "nt" and output.stat().st_nlink == 1:
            output.chmod(output.stat().st_mode | 0o200)
        output.unlink()
        if inventory is not None:
            inventory.observe(output.relative_to(root).as_posix(), None)
    if inventory is not None:
        inventory.retired_facets.clear()
    writes = sources.keys() if inventory is None else (sources.keys() - old) | inventory.differing_sources
    for relative in writes:
        path = source_root / relative_path(relative)
        if inventory is None:
            _write(path, sources[relative])
        else:
            _replace(path, sources[relative])
            name = SOURCE + relative
            while (name := name.rpartition("/")[0]) and name not in inventory.directories:
                inventory.directories.add(name)
    if inventory is not None:
        inventory.sources = set(sources)
        inventory.differing_sources.clear()

    def configure(path: Path, body: bytes):
        if inventory is None:
            _write(path, body)
        else:
            safe_child(root, path.relative_to(root).as_posix())
            if not path.exists() or path.read_bytes() != body:
                _replace(path, body)

    roots, globs = library_names(sources)
    config = ('name = "TaskBasedValidation"\n'
              'srcDir = "source"\n'
              'moreLeanArgs = ["--json"]\n'
              'enableArtifactCache = true\n'
              'restoreAllArtifacts = true\n'
              '\n[[lean_lib]]\nname = "TaskBasedSources"\n'
              f'roots = {json.dumps(roots)}\n')
    if globs != roots:  # Lake's own default is one glob a root.
        config += f'globs = {json.dumps(globs)}\n'
    packages = []
    for index, library in enumerate(libraries):
        name = f"TaskBasedPrebuilt{index}"
        stub = root / ".prebuilt" / str(index)
        # Lake builds use Workspace.leanPath, not the inherited LEAN_PATH.
        # Empty local packages expose prebuilt roots without loading third-party
        # lakefiles or declaring any buildable third-party source targets.
        library_path = library.resolve().as_posix()
        configure(stub / "lakefile.toml", (
            f'name = "{name}"\nbuildDir = "."\n'
            f'leanLibDir = {json.dumps(library_path)}\n').encode())
        config += f'\n[[require]]\nname = "{name}"\npath = ".prebuilt/{index}"\n'
        packages.append({"name": name, "type": "path", "dir": f".prebuilt/{index}",
                         "scope": "", "inherited": False, "configFile": "lakefile.toml"})
    configure(root / "lakefile.toml", config.encode())
    manifest = {"version": "1.1.0", "name": "TaskBasedValidation", "lakeDir": ".lake",
                "packagesDir": ".lake/packages", "packages": packages}
    configure(root / "lake-manifest.json", json.dumps(manifest).encode())
    configure(root / "environment.json", json.dumps({"key": environment_key}).encode())


def _output_files(root: Path) -> list[tuple[str, Path]]:
    """The slot's compiled .olean and .ilean files, by relative path. It walks thousands of
    files: run it in a thread (_disk), never on the event loop, which it would hold for seconds."""
    directory, found = str(root / ".lake" / "build" / "lib" / "lean"), []
    for base, _, names in os.walk(directory, followlinks=False):
        for name in names:
            path = os.path.join(base, name)
            if (".olean" in name or name.endswith(".ilean")) and os.path.isfile(path):
                found.append((os.path.relpath(path, directory).replace(os.sep, "/"), path))
    return [(relative, Path(path)) for relative, path in sorted(found, key=_part_order)]


def _output_times(root: Path) -> dict[str, int]:
    """Each compiled output's modification time."""
    return {relative: path.stat().st_mtime_ns for relative, path in _output_files(root)}


def _identity(path: Path) -> list[int]:
    return file_identity(path.stat())


def _seal(root: Path) -> Path:
    """Where the hash of the slot's receipt is kept: under the Lake root, outside every slot.

    Older slots and unconfined runners can leave a receipt written by the build. Replay trusts
    compiled hashes only after verifying the seal written outside the slot by the coordinator."""
    return root.parents[2] / "receipts" / root.parent.name / root.name


def _read_receipt(root: Path) -> tuple[dict, bool]:
    """The entries of the slot's receipt, and whether a checkpoint wrote it (_seal)."""
    body = (root / "outputs.json").read_bytes()
    entries = json.loads(body)["files"]
    try:
        sealed = _seal(root).read_bytes() == hashlib.sha256(body).hexdigest().encode()
    except OSError:
        sealed = False
    return entries, sealed


def _entries(root: Path, outputs: dict[str, list[int]], known: dict, dirty: set[str]) -> dict:
    entries = {}
    for name, observed in outputs.items():
        previous = known.get(name, {})
        if name not in dirty and observed == previous.get("identity"):
            entries[name] = previous
        else:
            entries[name] = {"sha256": file_sha256(root / LIB / name), "identity": observed}
    return entries


def _seal_entries(root: Path, entries: dict) -> str:
    body = json.dumps({"version": 1, "files": entries}, sort_keys=True).encode()
    seal = hashlib.sha256(body).hexdigest()
    _replace(root / "outputs.json", body)
    _replace(_seal(root), seal.encode())
    return seal


def _checkpoint(root: Path, known=None) -> dict:
    """Standalone checkpoint of a quiescent slot. A shared build already has its inventory."""
    inventory = Inventory.scan(root)
    entries = _entries(root, inventory.outputs, known or {}, inventory.linked_outputs)
    _seal_entries(root, entries)
    return entries


def _discard_build(root: Path) -> None:
    """Remove only this slot's derived build, including invalid entries left by an interrupted writer."""
    build = safe_child(root, ".lake") / "build"
    try:
        mode = build.lstat().st_mode
    except FileNotFoundError:
        return
    if not stat.S_ISDIR(mode):
        build.unlink()
    elif shutil.rmtree.avoids_symlink_attacks:
        shutil.rmtree(build)
    else:
        _remove_tree(root, build)


def _force_remove(path: Path) -> None:
    """Remove what a build left, whatever it is. A link is removed and never followed (changing
    its mode would change its target's); a directory is made its owner's to read and write
    first, since a build may have taken that away. The slot is locked and its processes have
    ended."""
    try:
        mode = path.lstat().st_mode
    except FileNotFoundError:
        return
    if stat.S_ISLNK(mode):
        path.unlink()
    elif not stat.S_ISDIR(mode):
        try:
            path.unlink()
        except PermissionError:
            os.chmod(path, stat.S_IRUSR | stat.S_IWUSR)  # Windows: a read-only file.
            path.unlink()
    else:
        os.chmod(path, stat.S_IRWXU)
        with os.scandir(path) as children:
            entries = [Path(item.path) for item in children]
        for entry in entries:
            _force_remove(entry)
        path.rmdir()


def _discard_derived(root: Path) -> None:
    """Remove everything below the slot's .lake: the build, and whatever else a build left there
    that an inventory cannot take or a build cannot be made over (a link, a directory that
    cannot be read or emptied, a file where a directory belongs). All of it is derived: Lake
    restores the outputs from its artifact cache."""
    lake = safe_child(root, ".lake")
    try:
        mode = lake.lstat().st_mode
    except FileNotFoundError:
        return
    if not stat.S_ISDIR(mode):
        lake.unlink()
        return
    os.chmod(lake, stat.S_IMODE(mode) | stat.S_IRWXU)
    with os.scandir(lake) as children:
        entries = [Path(item.path) for item in children]
    for entry in entries:
        _force_remove(entry)


def _in_derived(root: Path, error: BaseException) -> bool:
    """Whether a filesystem error names a path in the slot's .lake."""
    name = getattr(error, "filename", None)
    if not isinstance(name, (str, bytes, os.PathLike)):
        return False
    lake = os.path.abspath(root / ".lake")
    path = os.path.abspath(os.fsdecode(name))
    return path == lake or path.startswith(lake + os.sep)


def _recover(root: Path, inventory: Inventory | None = None) -> dict:
    """Keep a slot's compiled outputs that match its receipt: each by its recorded identity,
    or else by its hash. Any mismatch discards them all and the build starts clean. The entries
    are returned only of a receipt a checkpoint wrote (_seal): under any other the outputs that
    match stay, and the next checkpoint hashes each of them."""
    receipt = root / "outputs.json"
    valid = sealed = False
    try:
        expected, sealed = _read_receipt(root)
        checked = inventory if inventory is not None else Inventory.scan(root)
        valid = not checked.build_sources and checked.outputs.keys() == expected.keys()
        if valid:
            for name, observed in checked.outputs.items():
                entry = expected[name]
                if name in checked.linked_outputs or observed != entry["identity"]:
                    if file_sha256(root / LIB / name) != entry["sha256"]:
                        valid = False
                        break
                entry["identity"] = observed  # Also share this list when the pool pickles the result.
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        valid = False
    if not valid:
        _discard_build(root)
    # Only a fully quiescent completed command writes a new cache receipt.
    # A cache receipt describes bytes, never mathematical acceptance.
    receipt.unlink(missing_ok=True)
    _seal(root).unlink(missing_ok=True)
    return expected if valid and sealed else {}


def _prepare_slot(root, sources, key, libraries, confined):
    """One inventory, receipt verification and source projection in the bookkeeping pool.

    What a build left below .lake may be beyond an inventory, or in the way of the next build:
    a link, a directory that cannot be read or emptied, a file where an output directory
    belongs. Then all of .lake is removed and the slot prepared once more, from nothing, as it
    is after any interrupted build. Left there, it would fail every later job in the slot, the
    lowest free slot being the one each job takes."""
    try:
        return _prepare_slot_once(root, sources, key, libraries, confined)
    except InvalidBuildEntry:
        pass
    except (FileExistsError, NotADirectoryError, PermissionError) as error:
        if not _in_derived(root, error):
            raise
    _discard_derived(root)
    return _prepare_slot_once(root, sources, key, libraries, confined)


def _prepare_slot_once(root, sources, key, libraries, confined):
    timings: dict[str, float] = {}
    with timed(timings, "recover"):
        for directory in ("source", ".lake"):
            safe_child(root, directory).mkdir(exist_ok=True)
        if confined:
            # Codex 0.167 creates and removes missing read-only mountpoints in each
            # writable root. Give the .lake mount its permanent names before watching
            # it. Any subsequent replacement still goes through the same alias checks.
            for name in (".git", ".codex", ".agents", ".aws"):
                path = safe_child(root, ".lake/" + name)
                if not path.exists():
                    path.mkdir()
        if not (root / "outputs.json").exists():
            _discard_build(root)
        inventory = Inventory.scan(root, sources)
        known = _recover(root, inventory)
        if not (root / ".lake/build").exists():
            inventory.outputs.clear()
            inventory.linked_outputs.clear()
            inventory.setup.clear()
            inventory.build_sources.clear()
            inventory.retired_facets.clear()
            inventory.directories = {p for p in inventory.directories
                                     if p != ".lake/build" and not p.startswith(".lake/build/")}
    with timed(timings, "synchronize"):
        _synchronize(root, sources, key, libraries, inventory)
        packages = tuple(safe_child(root, f".prebuilt/{i}/.lake") for i in range(len(libraries)))
        if confined:
            # A newly submitted module may introduce a namespace. Establish its output
            # directories before arming watches; Lake can then create its facets there.
            source_dirs = {p.removeprefix("source").lstrip("/") for p in inventory.directories
                           if p == "source" or p.startswith(SOURCE)}
            for base in (LIB, IR):
                for directory in source_dirs:
                    name = (base + directory).rstrip("/")
                    if name not in inventory.directories:
                        (root / name).mkdir(parents=True, exist_ok=True)
                        while name and name not in inventory.directories:
                            inventory.directories.add(name)
                            name = name.rpartition("/")[0]
    if known and len(known) != len(inventory.outputs):
        for name in known.keys() - inventory.outputs.keys():
            del known[name]  # Facets removed during synchronization.
    return inventory, known, packages, timings


def _verify_outputs(root, receipt, outputs, names):
    for name in names:
        if name not in outputs and name not in receipt:
            continue
        if (name not in outputs or name not in receipt
                or file_sha256(root / LIB / name) != receipt[name]["sha256"]):
            raise RegistryError("Inspection changed a compiled proof input")


def _verify_projection(root, sources, receipt, seal, linked):
    inventory = Inventory.scan(root, sources)
    unchanged = inventory.sources == sources.keys() and not inventory.differing_sources
    if receipt is not None:
        if inventory.outputs.keys() != receipt.keys():
            raise RegistryError("Inspection changed a compiled proof input")
        changed = {p for p, observed in inventory.outputs.items() if observed != receipt[p]["identity"]}
        _verify_outputs(root, receipt, inventory.outputs, changed | inventory.linked_outputs | linked)
        if file_sha256(root / "outputs.json") != seal or _seal(root).read_bytes() != seal.encode():
            raise RegistryError("Inspection changed the sealed build receipt")
    return inventory, unchanged


def _checkpoint_changes(root, known, outputs, rehash, removed):
    """Hash observed changes and serialize the whole receipt in the bookkeeping process."""
    entries = _entries(root, outputs, known, rehash)
    complete = entries
    if removed is not None:
        complete = known | entries
        for name in removed:
            complete.pop(name, None)
    return entries, _seal_entries(root, complete)


def _prepare_shared_build(root, sources, key, libraries, modules, confined):
    # Plan targets and hash their source in the worker that already needs the whole projection.
    timings: dict[str, float] = {}
    with timed(timings, "targets"):
        targets, entries, output_names = _plan_modules(sources, modules)
    inventory, known, packages, slot_timings = _prepare_slot(root, sources, key, libraries, confined)
    with timed(timings, "outputs"):
        prior = {name: (inventory.outputs.get(name), known.get(name, {}).get("sha256")) for name in output_names}
    return inventory, known, packages, timings | slot_timings, (targets, entries, output_names), prior


def _observe_slot_changes(root, changed, wanted):
    """Restat the watch's changed names in one worker call. Only touched source bytes travel."""
    observations = []
    dirty: set[str] = set()
    unchanged = True
    for relative in changed:
        path = root / relative
        try:
            info = path.lstat()
        except FileNotFoundError:
            info = None
        if info is not None:
            if stat.S_ISLNK(info.st_mode):
                raise RegistryError(f"Linked artifact paths are not allowed: {relative}")
            if info.st_nlink != 1:
                return None
        if relative.startswith(SOURCE) and relative.endswith(".lean"):
            expected = wanted.get(relative)
            if info is not None and not stat.S_ISREG(info.st_mode):
                raise RegistryError(f"Expected a regular slot file: {relative}")
            unchanged &= ((info is None and expected is None) or
                          (info is not None and expected is not None and path.read_bytes() == expected))
        if relative.startswith(LIB) and compiled(path.name):
            dirty.add(relative[len(LIB):])
        observations.append((relative, info))
    return unchanged, dirty, observations


def _drop_slot_setup(root, names):
    for name in names:
        try:
            (root / name).unlink(missing_ok=True)
        except OSError:
            pass  # A leftover setup file costs space only.


class _SharedSlot:
    """The observations of this lease only. The directory-watch fd stays in the service.

    The bookkeeping pool inventories, syncs, hashes and seals. Cancellation drains those
    calls before unlocking. Recovery always starts again from disk.
    """

    def __init__(self, root: Path, access: SlotAccess, timings: dict[str, float]):
        self.root, self.access, self.timings = root, access, timings
        self.changes = Changes()
        self.full_inventories = 0
        self.known: dict = {}
        self.frozen: dict[str, bytes] | None = None
        self.receipt: dict | None = None
        self.seal: str | None = None
        self.linked_outputs: set[str] = set()
        self.io: dict = {}
        self.invalidated = False

    def prepare(self, sources, key, libraries, modules):
        self.inventory, self.known, self.access.packages, timings, plan, prior = offload.run(
            _prepare_shared_build, self.root, sources, key, libraries, modules, self.access.confined)
        self.timings.update(timings)
        self.full_inventories += 1
        self.linked_outputs.update(self.inventory.linked_outputs)
        with timed(self.timings, "outputs"):
            self.changes.start(self.root, self.inventory, self.access)
        return plan, prior

    def refresh(self, sources: dict[str, bytes]) -> tuple[bool, set[str] | None]:
        """Reconcile changed names, checking frozen bytes. None denotes a full verification."""
        if not self.access.confined or not self.access.attested:
            self.changes.disable(self.changes.reason or "the runner cannot attest to isolated writes")
        changed = self.changes.drain(self.root)
        if changed is None:
            self.full_inventories += 1
            self.inventory, unchanged = offload.run(
                _verify_projection, self.root, sources, self.receipt, self.seal, self.linked_outputs)
            self.linked_outputs.update(self.inventory.linked_outputs)
            return unchanged, None
        if not changed:
            return True, set()
        wanted = {p: sources[p[len(SOURCE):]] for p in changed
                  if p.startswith(SOURCE) and p.endswith(".lean") and p[len(SOURCE):] in sources}
        observed = offload.run(_observe_slot_changes, self.root, changed, wanted)
        if observed is None:
            self.changes.disable("a changed file has hard links")
            return self.refresh(sources)
        unchanged, dirty, observations = observed
        for relative, info in observations:
            self.inventory.observe(relative, info)
        return unchanged, dirty

    def drop_setup(self):
        if self.inventory.setup:
            offload.run(_drop_slot_setup, self.root, self.inventory.setup)
            self.inventory.setup.clear()

    def checkpoint(self, dirty: set[str] | None):
        outputs = self.inventory.outputs
        rehash = (dirty or set()) | self.linked_outputs
        if dirty is None or not self.known:
            self.known, self.seal = offload.run(_checkpoint_changes, self.root, self.known, outputs, rehash, None)
        else:
            removed = {p for p in dirty if p not in outputs}
            touched = {p: outputs[p] for p in dirty if p in outputs}
            updates, self.seal = offload.run(_checkpoint_changes, self.root, self.known, touched, rehash, removed)
            self.known.update(updates)
            for name in removed:
                self.known.pop(name, None)
        self.receipt = self.known
        return self.receipt

    def verify_frozen(self):
        if self.invalidated:
            raise RegistryError("The build checkpoint was invalidated")
        assert self.frozen is not None
        try:
            unchanged, dirty = self.refresh(self.frozen)
            if not unchanged or self.inventory.build_sources:
                raise RegistryError("Inspection changed a frozen proof input")
            if self.receipt is not None and dirty:
                receipt = {name: self.receipt[name] for name in dirty if name in self.receipt}
                offload.run(_verify_outputs, self.root, receipt, dirty & self.inventory.outputs.keys(), dirty)
        except BaseException:
            self.invalidate()
            raise

    def release(self):
        try:
            if self.frozen is not None and not self.invalidated:
                self.verify_frozen()
        finally:
            self.io.update(full_inventories=self.full_inventories, fallback=self.changes.reason or None)
            if not self.access.quiet:
                self.invalidate()

    def invalidate(self):
        self.invalidated = True
        _seal(self.root).unlink(missing_ok=True)
        (self.root / "outputs.json").unlink(missing_ok=True)


@asynccontextmanager
async def _slot_io(workspace, runner, timings):
    scope = getattr(runner, "shared_build_slot", None)
    with (scope(workspace) if scope else nullcontext(SlotAccess(workspace))) as access:
        slot = _SharedSlot(workspace, access, timings)
        try:
            yield slot
        finally:
            try:
                with timed(timings, "release_check"):
                    await collected_thread_call(slot.release)
            finally:
                slot.changes.close()


def environment_key(tooling, lake: Path) -> str:
    """The exact compiler, Lake, libraries and recipe: they partition slots and caches."""
    return digest({
        "lean": tooling.environment.lean_executable_sha256,
        "version": tooling.environment.lean_version,
        "lake": file_sha256(lake),
        "libraries": [item.model_dump(mode="json") for item in tooling.environment.library_roots],
        "recipe": RECIPE_VERSION,
    })


def lake_targets(sources: dict[str, bytes], modules: Sequence[str]) -> list[str]:
    """The modules of `modules` named to Lake, in their order: those no other one imports. Lake
    builds a target's imports first, so it still builds every module of `modules`, and the build's
    caller checks each one's compiled output. When a source's imports cannot be read, the modules
    it imports stay named, and so does any module no named one reaches (an import cycle, which
    Lake reports).

    The shell that starts Lake inside the sandbox (the Lean service's argument_file_command) hands
    it every argument in one exec, and Linux allows 2 MiB of arguments and environment there."""
    from .mathematical_artifacts import module_imports

    requested = set(modules)
    imports: dict[str, set[str]] = {}
    for module in modules:
        try:
            found = module_imports(sources[module_path(module)].decode("utf-8-sig"))
        except (ValueError, UnicodeDecodeError):
            found = set()
        imports[module] = (found & requested) - {module}
    imported = set().union(*imports.values())
    targets = [module for module in modules if module not in imported]
    reached: set[str] = set()
    pending = list(targets)
    while pending:
        module = pending.pop()
        if module not in reached:
            reached.add(module)
            pending.extend(imports[module])
    return targets + [module for module in modules if module not in reached]


def _plan_modules(sources: dict[str, bytes], modules: Sequence[str]) -> tuple[list[str], list[dict[str, str]], list[str]]:
    entries, outputs = [], []
    for module in modules:
        path = module_path(module)
        if path not in sources:
            raise RegistryError(f"Missing source module: {module}")
        entries.append({"module": module, "source_sha256": hashlib.sha256(sources[path]).hexdigest()})
        outputs.append(path[:-5] + ".olean")
    return lake_targets(sources, modules), entries, outputs


def _prepare_private_build(root, sources, key, libraries, modules):
    timings: dict[str, float] = {}
    with timed(timings, "targets"):
        plan = _plan_modules(sources, modules)
    with timed(timings, "synchronize"):
        _synchronize(root, sources, key, libraries)
    return plan, timings


@asynccontextmanager
async def compilation(tooling, source: Path | dict[str, bytes], modules: Sequence[str], *,
                      kernel_replay: bool = True, threads: int = 1, adopt: Sequence[Path] = ()):
    """Build `modules` of `source` (a directory, or the .lean files themselves) in a slot with
    `threads` Lean threads; the Lean service's scheduler chose that number. With `adopt`, the
    directories of earlier builds, the outputs of the modules those compiled from the same source
    are taken from them and not compiled (lake_adopt.py); the report's `adoption` says how many."""
    from .tooling import SORRY_REASON, parse_diagnostics, uses_sorry

    if tooling.environment.local_execution != "trusted-code-only":
        raise RegistryError("Local Lean compilation is disabled for this environment")
    if not modules or len(set(modules)) != len(modules):
        raise RegistryError("Supply a nonempty, unique module list")
    timings: dict[str, float] = {}  # Seconds by step, in the report.
    executable = tooling.executable()
    lake = tooling.lake_executable()
    with timed(timings, "library_check"):
        libraries = await tooling.library_paths()
    with timed(timings, "sources"):
        sources = dict(source) if isinstance(source, dict) else await _disk(_sources, source)
    with timed(timings, "module_paths"):
        await collected_thread_call(tooling.check_module_paths, list(sources), libraries)
    key = environment_key(tooling, lake)
    namespace = key[:20]  # Short build paths; receipts retain the full identity.
    if tooling.blobs is not None:
        parent = Path(tooling.blobs.root).parent
    elif isinstance(source, Path):
        parent = source.parent
    else:
        raise RegistryError("Builds of supplied files keep their caches beside the project's blob store")
    cache_root = parent / "lake"
    waited = time.monotonic()
    # The namespace lock also protects artifacts accessed through the shared cache.
    slot_limit = getattr(tooling, "build_slots", None) or None
    async with _namespace_lock(cache_root, namespace):
        async with (_maintenance(cache_root, namespace, slot_limit) as retention,
                    _compilation_slot(cache_root, namespace, slot_limit, tooling.runner, timings) as workspace,
                    _slot_io(workspace, tooling.runner, timings) as slot):
            # The wait for a slot; what the build then waited for its job's threads, with the
            # slot held, is counted apart (`slot_threads`).
            timings["slot"] = round(time.monotonic() - waited - timings.get("slot_threads", 0.0), 3)
            preparing = time.monotonic()
            (targets, entries, output_names), prior = await collected_thread_call(
                slot.prepare, sources, key, libraries, modules)
            # The worker measures recovery and synchronization, the service measures watch
            # installation. Include the remaining wall time (queue, pickle/IPC, dispatch)
            # once so reports still account for the whole preparation.
            measured = sum(timings[step] for step in ("recover", "synchronize", "outputs", "targets"))
            timings["prepare_overhead"] = max(0.0, round(time.monotonic() - preparing - measured, 3))
            env = process_environment(libraries)
            env.update(LEAN=str(executable), LEAN_SYSROOT=str(executable.parent.parent),
                       LAKE_CACHE_DIR=str((cache_root / "cache" / key).resolve()),
                       LAKE_ARTIFACT_CACHE="true", LAKE_RESTORE_ARTIFACTS="true")
            argv = [str(lake), "build", *["+" + module + ":olean" for module in targets]]
            env["LEAN_NUM_THREADS"] = str(max(1, threads))
            adoption = None
            if adopt:
                from .lake_adopt import ADOPT, approve, verify

                # Outside what the build may write: its slot, its artifact cache, its scratch.
                with timed(timings, "adoption"):
                    adoption = await _disk(approve, [Path(item) for item in adopt], sources,
                                           cache_root / "adopt" / namespace / workspace.name)
                env[ADOPT] = str(adoption.approvals)
                if not getattr(tooling.runner, "stand_in_builds", False):
                    # The Lean service's runner starts such a build from its stand-in toolchain
                    # itself; any other runner is given that toolchain's Lake here.
                    from .lean_service.permits import stand_in

                    argv[0] = str(await asyncio.to_thread(
                        stand_in, cache_root / "toolchains", executable, lake, file_sha256(lake)))
            try:
                with timed(timings, "build"):
                    result = await tooling.runner.run(argv, cwd=workspace, env=env,
                        timeout=tooling.process_timeout(),
                        output_limit=build_output_limit(tooling.environment.limits.output_bytes, sources))
            finally:
                if adoption is not None:
                    await _disk(shutil.rmtree, adoption.approvals, True)
            # In a thread: the output may be tens of megabytes, and the caller's event loop serves
            # every other check meanwhile.
            diagnostics = await asyncio.to_thread(parse_diagnostics, result)
            has_sorry = uses_sorry(diagnostics)
            report = {"ok": result.ok and not diagnostics["errors"] and not has_sorry, "proof_accepted": False,
                      "validation_method": METHOD, "process": result.to_dict(), "diagnostics": diagnostics,
                      "threads": max(1, threads), "lake_targets": len(targets),
                      "modules": entries, "environment_key": key,
                      "workspace": str(workspace), "cache_directory": env["LAKE_CACHE_DIR"],
                      "build_directory": str(workspace / ".lake/build/lib/lean"), "cache_retention": retention,
                      "timings": timings}
            if has_sorry:
                report["reason"] = SORRY_REASON
            # The Lean service ends an Integrator's build some minutes after its first failed
            # module (lean_service/permits.py): Lake then ended by itself, and its report holds
            # the errors it met until then, not every error of the tree.
            ended = getattr(tooling.runner, "build_ended_early", None)
            ended = ended() if callable(ended) else None
            if ended is not None and not report["ok"]:
                report["ended_early"] = ended
            taken_amiss = False
            if adoption is not None:
                # What Lake recorded of each module whose outputs were taken, against what the
                # earlier build recorded of it.
                with timed(timings, "adoption_check"):
                    differing = await _disk(verify, adoption, workspace / ".lake/build/lib/lean")
                report["adoption"] = {**adoption.summary(), "differing": len(differing),
                                      "differing_first": differing[:20]}
                if differing:
                    # Outputs this build would not have produced are in the slot and, under this
                    # build's own input hashes, in the artifact cache: neither is kept.
                    taken_amiss = True
                    report.update(ok=False, reason="Compiled outputs taken from an earlier build differ from "
                                  "this build's own record of the modules; nothing of the build was kept")
                    await _disk(_remove_tree, workspace, workspace / ".lake" / "build")
                    await _disk(shutil.rmtree, Path(env["LAKE_CACHE_DIR"]), True)
                    (workspace / ".lake" / "build" / "lib" / "lean").mkdir(parents=True, exist_ok=True)
            # Lean may run the sources' own code while it compiles them: it must not have
            # changed the slot's copy, which inspection reads next.
            with timed(timings, "unchanged"):
                unchanged, dirty = await collected_thread_call(slot.refresh, sources)
            with timed(timings, "setup_files"):
                await collected_thread_call(slot.drop_setup)
            if not unchanged:
                report.update(ok=False, reason="Compilation changed a frozen source file")
            if slot.inventory.build_sources:
                raise RegistryError("Compilation introduced a Lean source in the build directory")
            if unchanged:
                slot.frozen = sources
            tooling.lake_executable()
            # Ordinary source errors leave unrelated modules usable. Crashes,
            # interruptions, truncated output and mutations do not leave a receipt.
            completed = (result.tree_quiet and not result.timed_out and not result.output_limited
                         and not result.error and (result.returncode == 0
                         or result.returncode == 1 and diagnostics["errors"] > 0))
            receipt = None
            outputs = slot.inventory.outputs
            if completed and unchanged and not taken_amiss:
                with timed(timings, "checkpoint"):
                    receipt = await collected_thread_call(slot.checkpoint, dirty)
            if report["ok"] and any(p not in outputs for p in output_names):
                report.update(ok=False, reason="Lake omitted a requested compiled module", unreadable_output=True)
            report["reused_modules"] = [m for m, p in zip(modules, output_names, strict=True)
                if p in outputs and outputs[p] == prior[p][0]
                and (receipt is None or prior[p][1] is None or receipt[p]["sha256"] == prior[p][1])]
            reused = set(report["reused_modules"])
            report["built_modules"] = [m for m in modules if m not in reused]
            if report["ok"] and kernel_replay:
                # Requested modules and the project modules they import, reused or rebuilt:
                # a development check, which skips replay, may have built reused outputs.
                # Only a closure whose exact compiled bytes already passed is not replayed again.
                from .tooling import replay_helper

                with timed(timings, "kernel_replay"):
                    build_directory = Path(report["build_directory"])
                    helper = file_sha256(replay_helper())
                    # The receipt comes from the checkpoint itself, not from the slot's file.
                    replay_identity = digest({"environment": key, "replay_helper": helper})
                    keys = await _disk(_replay_keys, build_directory, sources, modules, replay_identity, receipt)
                    store = cache_root / "replays" / namespace
                    pending = await _disk(_pending_replays, store, keys)

                    publication = asyncio.Lock()
                    # Without a watch: the compiled parts this replay has hashed on its own, by
                    # name, each with the identity it then had (`record`).
                    rehashed: dict = {}

                    async def record(passed: list[str]) -> None:
                        async with publication:
                            if slot.invalidated:
                                raise RegistryError("The build checkpoint was invalidated")
                            if not slot.access.quiet:
                                # A process fault, not a finding about the candidate: as a
                                # RegistryError it would be a definitive rejection, kept and
                                # given again to every identical submission for result_days.
                                raise EnvironmentUnavailable(
                                    "A Lean process of this check did not end cleanly: no kernel replay is recorded")
                            if slot.changes.fd >= 0:
                                # Detect a lost watch or a queued change before publishing durable evidence.
                                await collected_thread_call(slot.verify_frozen)
                            if slot.changes.fd < 0:
                                # No watch vouches for the compiled files since the checkpoint, so the
                                # group's import closure is hashed apart from the receipt. A part is
                                # hashed once in this replay and again only when its identity changes,
                                # which is the trust the release check gives an output. Hashing each
                                # group's whole closure anew would read the same bytes again and again. In a thread: the
                                # sources are every file of the Library, too much to send to a
                                # bookkeeping process for each group, and hashing leaves the loop free.
                                latest = await collected_thread_call(
                                    _replay_keys, build_directory, sources, passed, replay_identity, rehashed, rehashed)
                                if any(value != keys[module] for module, value in latest.items()):
                                    slot.invalidate()
                                    raise RegistryError("Replay changed a compiled proof input")
                            await _disk(_record_replays, store, [keys[module] for module in passed])
                    pool = getattr(tooling.runner, "replay_pool", None)
                    with pool(len(pending), threads) if pool else nullcontext(None) as width:
                        replay = (await _replay_groups(tooling, build_directory, pending, libraries, threads,
                                                       record, integrator_pool=width) if pending else
                                  {"ok": True, "replayed_modules": [], "validation_method": "kernel-replay",
                                   "helper_sha256": helper})
                        if width is not None:
                            replay["pool_size"] = width if pending else 0
                    replay["previously_replayed_modules"] = sorted(set(keys) - set(pending))
                    report["kernel_replay"] = replay
                    if not replay["ok"]:
                        report.update(ok=False, reason=replay["reason"])
            slot.io.update(full_inventories=slot.full_inventories, fallback=slot.changes.reason or None)
            report["slot_io"] = slot.io
            # Inspect in place. _slot_io verifies the frozen projection and checkpoint on
            # every exit, including cancellation while a replay or inspection was running.
            yield report


@asynccontextmanager
async def private_compilation(tooling, root: Path, sources: dict[str, bytes], modules: Sequence[str], *,
                              threads: int = 1):
    """Build `modules` in `root`, a directory its caller holds for one worker's files and that
    holds only `sources`: a development check's modules and the project modules they import
    (executor.closure_sources). The report is compilation's, and inspection reads the build in
    place while the caller still holds the directory.

    This private workspace holds the requested import closure. Its source and output checks
    work directly on that closure. There is no kernel replay and no receipt of the outputs: nothing built here is
    accepted as proof, since a validation builds the candidate's snapshot in a slot, and Lake
    restores what this directory lacks from the artifact cache the slots share."""
    from .tooling import SORRY_REASON, parse_diagnostics, uses_sorry

    if tooling.environment.local_execution != "trusted-code-only":
        raise RegistryError("Local Lean compilation is disabled for this environment")
    if not modules or len(set(modules)) != len(modules):
        raise RegistryError("Supply a nonempty, unique module list")
    if tooling.blobs is None:
        raise RegistryError("Builds of supplied files keep their caches beside the project's blob store")
    timings: dict[str, float] = {}
    executable = tooling.executable()
    lake = tooling.lake_executable()
    with timed(timings, "library_check"):
        libraries = await tooling.library_paths()
    with timed(timings, "module_paths"):
        await collected_thread_call(tooling.check_module_paths, list(sources), libraries)
    key = environment_key(tooling, lake)
    cache = (Path(tooling.blobs.root).parent / "lake" / "cache" / key).resolve()
    preparing = time.monotonic()
    (targets, entries, output_names), steps = await _disk(_prepare_private_build, root, sources, key,
                                                          libraries, modules)
    timings.update(steps)
    timings["prepare_overhead"] = max(0.0, round(time.monotonic() - preparing - sum(steps.values()), 3))
    with timed(timings, "outputs"):
        prior = await _disk(_output_times, root)
    env = process_environment(libraries)
    env.update(LEAN=str(executable), LEAN_SYSROOT=str(executable.parent.parent), LAKE_CACHE_DIR=str(cache),
               LAKE_ARTIFACT_CACHE="true", LAKE_RESTORE_ARTIFACTS="true", LEAN_NUM_THREADS=str(max(1, threads)))
    argv = [str(lake), "build", *["+" + module + ":olean" for module in targets]]
    with timed(timings, "build"):
        result = await tooling.runner.run(
            argv, cwd=root, env=env, timeout=tooling.process_timeout(),
            output_limit=build_output_limit(tooling.environment.limits.output_bytes, sources))
    with timed(timings, "setup_files"):  # As in compilation.
        await _disk(drop_setup_files, root)
    diagnostics = await asyncio.to_thread(parse_diagnostics, result)  # As in compilation: off the event loop.
    has_sorry = uses_sorry(diagnostics)
    report = {"ok": result.ok and not diagnostics["errors"] and not has_sorry, "proof_accepted": False,
              "validation_method": METHOD, "process": result.to_dict(), "diagnostics": diagnostics,
              "threads": max(1, threads), "lake_targets": len(targets),
              "modules": entries, "environment_key": key,
              "workspace": str(root), "cache_directory": env["LAKE_CACHE_DIR"],
              "build_directory": str(root / ".lake/build/lib/lean"), "private": True, "timings": timings}
    if has_sorry:
        report["reason"] = SORRY_REASON
    # Lean may run the sources' own code while it compiles them: it must not have changed the
    # directory's copy, which inspection reads next.
    with timed(timings, "unchanged"):
        unchanged = await _disk(_same_sources, root / "source", sources)
    if not unchanged:
        report.update(ok=False, reason="Compilation changed a frozen source file")
    tooling.lake_executable()
    with timed(timings, "outputs"):
        outputs = await _disk(_output_times, root)
    if report["ok"] and any(p not in outputs for p in output_names):
        report.update(ok=False, reason="Lake omitted a requested compiled module", unreadable_output=True)
    report["reused_modules"] = [m for m, p in zip(modules, output_names, strict=True)
                                if p in prior and p in outputs and outputs[p] == prior[p]]
    reused = set(report["reused_modules"])
    report["built_modules"] = [m for m in modules if m not in reused]
    yield report
    with timed(timings, "release_check"):
        changed = unchanged and (not await _disk(_same_sources, root / "source", sources)
                                 or await _disk(_has_sources, Path(report["build_directory"])))
    if changed:
        raise RegistryError("Inspection changed a frozen proof input")


_SLOT_GATES: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[tuple[str, int], asyncio.Semaphore]] = (
    weakref.WeakKeyDictionary())


def _slot_gate(root: Path, limit: int) -> asyncio.Semaphore:
    gates = _SLOT_GATES.setdefault(asyncio.get_running_loop(), {})
    return gates.setdefault((str(root), limit), asyncio.Semaphore(limit))


@asynccontextmanager
async def _compilation_slot(cache_root, namespace, limit: int | None = None, runner=None,
                            timings: dict[str, float] | None = None):
    """A free slot of the namespace. With `limit`, at most that many builds hold one: every
    slot holds a full copy of the Library's build, so a build past it waits, first come first served, for
    one to free. Each slot is still locked on its own, so a slot that another process holds
    is passed over, and a build waits for the next free one if all are held.

    A build that has to wait says so to a `runner` that asks for it, which is the Lean
    service's: once, before it waits (`slot_waiting`, after which its job holds no thread), and
    again when it has its slot (`slot_taken`, which returns when the job has its threads
    again). The seconds of that second wait, with the slot held, go to `timings`
    (`slot_threads`). A build that finds a slot free says nothing, and neither does one with
    any other runner."""
    root = cache_root / "workspaces" / namespace
    if not limit:
        with _workspace(root) as workspace:
            assert workspace is not None
            yield workspace
        return
    waiting, taken = getattr(runner, "slot_waiting", None), getattr(runner, "slot_taken", None)
    waited = False

    def wait() -> None:
        nonlocal waited
        if waiting is not None and taken is not None and not waited:
            waited = True
            waiting()

    gate = _slot_gate(root, limit)
    if gate.locked():
        wait()
    async with gate:
        while True:
            with _workspace(root, limit) as workspace:
                if workspace is not None:
                    if waited:
                        assert taken is not None
                        with timed(timings if timings is not None else {}, "slot_threads"):
                            await taken()
                    yield workspace
                    return
            wait()
            await asyncio.sleep(SLOT_POLL_SECONDS)
