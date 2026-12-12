"""Explicit, restartable initialization of a pinned Lean project instance.

The project keeps one dependency cache and one small readiness receipt. Workers
never provision dependencies. Imported source is an operator-supplied baseline,
not a collection of invented peer-review or proof-acceptance receipts.
"""
from __future__ import annotations

import asyncio
import dataclasses
import json
import os
import re
import subprocess
import tomllib
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from .bootstrap_pins import (
    DEFAULT_BASELINE,
    EXTERNAL_DIRECTORY,
    LOCK_NAME,
    PACKAGE_KEYS,
    Baseline,
    PackagePin,
    baseline_for,
    closure_sha256,
    lean_options,
    lock_bytes,
    package_pin,
    package_pins,
    parse_lock,
)
from .coordination.models import Actor, Command, Role
from .coordination.repository import RepositoryError
from .coordination.snapshot_limits import MAX_SNAPSHOT_BYTES, MAX_SNAPSHOT_FILES
from .coordination.storage import BlobStore, atomic_json, digest
from .lean_service import client as lean_service
from .mathematical_artifacts import snapshot_module_order, validate_snapshot_sources
from .registry import (
    EnvironmentUnavailable,
    ObjectRegistry,
    file_sha256,
    library_manifest,
    read_snapshot,
)
from .schemas import EnvironmentRecord, ExecutionLimits, LibraryRoot
from .tooling import LeanTooling, lean_version

Progress = Callable[[str], Any] | None
_EXCLUDED_DIRECTORIES = frozenset({
    ".git", ".lake", ".dependencies", ".task-based", ".private", ".venv",
    "__pycache__", "node_modules", ".taskhub-integration",
})
_BUILD_FILES = frozenset({"lakefile.lean", "lakefile.md"})
_LOCK_NAME = LOCK_NAME
_MAX_LOCK = 1048576
# The license, notice and copying files of code ported from other projects, which their licenses
# require to travel with it (LICENSE, NOTICE, COPYING, LICENCE-MIT, NOTICE.txt, ...).
_LEGAL_FILE = re.compile(r"(?:licen[cs]e|notice|copying)(?:[-_.][a-z0-9._-]*)?", re.IGNORECASE)


def library_source(name: str) -> bool:
    """Whether a file of this name is part of an initial Library: Lean and Markdown sources, and
    the license and notice files that travel with ported code."""
    return name.lower().endswith((".lean", ".md")) or bool(_LEGAL_FILE.fullmatch(name))


def initialization_path(root: Path) -> Path:
    return Path(root) / ".task-based" / "initialization.json"


def read_initialization(root: Path) -> dict[str, Any] | None:
    path = initialization_path(root)
    if not path.is_file():
        return None
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict) or value.get("format") != 1:
        raise ValueError("Unrecognized project initialization receipt; preserve it for inspection")
    try:
        baseline_for(value.get("pins"))
        package_pins(value.get("packages"))
    except ValueError as error:
        raise ValueError(f"This instance's recorded Lean environment is not supported: {error}") from error
    return value


def _progress(callback: Progress, message: str) -> None:
    if callback is not None:
        callback(message)


def read_lock(path: Path) -> tuple[Baseline, tuple[PackagePin, ...]]:
    """The baseline and the packages that a `lean-environment.lock.json` names."""
    try:
        if path.stat().st_size > _MAX_LOCK:
            raise ValueError("it is larger than 1 MiB")
        value = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError, UnicodeError) as error:
        raise ValueError(f"Cannot read the Lean environment lock {path}: {error}") from error
    try:
        return parse_lock(value)
    except ValueError as error:
        raise ValueError(f"The Lean environment lock {path} is not usable: {error}") from error


def seed_lock(directory: Path | None, lean_lock: Path | None) -> tuple[Baseline, tuple[PackagePin, ...]]:
    """The environment of a new instance: the lock the operator names, else the one beside the
    supplied library's sources, else the default baseline without packages."""
    if lean_lock is not None:
        return read_lock(lean_lock)
    if directory is not None and (directory / _LOCK_NAME).is_file():
        return read_lock(directory / _LOCK_NAME)
    return DEFAULT_BASELINE, ()


def _seed_versions(directory: Path, baseline: Baseline) -> None:
    toolchain = directory / "lean-toolchain"
    if toolchain.exists():
        value = toolchain.read_text(encoding="utf-8-sig").strip()
        if value not in {baseline.lean_toolchain, f"v{baseline.lean_version}"}:
            raise ValueError(f"The supplied library uses {value!r}; migrate it to {baseline.lean_toolchain} "
                             "before importing")
    manifest = directory / "lake-manifest.json"
    if manifest.is_file():
        value = json.loads(manifest.read_text(encoding="utf-8-sig"))
        for package in value.get("packages", []):
            if str(package.get("name", "")).lower() == "mathlib" and package.get("rev") != baseline.mathlib_commit:
                raise ValueError("The supplied library locks a different mathlib commit; migrate it before importing")


def capture_library(hub, directory: Path | None, baseline: Baseline = DEFAULT_BASELINE,
                    packages: tuple[PackagePin, ...] = ()) -> str:
    """Import source pairs and Markdown, and the license and notice files that travel with ported
    code (library_source), never another project's state or caches.

    The existing module layout is retained. Lake configuration is replaced by
    the fixed environment metadata; compilation uses registered shared roots.
    This also supports initializing in an existing source directory in place.
    """
    files: list[dict[str, str]] = []
    total = 0
    if directory is not None:
        root = directory.expanduser().resolve()
        if not root.is_dir():
            raise ValueError("--from-library must name an existing source directory")
        _seed_versions(root, baseline)
        # The vendored packages beside the sources are not the Library's (capture_packages). With
        # them, nothing of the Library is named so at its top in any letter case: the public tree
        # holds the packages there, and a file system may not tell the cases apart.
        beside = os.fspath(root / EXTERNAL_DIRECTORY) if any(pin.vendored for pin in packages) else None
        for name in sorted(os.listdir(root)) if beside else ():
            if name != EXTERNAL_DIRECTORY and name.upper().casefold() == EXTERNAL_DIRECTORY:
                raise ValueError(f"{name} at the top of the supplied library: with vendored packages the name "
                                 f"{EXTERNAL_DIRECTORY} is theirs, in every letter case")
        for base, directories, names in os.walk(root, followlinks=False):
            directories[:] = sorted(name for name in directories if name.casefold() not in _EXCLUDED_DIRECTORIES
                                    and os.path.join(base, name) != beside)
            for name in directories:
                child = Path(base) / name
                if child.is_symlink():
                    raise ValueError(f"Library import does not follow linked directories: {child}")
            for name in sorted(names):
                if not library_source(name):
                    continue
                path = Path(base) / name
                relative = path.relative_to(root).as_posix()
                if relative.casefold() in _BUILD_FILES:
                    continue
                if path.is_symlink():
                    raise ValueError(f"Library import does not follow linked files: {relative}")
                if len(files) >= MAX_SNAPSHOT_FILES - 2:
                    raise ValueError("Initial Library exceeds the source-file storage envelope")
                size = path.stat().st_size
                if total + size > MAX_SNAPSHOT_BYTES:
                    raise ValueError("Initial Library exceeds the source-byte storage envelope")
                with path.open("rb") as stream:
                    body = stream.read(size + 1)
                if len(body) != size:
                    raise ValueError(f"Library source changed while being captured: {relative}")
                total += size
                files.append({"path": relative, "sha256": hub.blobs.put(body)})
    from .coordination.wiki import ensure_guides

    existing = {item["path"].casefold() for item in files}
    for relative, source in ensure_guides(hub.root).items():
        if relative.casefold() not in existing:
            body = source.read_bytes()
            total += len(body)
            files.append({"path": relative, "sha256": hub.blobs.put(body)})
    if len(files) > MAX_SNAPSHOT_FILES - 2 or total > MAX_SNAPSHOT_BYTES:
        raise ValueError("Initial Library plus starter guidance exceeds the source storage envelope")
    files.extend([
        {"path": "lean-toolchain", "sha256": hub.blobs.put((baseline.lean_toolchain + "\n").encode())},
        {"path": _LOCK_NAME, "sha256": hub.blobs.put(lock_bytes(baseline, packages))},
    ])
    snapshot = hub.blobs.put_json({"files": sorted(files, key=lambda item: item["path"])})
    validate_snapshot_sources(hub.blobs, snapshot)
    return snapshot


def capture_packages(hub, directory: Path | None, packages: tuple[PackagePin, ...]) -> dict[str, str]:
    """Take the vendored packages from beside an initial Library's sources: one snapshot for each,
    of the files of `external/<name>/`, by the package's name.

    Such a directory holds the package's modules and, at its top, its license and notice files,
    and nothing else. Whether the modules are the closure of the pin's roots, byte for byte, is
    decided where the package is read against its pin (bootstrap_cache); here, what may be kept.
    """
    from .bootstrap_cache import _PACKAGE_BYTES, _PACKAGE_FILES

    vendored = [pin for pin in packages if pin.vendored]
    if not vendored:
        return {}
    if directory is None:
        raise ValueError(f"The lock names vendored packages: --from-library must name the sources that hold "
                         f"them in {EXTERNAL_DIRECTORY}/")
    root = directory.expanduser().resolve() / EXTERNAL_DIRECTORY
    if root.is_symlink() or not root.is_dir():
        raise ValueError(f"The lock names vendored packages, and the supplied library has no {EXTERNAL_DIRECTORY}/")
    wanted = {pin.name for pin in vendored}
    for child in sorted(root.iterdir()):
        if child.name not in wanted:
            raise ValueError(f"{EXTERNAL_DIRECTORY}/{child.name} is not a vendored package of the lock")
    result = {}
    for pin in vendored:
        top = root / pin.name
        if top.is_symlink() or not top.is_dir():
            raise ValueError(f"The vendored package {pin.name} has no directory {EXTERNAL_DIRECTORY}/{pin.name} "
                             "beside the Library's sources")
        files: list[dict[str, str]] = []
        total = 0
        for base, directories, names in os.walk(top, followlinks=False):
            directories.sort()
            for name in (*directories, *names):
                if (Path(base) / name).is_symlink():
                    raise ValueError(f"A vendored package holds no links: {Path(base) / name}")
            for name in sorted(names):
                path = Path(base) / name
                relative = path.relative_to(top).as_posix()
                if not (name.endswith(".lean") or (Path(base) == top and _LEGAL_FILE.fullmatch(name))):
                    raise ValueError(f"{EXTERNAL_DIRECTORY}/{pin.name}/{relative} is neither a Lean module nor a "
                                     "license or notice file at the top of its package")
                body = path.read_bytes()
                total += len(body)
                if len(files) >= _PACKAGE_FILES or total > _PACKAGE_BYTES:
                    raise ValueError(f"The vendored package {pin.name} exceeds the package envelope")
                files.append({"path": relative, "sha256": hub.blobs.put(body)})
        result[pin.name] = hub.blobs.put_json({"files": sorted(files, key=lambda item: item["path"])})
        try:
            # Now, and not when the Library is frozen and committed: the repository's own rules.
            hub._repository().check_package(hub.blobs, result[pin.name])
        except RepositoryError as error:
            raise ValueError(f"The vendored package {pin.name} cannot be kept in the repository: {error}") from error
    return result


def vendor_package(checkout: Path, library: Path, *, name: str, repository: str, roots: list[str],
                   source_directory: str = "", options: dict | None = None) -> PackagePin:
    """Copy the import closure of `roots` from a local checkout of another Lean library into
    `external/<name>/` beside a Library's sources, with the license and notice files at the
    checkout's top; the pin of that vendored package, for the Library's lock.

    Nothing is fetched, and nothing of the checkout is run or changed. The files are those of
    the checkout's HEAD commit, read from Git's object store and not from the working tree, so
    nothing untracked, ignored or locally modified can enter; the options are those of that
    commit's `lakefile.toml` unless they are given.
    """
    from .bootstrap_cache import _closure_of

    checkout, library = checkout.expanduser().resolve(), library.expanduser().resolve()
    if not checkout.is_dir() or not library.is_dir():
        raise ValueError("Name an existing checkout and the existing directory of the Library's sources")
    environment = {**os.environ, "GIT_OPTIONAL_LOCKS": "0", "GIT_NO_LAZY_FETCH": "1", "GIT_TERMINAL_PROMPT": "0"}

    def git(*arguments: str, request: bytes = b"") -> bytes:
        try:
            return subprocess.run(["git", "-C", str(checkout), *arguments], check=True, capture_output=True,
                                  input=request, env=environment).stdout
        except (OSError, subprocess.CalledProcessError) as error:
            detail = getattr(error, "stderr", b"") or str(error).encode()
            raise ValueError(f"Cannot read the Git checkout {checkout}: "
                             f"{detail.decode('utf-8', 'replace').strip()[:500]}") from error
    commit = git("rev-parse", "--verify", "HEAD^{commit}").decode("ascii").strip()
    pin = package_pin({"name": name, "repository": repository, "commit": commit, "roots": roots,
                       "source_directory": source_directory})
    # The plain files of the commit, by path: what a checkout of it holds, and nothing else.
    tracked: dict[str, str] = {}
    for record in git("ls-tree", "-r", "-z", "--full-tree", commit).split(b"\0"):
        meta, _, path = record.partition(b"\t")
        if record and meta.split(b" ")[:2] in ([b"100644", b"blob"], [b"100755", b"blob"]):
            tracked[path.decode("utf-8", "surrogateescape")] = meta.split(b" ")[2].decode("ascii")

    def contents(paths: list[str]) -> dict[str, bytes]:
        output = git("cat-file", "--batch", request="".join(tracked[path] + "\n" for path in paths).encode("ascii"))
        result, offset = {}, 0
        for path in paths:
            end = output.index(b"\n", offset)
            header = output[offset:end].split(b" ")
            if len(header) != 3 or header[0].decode("ascii") != tracked[path] or header[1] != b"blob":
                raise ValueError(f"Git did not return the file {path} of {commit}")
            size = int(header[2])
            result[path] = output[end + 1:end + 1 + size]
            offset = end + 2 + size
        return result
    prefix = pin.source_directory + "/" if pin.source_directory else ""
    top = [path for path in tracked if "/" not in path and (_LEGAL_FILE.fullmatch(path) or path == "lakefile.toml")]
    read = contents(sorted({*top, *(path for path in tracked if path.startswith(prefix) and path.endswith(".lean"))}))
    if options is not None:
        found = lean_options(options)
    elif "lakefile.toml" in read:
        try:
            found = lean_options(tomllib.loads(read["lakefile.toml"].decode("utf-8")).get("leanOptions", {}))
        except (tomllib.TOMLDecodeError, UnicodeError, ValueError) as error:
            raise ValueError(f"Cannot read the Lean options of the lakefile.toml of {commit}: {error}") from error
    else:
        raise ValueError(f"The commit {commit} has no lakefile.toml to read Lean options from; give them")
    files = _closure_of({path[len(prefix):]: body for path, body in read.items()
                         if path.startswith(prefix) and path.endswith(".lean")}.get, pin, [])
    beside = {path: read[path] for path in top if path != "lakefile.toml"}
    target = library / EXTERNAL_DIRECTORY / pin.name
    if target.is_symlink() or (target.exists() and (not target.is_dir() or any(target.iterdir()))):
        raise ValueError(f"{target} exists already; a vendored package is written once")
    for relative, body in (*beside.items(), *files.items()):
        destination = target.joinpath(*relative.split("/"))
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(body)
    return dataclasses.replace(pin, lean_options=found, source_sha256=closure_sha256(files, found), vendored=True)


def package_record(pin: PackagePin) -> str:
    """What the managed repository records with the files of a vendored package: its pin."""
    return f"Vendored package {pin.name}\n\n" + json.dumps(pin.document(), indent=2, sort_keys=True) + "\n"


def _kept(hub, snapshots: dict[str, str]):
    """Reads what this instance keeps of a vendored package (bootstrap_cache.Kept)."""
    def read(pin: PackagePin) -> dict[str, bytes]:
        if pin.name not in snapshots:
            raise ValueError(f"This instance keeps no files of the vendored package {pin.name}")
        return {item["path"]: hub.blobs.get(item["sha256"])
                for item in read_snapshot(hub.blobs, snapshots[pin.name])}
    return read


def _repository_packages(hub, packages: tuple[PackagePin, ...]) -> dict[str, str]:
    """The vendored packages as a managed repository that exists already keeps them."""
    repository = hub._repository()
    commits = repository.package_commits()
    result = {}
    for pin in packages:
        if pin.vendored:
            if pin.name not in commits:
                raise ValueError(f"The managed repository keeps no files of the vendored package {pin.name}")
            result[pin.name] = repository.snapshot(commits[pin.name], hub.blobs)
    return result


def _store_packages(hub, packages: tuple[PackagePin, ...], snapshots: dict[str, str],
                    recorded: dict[str, str]) -> dict[str, str]:
    """Keep each vendored package on its branch of the managed repository: the commits, by name.
    A package this instance has recorded is only compared, and its branch must not have moved."""
    repository = hub._repository()
    kept = repository.package_commits()
    names = {pin.name for pin in packages if pin.vendored}
    if set(kept) - names:
        raise ValueError("The managed repository keeps packages that the lock does not name: "
                         + ", ".join(sorted(set(kept) - names)))
    result = {}
    for pin in packages:
        if not pin.vendored:
            continue
        if pin.name in recorded:
            if kept.get(pin.name) != recorded[pin.name]:
                raise ValueError(f"The managed repository no longer keeps the vendored package {pin.name} "
                                 "as this instance recorded it")
            result[pin.name] = recorded[pin.name]
        else:
            result[pin.name] = repository.store_package(hub.blobs, pin.name, snapshots[pin.name],
                                                        package_record(pin))
    return result


async def _environment(hub, cache: dict, previous: dict, progress: Progress) -> str:
    registry = ObjectRegistry(hub)
    executable = Path(cache["lean_executable"])
    # A retry may reuse the exact already-approved registration. It never
    # modifies an immutable record or adopts a worker-provided environment.
    old_id = previous.get("environment_artifact")
    if old_id:
        record, _ = await registry.get(old_id, "environment", approved=True)
        if (Path(record.lean_executable) != executable
                or record.lean_executable_sha256 != file_sha256(executable)
                or [root.path for root in record.library_roots] != cache["library_roots"]):
            raise ValueError("The prepared environment differs from the recorded instance environment")
        _progress(progress, "Verifying the previously registered compiler and dependencies.")
        await _validate_registered_environment(hub, record)
        return old_id
    _progress(progress, "Registering the exact compiler and shared prebuilt dependency manifests.")
    baseline = baseline_for(cache["pins"])
    packages = cache.get("packages", [])
    libraries = []
    for location in cache["library_roots"]:
        manifest = await asyncio.to_thread(library_manifest, Path(location))
        libraries.append(LibraryRoot(path=location, manifest_sha256=hub.blobs.put_json(manifest)))
    # Registration precedes every check, so the version is asked here; checks run in the Lean service.
    try:
        version = await asyncio.to_thread(lean_version, executable)
    except (EnvironmentUnavailable, OSError, subprocess.SubprocessError) as error:
        raise ValueError("The pinned Lean compiler could not report its version") from error
    record = EnvironmentRecord(
        name=(f"Pinned Lean {baseline.lean_version} and mathlib {baseline.mathlib_commit[:12]}"
              + (" with " + ", ".join(f"{item['name']} {item['commit'][:12]}" for item in packages)
                 if packages else ""))[:200],
        lean_executable=str(executable), lean_executable_sha256=file_sha256(executable),
        lake_executable_sha256=file_sha256(executable.with_name("lake" + executable.suffix)),
        lean_version=version, library_roots=libraries,
        local_execution="trusted-code-only",
        limits=ExecutionLimits(snapshot_files=MAX_SNAPSHOT_FILES, snapshot_bytes=MAX_SNAPSHOT_BYTES),
    )
    actor = Actor(role=Role.OPERATOR)
    staged = await registry.stage(record, actor, key="initialization:environment:" + digest(record.model_dump(mode="json")))
    await hub.execute(Command(name="artifact.accept", key="initialization:approve:" + staged["id"], payload={
        "artifact_id": staged["id"], "policy": "lean.environment@1", "verdict": "accepted",
        "details": {"scope": "Operator-requested pinned execution environment", "pins": baseline.pins(),
                    **({"packages": [{key: item[key] for key in ("name", "repository", "commit", "source_sha256",
                                                                 "vendored") if key in item}
                                     for item in packages]} if packages else {}),
                    "cache_receipt": cache["receipt_path"], "proof_accepted": False},
    }), actor)
    return staged["id"]


async def _validate_registered_environment(hub, record: EnvironmentRecord) -> None:
    """Explicit preparation rechecks content; ordinary admission remains cheap."""
    tooling = LeanTooling(record, hub.blobs)
    try:
        executable = await asyncio.to_thread(tooling.executable)
        version = await asyncio.to_thread(lean_version, executable)
    except (EnvironmentUnavailable, OSError, subprocess.SubprocessError):
        version = None
    if record.local_execution != "trusted-code-only" or version != record.lean_version:
        raise ValueError("The recorded environment cannot execute the pinned compiler")
    await tooling.library_paths()
    if not executable.with_name("lake" + executable.suffix).is_file():
        raise ValueError("The pinned Lean installation has no Lake executable")


REPLAY_RECORD = "initialization-replay.json"  # Beside the initialization record: what replay_initial reads.


async def _check_seed(hub, snapshot: str, environment_id: str, adopt: Sequence[Path] = ()) -> dict:
    """Build the initial Library, optionally adopting earlier outputs for the same source.
    Keep the inputs for replay_initial if the operator's setting defers the replay."""
    entries = validate_snapshot_sources(hub.blobs, snapshot)
    modules = snapshot_module_order(hub.blobs, entries)
    if not modules:
        return {"ok": True, "checked_module_count": 0, "proof_accepted": False}
    environment, _ = await ObjectRegistry(hub).get(environment_id, "environment", approved=True)
    checked = await lean_service.check(hub.root, environment, hub.blobs, snapshot=snapshot, modules=modules,
                                       lane="official", owner="operator", label="Initial Library", adopt=adopt,
                                       kernel_replay="replay_adopted" if adopt else "replay_initial")
    result = checked["compilation"] if checked["doctor"]["ok"] else {"ok": False, "doctor": checked["doctor"]}
    # The full report, with every module, goes beside the receipt, which must stay small: each
    # admission reads at most 1 MiB of it (require_ready), and the module names of a large Library
    # pass that alone.
    atomic_json(hub.state_dir / "initialization-check.json", result)
    if not result["ok"]:
        raise ValueError("Initial Library does not compile with the pinned environment; "
                         "see .task-based/initialization-check.json")
    found = {"ok": True, "checked_module_count": len(modules), "checked_modules_sha256": digest(modules),
             "report": "initialization-check.json", "proof_accepted": False,
             "scope": "Compilation of operator-supplied baseline; no synthetic mathematical acceptance"}
    if adopt:
        adoption = result.get("adoption") or {}
        found.update(adopted_builds=[str(item) for item in adopt], adopted_modules=adoption.get("approved", 0))
    if (result.get("kernel_replay") or {}).get("ok"):
        found["kernel_replay"] = "passed"
        # This retry may have completed a previously deferred replay.
        (hub.state_dir / REPLAY_RECORD).unlink(missing_ok=True)
    else:
        found["kernel_replay"] = "deferred"
        atomic_json(hub.state_dir / REPLAY_RECORD, {
            "format": 1, "state": "deferred", "snapshot": snapshot,
            "environment": environment.model_dump(mode="json"), "blobs": str(Path(hub.blobs.root).resolve())})
    return found


async def replay_initial(root: Path) -> dict[str, Any]:
    """Replay in the kernel the initial Library of an instance whose initial check deferred it.

    It asks the instance's Lean service for one official check of the frozen initial Library:
    nothing is compiled that is already built, and every module whose compiled bytes have not
    passed is replayed. It reads what the initial check wrote for it (REPLAY_RECORD) and needs
    neither the hub nor a stopped instance, so it may run while the instance works; a module an
    official build has replayed meanwhile is not replayed again."""
    path = initialization_path(root).with_name(REPLAY_RECORD)
    try:
        record = json.loads(path.read_text(encoding="utf-8"))
        environment = EnvironmentRecord.model_validate(record["environment"])
        snapshot, blobs = record["snapshot"], BlobStore(Path(record["blobs"]))
    except (OSError, ValueError, KeyError, TypeError) as error:
        raise ValueError("This instance has no kernel replay of its initial Library left to do: "
                         f"{path} cannot be read") from error
    modules = snapshot_module_order(blobs, validate_snapshot_sources(blobs, snapshot))
    checked = await lean_service.check(root, environment, blobs, snapshot=snapshot, modules=modules,
                                       lane="official", owner="operator",
                                       label="Kernel replay of the initial Library", kernel_replay="replay_deferred")
    result = checked["compilation"] if checked["doctor"]["ok"] else {"ok": False, "doctor": checked["doctor"]}
    atomic_json(path.with_name("initialization-replay-check.json"), result)
    replay = result.get("kernel_replay") or {}
    passed = result["ok"] and replay.get("ok") is True
    record.update(state="passed" if passed else "failed", checked_module_count=len(modules),
                  replayed_modules=len(replay.get("replayed_modules", [])),
                  previously_replayed_modules=len(replay.get("previously_replayed_modules", [])))
    if passed:
        record.pop("reason", None)
    else:
        record["reason"] = str(result.get("reason") or "see initialization-replay-check.json")
    atomic_json(path, record)
    summary = {key: value for key, value in record.items() if key != "environment"}
    if not passed:
        raise ValueError("The kernel replay of the initial Library did not pass: "
                         f"{record['reason']}; see {path.with_name('initialization-replay-check.json')}")
    return summary


def _same_lock(baseline: Baseline, packages: tuple[PackagePin, ...],
               other: tuple[Baseline, tuple[PackagePin, ...]]) -> bool:
    """Whether a lock names this environment; a lock may leave out what preparation computes
    (a package's options and content hash)."""
    def identity(pin: PackagePin):
        return (pin.name, pin.repository, pin.commit, pin.roots, pin.source_directory, pin.vendored)
    return (baseline == other[0] and [identity(pin) for pin in packages] == [identity(pin) for pin in other[1]]
            and all(theirs.source_sha256 in (None, ours.source_sha256)
                    and theirs.lean_options in (None, ours.lean_options)
                    for ours, theirs in zip(packages, other[1], strict=True)))


async def prepare_project(hub, *, from_library: Path | None = None, lean_lock: Path | None = None,
                          adopt: Sequence[Path] = (), progress: Progress = None) -> dict[str, Any]:
    """Prepare one stopped instance; ownership is held by the caller's ProjectOwner.

    The instance's Lean environment (seed_lock) is fixed together with its initial Library: the
    baseline and the complete package pins are written into the Library's lock file when it is
    captured, and later calls read them from the initialization record.

    `adopt`: Lake projects already built from the same sources, with the same toolchain and
    libraries. The check of the initial Library takes from them the compiled outputs of the
    modules they compiled from the same source, and compiles the others (lake_adopt.py). They are
    kept in the initialization record, so a later call goes on with them.
    """
    from .bootstrap_cache import prepare_cache, resolve_packages
    from .lake_adopt import check_projects

    if hub.config.domain != "lean":
        raise ValueError("Pinned dependency preparation requires a Lean project")
    if not hub.config.repository.enabled:
        raise ValueError("Pinned Lean initialization requires the managed repository")

    def quiet(c):
        checks = (
            "SELECT 1 FROM runs WHERE state='running'",
            "SELECT 1 FROM attempts WHERE ended_at IS NULL",
            "SELECT 1 FROM turn_intents WHERE state IN ('prepared','sending','bound','uncertain')",
            "SELECT 1 FROM helper_intents WHERE state IN ('prepared','running','uncertain')",
        )
        if any(c.execute(query).fetchone() for query in checks):
            raise ValueError("Stop and reconcile all execution before preparing this instance")
    await hub.db.call(quiet)
    previous = read_initialization(hub.root) or {}
    adopted = ([str(item) for item in check_projects(adopt)] if adopt
               else [str(item) for item in previous.get("adopted_builds") or []])
    source = str(from_library.expanduser().resolve()) if from_library is not None else previous.get("source_directory")
    if previous.get("initial_snapshot") and from_library is not None and source != previous.get("source_directory"):
        raise ValueError("An initial Library is already frozen; use a new instance for a different baseline")
    lock_path = str(lean_lock.expanduser().resolve()) if lean_lock is not None else previous.get("lean_lock")
    if previous.get("initial_snapshot"):
        baseline, packages = baseline_for(previous["pins"]), package_pins(previous.get("packages"))
        if lean_lock is not None and not _same_lock(baseline, packages, read_lock(lean_lock.expanduser().resolve())):
            raise ValueError("The Lean environment of this instance is already frozen; use a new instance "
                             "for another lock")
    else:
        baseline, packages = seed_lock(Path(source) if source else None, Path(lock_path) if lock_path else None)
    state = {**previous, "format": 1, "state": "preparing", "pins": baseline.pins(),
             "source_directory": source}
    if lock_path:
        state["lean_lock"] = lock_path
    if packages:
        state["packages"] = [pin.document() for pin in packages]
    if adopted:
        state["adopted_builds"] = adopted
    state.pop("error", None)
    atomic_json(initialization_path(hub.root), state)
    try:
        status = await hub.repository_status()
        snapshot = previous.get("initial_snapshot")
        # What this instance keeps of its vendored packages: a snapshot of each, by name.
        kept: dict[str, str] = dict(previous.get("package_snapshots") or {})
        vendored = any(pin.vendored for pin in packages)
        if snapshot is None:
            if status.get("initialized"):
                if from_library is not None:
                    raise ValueError("An existing managed repository cannot be replaced by --from-library")
                snapshot = await asyncio.to_thread(hub._repository().snapshot, status["head"], hub.blobs)
                if not isinstance(snapshot, str):
                    raise ValueError("Managed repository did not return an immutable source snapshot")
                validate_snapshot_sources(hub.blobs, snapshot)
                if vendored and not kept:
                    kept = await asyncio.to_thread(_repository_packages, hub, packages)
            else:
                if vendored and not kept:
                    _progress(progress, "Taking the vendored packages from beside the Library's sources.")
                    kept = await asyncio.to_thread(capture_packages, hub, Path(source) if source else None, packages)
                if packages:
                    # Before the Library is frozen, so that its lock names what was actually read:
                    # each package's options and the content hash of its closure.
                    _progress(progress, "Reading the pinned packages.")
                    packages = await resolve_packages(hub.root / ".dependencies", baseline=baseline,
                                                      packages=packages, progress=progress,
                                                      kept=_kept(hub, kept) if vendored else None)
                    state["packages"] = [pin.document() for pin in packages]
                snapshot = await asyncio.to_thread(capture_library, hub, Path(source) if source else None,
                                                   baseline, packages)
            state["initial_snapshot"] = snapshot
            if kept:
                state["package_snapshots"] = kept
            atomic_json(initialization_path(hub.root), state)
        else:
            # Verify retained bytes before provisioning or accepting readiness.
            read_snapshot(hub.blobs, snapshot)
        if not isinstance(snapshot, str):
            raise ValueError("The initial source snapshot is missing")
        _progress(progress, "Preparing the pinned dependency cache in this project instance.")
        cache = await prepare_cache(hub.root / ".dependencies", baseline=baseline, packages=packages,
                                    progress=progress, kept=_kept(hub, kept) if vendored else None)
        state["cache"] = cache
        if cache.get("packages"):
            # What was compiled, whatever path led here: the record names complete pins.
            state["packages"] = [pin.document() for pin in package_pins([
                {key: item[key] for key in PACKAGE_KEYS if key in item} for item in cache["packages"]])]
        environment_id = await _environment(hub, cache, previous, progress)
        state["environment_artifact"] = environment_id
        atomic_json(initialization_path(hub.root), state)
        if not previous.get("seed_check", {}).get("ok"):
            if adopted:
                _progress(progress, "Checking the initial Library against the prepared environment, taking the "
                                    f"compiled outputs of {len(adopted)} earlier build{'s' if len(adopted) > 1 else ''}.")
                state["seed_check"] = await _check_seed(hub, snapshot, environment_id, [Path(item) for item in adopted])
            else:
                _progress(progress, "Checking the initial Library against the prepared environment.")
                state["seed_check"] = await _check_seed(hub, snapshot, environment_id)
            atomic_json(initialization_path(hub.root), state)
        if status.get("initialized"):
            head = previous.get("initial_commit", status["head"])
            if previous.get("initial_commit") is None:
                current = await asyncio.to_thread(hub._repository().snapshot, status["head"], hub.blobs)
                if current != snapshot:
                    raise ValueError("Managed repository changed during interrupted initialization")
                if status.get("reconciliation_required"):
                    recorded = await hub.db.call(lambda c: bool(c.execute(
                        "SELECT 1 FROM events WHERE kind='repository.initialized'").fetchone()) or bool(c.execute(
                        "SELECT 1 FROM repository_publications").fetchone()) or bool(c.execute(
                        "SELECT 1 FROM library_edit_publications").fetchone()))
                    if recorded:
                        raise ValueError("Reconcile the existing public repository before preparing this instance")
                    # The initial Git commit may survive a rolled-back SQLite
                    # transaction. Only our exact frozen first tree may recover
                    # that initialization event; unrelated heads stay blocked.
                    result = await hub.execute(Command(name="repository.initialize",
                        key="initialization:repository:" + snapshot, payload={"snapshot": snapshot}),
                        Actor(role=Role.OPERATOR))
                    head = result["head"]
        else:
            result = await hub.execute(Command(name="repository.initialize", key="initialization:repository:" + snapshot,
                                               payload={"snapshot": snapshot}), Actor(role=Role.OPERATOR))
            head = result["head"]
        if vendored:
            # Beside the Library, never in it: each vendored package on its own branch.
            state["package_commits"] = await asyncio.to_thread(
                _store_packages, hub, packages, kept, dict(previous.get("package_commits") or {}))
        state.update(state="ready", initial_commit=head)
        atomic_json(initialization_path(hub.root), state)
        _progress(progress, "Initialization is ready. No workers were started.")
        return state
    except BaseException as error:
        state.update(state="failed", error=f"{type(error).__name__}: {error}")
        atomic_json(initialization_path(hub.root), state)
        raise
