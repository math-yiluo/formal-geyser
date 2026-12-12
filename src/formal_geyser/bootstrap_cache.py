"""Prepare one instance's pinned Lean/Mathlib cache before admitting workers.

Only this explicit bootstrap operation downloads or builds. Runtime readiness
checks use the small receipt, identities, and sentinels; content registration and
formal validation retain their separate full-manifest validation.
"""
from __future__ import annotations

import asyncio
import dataclasses
import hashlib
import json
import os
import re
import shutil
import tomllib
from collections.abc import Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import portalocker

from .bootstrap_pins import (
    DEFAULT_BASELINE,
    PACKAGE_KEYS,
    Baseline,
    Options,
    PackagePin,
    baseline_for,
    closure_sha256,
    lean_options,
    package_pin,
)
from .coordination.runtime.process import OwnedProcessHost
from .coordination.storage import atomic_write, collected, trusted_directory
from .lake_cache import drop_setup_files


def _directory(baseline: Baseline) -> str:
    """The cache directory of one baseline inside an instance's `.dependencies`."""
    return "lm-" + hashlib.sha256(baseline.cache_key.encode()).hexdigest()[:12]


_DIRECTORY = _directory(DEFAULT_BASELINE)
_OWNER = ".taskbased-checkout.json"
# One pinned package's closure: far above what a library's closure needs, far below a
# disk-filling mistake.
_PACKAGE_FILES = 60000
_PACKAGE_BYTES = 1024 * 1024 * 1024
_MAX_JSON = 1024 * 1024
_LOG_BYTES = 64 * 1024
_DISK_RESERVE = 2 * 1024 * 1024 * 1024
_SHA = re.compile(r"[0-9a-f]{40}\Z")
_NAME = re.compile(r"[A-Za-z][A-Za-z0-9_-]*\Z")
# What an instance keeps of a vendored package, read on request: its files by relative path.
Kept = Callable[[PackagePin], dict[str, bytes]]


class CacheError(ValueError):
    """The pinned instance cache cannot establish its exact ready state."""


class _Incomplete(CacheError):
    """An owned cache is missing an installation or prepared build artifact."""


@dataclass(frozen=True)
class _Result:
    returncode: int | None
    stdout: str = ""
    stderr: str = ""
    truncated: bool = False


def _path(path: Path) -> Path:
    path = Path(os.path.abspath(path.expanduser()))
    for item in (path, *path.parents):
        if trusted_directory(item):
            break  # The project root and its ancestors were verified once.
        if item.is_symlink():
            raise CacheError(f"Linked cache paths are unsupported: {item}")
    return path


def _read_json(path: Path) -> dict:
    path = _path(path)
    if not path.is_file():
        raise _Incomplete(f"Missing cache evidence: {path}")
    if path.stat().st_size > _MAX_JSON:
        raise CacheError(f"Oversized cache evidence: {path}")
    try:
        data = json.loads(path.read_bytes())
    except (ValueError, UnicodeError) as error:
        raise CacheError(f"Invalid cache evidence: {path}") from error
    if not isinstance(data, dict):
        raise CacheError(f"Cache evidence must be a JSON object: {path}")
    return data


def _write_json(path: Path, value: dict) -> None:
    path = _path(path)
    body = (json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode()
    if len(body) > _MAX_JSON:
        raise CacheError("Cache evidence exceeds its retained size limit")
    atomic_write(path, body, prefix=".bootstrap-")


def _owner(baseline: Baseline) -> dict:
    return {"schema_version": 1, "cache_key": baseline.cache_key, "pins": baseline.pins()}


@asynccontextmanager
async def _cache_lock(path: Path):
    # Nonblocking attempts keep cancellation and progress handling responsive;
    # the lock has no build-duration deadline and is released on process exit.
    with _path(path).open("a+b") as stream:
        while True:
            try:
                portalocker.lock(stream, portalocker.LOCK_EX | portalocker.LOCK_NB)
                break
            except portalocker.exceptions.LockException:
                await asyncio.sleep(0.1)
        try:
            yield
        finally:
            portalocker.unlock(stream)


async def _run(argv: list[str], *, cwd: Path, env: dict[str, str], stdin: bytes | None = None) -> _Result:
    """Run a native argv with owned process cleanup and bounded retained tails.

    Builds have no deadline. Verbose output is drained continuously rather than
    terminating an otherwise successful build when its log becomes large.
    """
    _check_disk_space(cwd)
    host = await OwnedProcessHost.start(argv, cwd=cwd, env=env, max_frame_bytes=1048576)
    tails = [bytearray(), bytearray()]
    truncated = False

    async def read(stream, index):
        nonlocal truncated
        while chunk := await stream.read(8192):
            tails[index].extend(chunk)
            if len(tails[index]) > _LOG_BYTES:
                del tails[index][:-_LOG_BYTES]
                truncated = True

    async def feed():
        try:
            if stdin is not None:
                host.stdin.write(stdin)
                await host.stdin.drain()
            host.stdin.close()
        except (BrokenPipeError, ConnectionResetError):
            pass

    jobs = [asyncio.create_task(read(host.stdout, 0)), asyncio.create_task(read(host.stderr, 1)),
            asyncio.create_task(feed()), asyncio.create_task(host.process.wait())]
    async def disk_space():
        while True:
            await asyncio.sleep(2)
            _check_disk_space(cwd)
    disk = asyncio.create_task(disk_space())
    try:
        # A leaked descendant must not keep pipe readers alive indefinitely once
        # the actual command has ended; stop the owned tree before collecting.
        done, _ = await asyncio.wait({jobs[-1], disk}, return_when=asyncio.FIRST_COMPLETED)
        if disk in done:
            disk.result()
        stopped = await host.stop(grace=0.1)
        await asyncio.gather(*jobs)
        if not stopped.tree_quiet or stopped.forced:
            raise CacheError("Cache command left running descendants; readiness was not recorded")
    finally:
        async def clean():
            try:
                await host.stop(grace=0.1)
            finally:
                for job in [*jobs, disk]:
                    if not job.done():
                        job.cancel()
                await asyncio.gather(*jobs, disk, return_exceptions=True)
        await collected(asyncio.create_task(clean()))
    return _Result(host.process.returncode, tails[0].decode("utf-8", errors="replace"),
                   tails[1].decode("utf-8", errors="replace"), truncated)


def _check_disk_space(directory: Path) -> None:
    if shutil.disk_usage(directory).free < _DISK_RESERVE:
        raise CacheError("Dependency preparation stopped with less than 2 GiB free disk space; "
                         "free space and retry. Existing downloads are retained and no readiness is granted.")


def _environment(directory: Path, baseline: Baseline) -> dict[str, str]:
    excluded = ("LEAN_", "LAKE_", "MATHLIB_", "GIT_")
    environment = {key: value for key, value in os.environ.items()
                   if not key.upper().startswith(excluded) and key.upper() != "ELAN_TOOLCHAIN"}
    environment.update({"ELAN_TOOLCHAIN": baseline.lean_toolchain, "NO_COLOR": "1",
        "MATHLIB_CACHE_DIR": str(directory / "ltar"), "LAKE_CACHE_DIR": str(directory / "lake-cache"),
        "XDG_CACHE_HOME": str(directory / "downloads"), "GIT_TERMINAL_PROMPT": "0",
        "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_SYSTEM": os.devnull, "GIT_CONFIG_COUNT": "0", "GCM_INTERACTIVE": "Never"})
    return environment


class _Preparation:
    def __init__(self, directory: Path, progress: Callable[[str], Any] | None,
                 baseline: Baseline = DEFAULT_BASELINE):
        self.directory = directory
        self.progress = progress
        self.baseline = baseline
        self.environment = _environment(directory, baseline)
        self.git = self.executable("git")

    @staticmethod
    def executable(name: str) -> str:
        value = shutil.which(name)
        if value is None:
            raise CacheError(f"Install {name} before preparing the Lean cache")
        return str(Path(value).resolve())

    def notify(self, message: str) -> None:
        if self.progress is not None:
            self.progress(message)

    async def command(self, argv: list[str], *, cwd: Path | None = None,
                      env: dict[str, str] | None = None, stdin: bytes | None = None,
                      check: bool = True) -> _Result:
        result = await _run(argv, cwd=cwd or self.directory, env=env or self.environment, stdin=stdin)
        _write_json(self.directory / "last-command.json", {
            "argv": argv, "returncode": result.returncode, "stdout": result.stdout[-_LOG_BYTES:],
            "stderr": result.stderr[-_LOG_BYTES:], "truncated": result.truncated})
        if check and result.returncode != 0:
            raise CacheError(f"Cache command failed ({Path(argv[0]).name}); "
                             f"see {self.directory / 'last-command.json'}: {result.stderr[-2000:]}")
        return result

    async def git_command(self, root: Path, *args: str, check: bool = True) -> _Result:
        return await self.command([self.git, "-c", "core.autocrlf=false",
            "-c", f"core.hooksPath={self.directory / 'empty-hooks'}", "-c", "maintenance.auto=false",
            "-c", "gc.auto=0", "-c", "protocol.file.allow=never", "-C", str(root), *args], check=check)

    async def checkout(self, root: Path, url: str, commit: str) -> None:
        root = _path(root)
        marker = {"schema_version": 1, "url": url, "commit": commit}
        if root.exists() and not (root / _OWNER).exists() and any(root.iterdir()):
            raise CacheError(f"Refusing an unowned dependency directory: {root}")
        root.mkdir(parents=True, exist_ok=True)
        if (root / _OWNER).exists():
            if _read_json(root / _OWNER) != marker:
                raise CacheError(f"Dependency checkout ownership or pins changed: {root}")
        else:
            _write_json(root / _OWNER, marker)
        if not (root / ".git").exists():
            await self.git_command(root, "init", "--quiet")
        if not _path(root / ".git").is_dir():
            raise CacheError(f"Expected an owned ordinary Git checkout: {root}")
        remote = await self.git_command(root, "remote", "get-url", "origin", check=False)
        if remote.returncode != 0:
            await self.git_command(root, "remote", "add", "origin", url)
        elif remote.stdout.strip() != url:
            raise CacheError(f"Dependency repository URL changed: {root}")
        head = await self.git_command(root, "rev-parse", "--verify", "HEAD", check=False)
        if head.returncode == 0:
            if head.stdout.strip() != commit:
                raise CacheError(f"Dependency HEAD differs from its pinned commit: {root}")
        else:
            present = await self.git_command(root, "cat-file", "-e", commit + "^{commit}", check=False)
            if present.returncode != 0:
                self.notify("Fetching pinned source: " + root.name)
                await self.git_command(root, "fetch", "--no-tags", "--depth=1", "origin", commit)
            await self.git_command(root, "checkout", "--quiet", "--detach", commit)
        await self.check_checkout(root, url, commit)

    async def check_checkout(self, root: Path, url: str, commit: str) -> None:
        if (await self.git_command(root, "rev-parse", "HEAD")).stdout.strip() != commit:
            raise CacheError(f"Dependency commit changed: {root}")
        if (await self.git_command(root, "remote", "get-url", "origin")).stdout.strip() != url:
            raise CacheError(f"Dependency repository changed: {root}")
        if _path(root / ".git/HEAD").read_text(encoding="ascii").strip() != commit:
            raise CacheError(f"Dependency checkout is not detached at its exact pin: {root}")
        status = (await self.git_command(root, "status", "--porcelain", "--untracked-files=all")).stdout
        if any(line and line != "?? " + _OWNER for line in status.splitlines()):
            raise CacheError(f"Pinned dependency contains modified tracked source: {root}")

    async def toolchain(self, previous: dict | None = None) -> tuple[Path, Path]:
        self.notify("Resolving the exact Lean toolchain")
        if previous and Path(previous["lean_executable"]).is_file() and Path(previous["lake_executable"]).is_file():
            lean, lake = Path(previous["lean_executable"]), Path(previous["lake_executable"])
        else:
            elan = self.executable("elan")
            local = {**self.environment, "ELAN_HOME": str(self.directory / "elan")}
            environments = [local, self.environment] if (self.directory / "elan").exists() else [self.environment]
            result = _Result(1)
            for environment in environments:
                # `elan which` can INSTALL an absent override implicitly. The
                # explicit run form without --install is a read-only probe.
                result = await self.command([elan, "run", self.baseline.lean_toolchain, "lean", "--print-prefix"],
                                            env=environment, check=False)
                if result.returncode == 0:
                    break
            # New toolchain downloads stay with this instance; never change the
            # user's default, override, or global Elan installation.
            if result.returncode != 0:
                await self.command([elan, "toolchain", "install", self.baseline.lean_toolchain], env=local)
                result = await self.command([elan, "run", self.baseline.lean_toolchain, "lean", "--print-prefix"],
                                            env=local)
            prefix = Path(result.stdout.strip())
            if not prefix.is_absolute():
                raise CacheError("Elan did not return an absolute toolchain installation")
            lean = (prefix / "bin" / "lean").resolve()
            lake = lean.with_name("lake")
        if not lean.is_absolute() or not lean.is_file() or not lake.is_file():
            raise CacheError("Elan did not resolve the real Lean/Lake toolchain executables")
        await self.check_lean(lean)
        self.environment["PATH"] = str(lean.parent) + os.pathsep + self.environment.get("PATH", "")
        self.environment["LEAN_SYSROOT"] = str(lean.parent.parent)
        return lean, lake

    async def check_lean(self, lean: Path) -> None:
        actual = (await self.command([str(lean), "--githash"])).stdout.strip()
        if actual != self.baseline.lean_commit:
            raise CacheError(f"Lean commit must be {self.baseline.lean_commit}, observed {actual!r}")

    async def import_mathlib(self, lean: Path, roots: list[str], also: Sequence[Sequence[str]] = ()) -> bool:
        """Whether Mathlib imports, and the roots of each pinned package (`also`: one list a package).

        Each package is imported by itself, not beside the whole of Mathlib. Its modules were each
        compiled against the Mathlib modules they import, and nothing says that all of them can
        be imported beside every module of Mathlib: two libraries may declare one name, and a
        package may declare a name that a Mathlib module it does not import declares too. A Library
        module that imports both is refused by the compiler, as any module with such imports is."""
        self.notify("Checking a full Mathlib import with the pinned Lean executable" if not also else
                    f"Checking the import of Mathlib, and of the modules of {len(also)} "
                    f"package{'s' if len(also) > 1 else ''}")
        environment = {**self.environment, "LEAN_PATH": os.pathsep.join(roots)}
        # No -o and no source file: this check cannot add build artifacts to the
        # registered roots, including when rechecking a previously ready cache.
        for modules in (["Mathlib"], *also):
            result = await self.command([str(lean), "--stdin"], env=environment,
                                        stdin="".join(f"import {module}\n" for module in modules).encode(),
                                        check=False)
            if result.returncode != 0:
                return False
        return True

    async def read_package(self, pin: PackagePin, libraries: list[str], kept: Kept | None = None
                           ) -> tuple[PackagePin, Path, Path, dict[str, bytes]]:
        """Read the closure of one pinned package's roots: the pin completed with the options it is
        compiled with and the content hash of that closure, its directory in this cache, the
        directory its modules start in, and the closure's files. A pin naming another hash is refused.

        A fetched package is checked out here. A vendored one is read from what the instance keeps
        of it (`kept`), and nothing is written."""
        checkout = _path(self.directory / "packages" / pin.name)
        _path(checkout.parent).mkdir(exist_ok=True)
        if pin.vendored:
            return pin, checkout, checkout, _vendored(pin, libraries, kept)[0]
        await self.checkout(checkout, pin.repository, pin.commit)
        source = checkout.joinpath(*pin.source_directory.split("/")) if pin.source_directory else checkout
        options = pin.lean_options if pin.lean_options is not None else _package_options(checkout, pin.name)
        files = _closure(source, pin, libraries)
        sha = closure_sha256(files, options)
        if pin.source_sha256 is not None and pin.source_sha256 != sha:
            raise CacheError(f"Package {pin.name}: the closure of its roots at {pin.commit} hashes to {sha}, "
                             f"not to the locked source_sha256 {pin.source_sha256}")
        return dataclasses.replace(pin, lean_options=options, source_sha256=sha), checkout, source, files

    async def package(self, pin: PackagePin, lake: Path, libraries: list[str],
                      kept: Kept | None = None) -> dict[str, Any]:
        """Read one pinned package and compile the import closure of its roots against the
        libraries prepared so far; its entry in the receipt.

        The package's Lake configuration is not loaded: the closure is copied into a workspace
        of this module's making (_package_workspace), so nothing is written into the checkout
        and nothing of the package runs but the elaboration of its sources. A vendored package
        has no checkout: its files are written out where one would be, for those who read sources.
        """
        if pin.vendored:
            checkout = source = _path(self.directory / "packages" / pin.name)
            _path(checkout.parent).mkdir(exist_ok=True)
            files, beside = _vendored(pin, libraries, kept)
            _write_vendored(checkout, pin, files, beside)
        else:
            pin, checkout, source, files = await self.read_package(pin, libraries)
        options, sha = pin.lean_options or (), pin.source_sha256
        workspace = _path(self.directory / "package-builds" / pin.name)
        output = workspace / ".lake/build/lib/lean"
        built = {"schema_version": 1, "commit": pin.commit, "source_sha256": sha, "libraries": libraries,
                 "lean_commit": self.baseline.lean_commit}
        marker = workspace / "built.json"

        def compiled() -> bool:
            return all((output / (root.replace(".", "/") + ".olean")).is_file() for root in pin.roots)
        if not (marker.is_file() and _read_json(marker) == built and compiled()):
            # Before hours of compiling: what the closure imports and nothing provides. The compiler
            # would say so only at the module that imports it, which Lake may reach last.
            missing = await asyncio.to_thread(_unprovided, files, libraries)
            if missing:
                module, importer = sorted(missing.items())[0]
                raise CacheError(
                    f"Package {pin.name}: {len(missing)} imported module{'s are' if len(missing) > 1 else ' is'} "
                    f"provided by nothing, neither the package's files nor the toolchain nor a prepared library; "
                    f"the first is {module}, imported by {importer}. A module that the package keeps under "
                    "another directory of its repository is not in the closure read from its source directory")
            self.notify(f"Compiling {len(files)} modules of package {pin.name} (no time limit)")
            _package_workspace(workspace, files, options, libraries)
            try:
                await self.command([str(lake), "--no-cache", "build", *("+" + root + ":olean" for root in pin.roots)],
                                   cwd=workspace)
            finally:
                # Lake's setup files of the modules it compiled: megabytes each, never read again.
                await asyncio.to_thread(drop_setup_files, workspace)
            if not compiled():
                raise CacheError(f"Package {pin.name}: Lake reported success without compiling every root; "
                                 f"see {self.directory / 'last-command.json'}")
            _write_json(marker, built)
        if not pin.vendored:
            await self.check_checkout(checkout, pin.repository, pin.commit)
        return {"name": pin.name, "repository": pin.repository, "commit": pin.commit, "roots": list(pin.roots),
                "source_directory": pin.source_directory, "lean_options": dict(options), "source_sha256": sha,
                **({"vendored": True} if pin.vendored else {}),
                "modules": len(files), "checkout": str(checkout), "source_root": str(source),
                "library_root": str(output)}


def _package_options(checkout: Path, name: str) -> Options:
    """The Lean options of a package's own `lakefile.toml`, read as data; a package configured in
    Lean must have them named in the lock, since its configuration is not run."""
    path = _path(checkout / "lakefile.toml")
    if not path.is_file():
        raise CacheError(f"Package {name} has no lakefile.toml to read its Lean options from; "
                         "name them in the lock (lean_options, possibly empty)")
    if path.stat().st_size > _MAX_JSON:
        raise CacheError(f"Package {name}: oversized lakefile.toml")
    try:
        document = tomllib.loads(path.read_text(encoding="utf-8"))
        return lean_options(document.get("leanOptions", {}))
    except (tomllib.TOMLDecodeError, UnicodeError, ValueError) as error:
        raise CacheError(f"Package {name}: cannot read the Lean options of its lakefile.toml: {error}") from error


_TOOLCHAIN_MODULES = frozenset({"Init", "Lean", "Std", "Lake"})


def _unprovided(files: dict[str, bytes], libraries: list[str]) -> dict[str, str]:
    """The modules that a package's closure imports and that nothing provides, each with one module
    that imports it: no file of the closure, no module of the toolchain (by its first name), and
    no compiled module of a library prepared so far.

    The closure is read among the files under the pin's source directory, and an import with no
    file there is taken to be another library's (_closure_of). When it is nobody's (the package
    keeps the module under another directory, or the files kept of it lack it), the compiler says
    so only when Lake reaches a module that imports it. This is asked once before the compile,
    when the libraries a package is compiled against are all there.
    """
    from .mathematical_artifacts import module_imports

    missing: dict[str, str] = {}
    provided: dict[str, bool] = {}
    for relative, body in files.items():
        for module in module_imports(body.decode("utf-8-sig")):
            path = module.replace(".", "/")
            if path + ".lean" in files or module.split(".", 1)[0] in _TOOLCHAIN_MODULES or module in missing:
                continue
            if module not in provided:
                provided[module] = any((Path(root) / (path + ".olean")).is_file() for root in libraries)
            if not provided[module]:
                missing[module] = relative[:-5].replace("/", ".")
    return missing


def _closure(source: Path, pin: PackagePin, libraries: list[str]) -> dict[str, bytes]:
    """The source files of the import closure of a pin's roots inside its checkout (_closure_of)."""
    def read(relative: str) -> bytes | None:
        path = _path(source.joinpath(*relative.split("/")))
        return path.read_bytes() if path.is_file() else None
    return _closure_of(read, pin, libraries)


def _closure_of(read: Callable[[str], bytes | None], pin: PackagePin, libraries: list[str]) -> dict[str, bytes]:
    """The import closure of a pin's roots among the files that `read` finds, by relative path.

    An imported module with no file in the package belongs to Mathlib or to a library prepared
    before; the compiler says so if it belongs to none. A module that such a library already
    provides is refused: two compiled files of one module name cannot both be imported.
    """
    from .mathematical_artifacts import module_imports
    from .paths import relative_path

    files: dict[str, bytes] = {}
    total = 0
    pending = list(pin.roots)
    while pending:
        module = pending.pop()
        relative = module.replace(".", "/") + ".lean"
        if relative in files:
            continue
        try:
            body = read(relative_path(relative))
        except ValueError as error:
            if isinstance(error, CacheError):
                raise
            body = None  # Not a portable module path, so not a file this closure may contain.
        if body is None:
            if module in pin.roots:
                raise CacheError(f"Package {pin.name} has no module {module} at {pin.commit}")
            continue
        total += len(body)
        if len(files) >= _PACKAGE_FILES or total > _PACKAGE_BYTES:
            raise CacheError(f"Package {pin.name}: the closure of its roots exceeds the package envelope")
        files[relative] = body
        try:
            pending.extend(module_imports(body.decode("utf-8-sig")))
        except (ValueError, UnicodeDecodeError) as error:
            raise CacheError(f"Package {pin.name}: cannot read the imports of {module}: {error}") from error
    for relative in files:
        for root in libraries:
            if (Path(root) / (relative[:-5] + ".olean")).is_file():
                raise CacheError(f"Package {pin.name} and the library at {root} both provide the module "
                                 f"{relative[:-5].replace('/', '.')}")
    return files


def _vendored(pin: PackagePin, libraries: list[str], kept: Kept | None
              ) -> tuple[dict[str, bytes], dict[str, bytes]]:
    """A vendored package as the instance keeps it: the closure of its roots, and the files kept
    beside it (its license and notice). The Lean files kept must be exactly that closure, and
    hash, with the pin's options, to the pin's `source_sha256`."""
    from .paths import relative_path

    if kept is None or pin.lean_options is None or pin.source_sha256 is None:
        raise CacheError(f"Package {pin.name} is vendored: it is read from the files the instance keeps of it, "
                         "under the options and the hash of its pin, and one of these is missing here")
    stored = kept(pin)
    sources = {path: body for path, body in stored.items() if path.endswith(".lean")}
    beside = {path: body for path, body in stored.items() if path not in sources}
    for path in beside:
        try:
            plain = "/" not in relative_path(path) and path != _OWNER
        except ValueError:
            plain = False
        if not plain:
            raise CacheError(f"Package {pin.name}: {path!r} is kept with it and is neither a module nor a "
                             "file at its top")
    files = _closure_of(sources.get, pin, libraries)
    outside = sorted(set(sources) - set(files))
    if outside:
        raise CacheError(f"Package {pin.name}: {len(outside)} Lean files kept with it are outside the import "
                         f"closure of its roots, the first {outside[0]}")
    sha = closure_sha256(files, pin.lean_options)
    if sha != pin.source_sha256:
        raise CacheError(f"Package {pin.name}: the files kept of it hash to {sha}, not to the locked "
                         f"source_sha256 {pin.source_sha256}")
    return files, beside


def _vendored_owner(repository: str, commit: str, sha: str) -> dict:
    """The marker of a directory into which this module wrote a vendored package's files."""
    return {"schema_version": 1, "url": repository, "commit": commit, "vendored": True, "source_sha256": sha}


def _write_vendored(directory: Path, pin: PackagePin, files: dict[str, bytes], beside: dict[str, bytes]) -> None:
    """Write a vendored package's files where a fetched package's checkout would be.

    The directory is there complete or not at all: it is written beside its place and renamed
    into it, so a run that is stopped leaves nothing that the next one cannot replace. What
    stood there before is replaced only if this module made it for this package: these files,
    or a checkout of the same commit of the same repository.
    """
    marker = _vendored_owner(pin.repository, pin.commit, pin.source_sha256 or "")
    replaced, fresh = (directory.with_name(directory.name + suffix) for suffix in (".replaced", ".writing"))
    for leftover in (replaced, fresh):  # Made here only, and no package is named with a dot.
        if leftover.exists():
            shutil.rmtree(leftover)
    if directory.exists():
        owner = _read_json(directory / _OWNER) if (directory / _OWNER).is_file() else None
        if (owner not in (marker, {"schema_version": 1, "url": pin.repository, "commit": pin.commit})
                and any(directory.iterdir())):
            raise CacheError(f"Refusing a dependency directory that is not this vendored package's: {directory}")
        directory.rename(replaced)
        shutil.rmtree(replaced)
    fresh.mkdir()
    _write_json(fresh / _OWNER, marker)
    for relative, body in (*beside.items(), *files.items()):
        target = fresh.joinpath(*relative.split("/"))
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(body)
    fresh.rename(directory)


def _toml(value: Any) -> str:
    return "true" if value is True else "false" if value is False else json.dumps(value, ensure_ascii=False)


def _package_workspace(workspace: Path, files: dict[str, bytes], options: Options, libraries: list[str]) -> None:
    """Write the Lake workspace in which one package's closure is compiled.

    As in lake_build._synchronize: the sources are this workspace's own copies, and each library
    prepared so far is an empty local package exposing its compiled files, so Lake neither loads
    another project's configuration nor has anything to build outside the closure.
    """
    if workspace.exists():
        shutil.rmtree(workspace)
    source = workspace / "source"
    for relative, body in files.items():
        target = source.joinpath(*relative.split("/"))
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(body)
    roots = sorted(relative[:-5].replace("/", ".") for relative in files)
    config = 'name = "PinnedPackage"\nsrcDir = "source"\n'
    if options:
        config += "\n[leanOptions]\n" + "".join(f"{name} = {_toml(value)}\n" for name, value in options)
    config += f'\n[[lean_lib]]\nname = "PinnedPackageSources"\nroots = {json.dumps(roots)}\n'
    packages = []
    for index, library in enumerate(libraries):
        name = f"PinnedPrebuilt{index}"
        stub = workspace / ".prebuilt" / str(index)
        stub.mkdir(parents=True, exist_ok=True)
        (stub / "lakefile.toml").write_text(
            f'name = "{name}"\nbuildDir = "."\nleanLibDir = {json.dumps(Path(library).as_posix())}\n', encoding="utf-8")
        config += f'\n[[require]]\nname = "{name}"\npath = ".prebuilt/{index}"\n'
        packages.append({"name": name, "type": "path", "dir": f".prebuilt/{index}", "scope": "",
                         "inherited": False, "configFile": "lakefile.toml"})
    (workspace / "lakefile.toml").write_text(config, encoding="utf-8")
    (workspace / "lake-manifest.json").write_text(json.dumps({
        "version": "1.1.0", "name": "PinnedPackage", "lakeDir": ".lake", "packagesDir": ".lake/packages",
        "packages": packages}), encoding="utf-8")


def _manifest(root: Path) -> tuple[str, list[dict[str, str]]]:
    path = _path(root / "lake-manifest.json")
    document = _read_json(path)
    if document.get("packagesDir") != ".lake/packages" or document.get("lakeDir", ".lake") != ".lake":
        raise CacheError("The pinned Mathlib manifest uses an unexpected cache layout")
    packages = document.get("packages")
    if not isinstance(packages, list) or len(packages) > 100:
        raise CacheError("The pinned Mathlib dependency manifest is malformed")
    result = []
    seen = set()
    for item in packages:
        if not isinstance(item, dict):
            raise CacheError("The pinned manifest contains a malformed dependency")
        name, url, revision = item.get("name"), item.get("url"), item.get("rev")
        if (not isinstance(name, str) or _NAME.fullmatch(name) is None or name.casefold() in seen
                or not isinstance(url, str) or re.fullmatch(r"https://github\.com/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", url) is None
                or not isinstance(revision, str) or _SHA.fullmatch(revision) is None
                or item.get("type") != "git" or item.get("subDir") not in (None, "")):
            raise CacheError("Dependencies must have unique portable names and exact HTTPS Git commits")
        seen.add(name.casefold())
        source = _path(root / ".lake/packages" / name)
        result.append({"name": name, "url": url, "commit": revision, "source_root": str(source),
                       "library_root": str(source / ".lake/build/lib/lean")})
    return hashlib.sha256(path.read_bytes()).hexdigest(), result


def _sentinels(roots: list[str]) -> list[dict[str, Any]]:
    result = []
    for index, value in enumerate(roots):
        root = _path(Path(value))
        if not root.is_dir():
            raise _Incomplete(f"Missing prebuilt library root: {root}")
        sentinel = root / "Mathlib.olean" if index == 0 else next(root.rglob("*.olean"), None)
        if sentinel is None or not _path(sentinel).is_file() or sentinel.stat().st_size <= 0:
            raise _Incomplete(f"Missing compiled library artifacts: {root}")
        result.append({"path": str(sentinel), "size": sentinel.stat().st_size})
    return result


def _available_library_roots(mathlib: Path, dependencies: list[dict[str, str]]) -> list[str]:
    """Use built import roots; a locked build-only package need not have oleans.

    Keep Mathlib first even before its artifacts exist so the real import check
    diagnoses missing Mathlib. The final sentinel check requires its own olean.
    """
    roots = [str(mathlib / ".lake/build/lib/lean")]
    for dependency in dependencies:
        root = _path(Path(dependency["library_root"]))
        if root.is_dir() and any(path.is_file() and path.stat().st_size > 0
                                 for path in root.rglob("*.olean")):
            roots.append(str(root))
    return roots


def _package_identity(item: dict) -> dict:
    """What of a package's receipt entry or lock entry says which package it is, and whether its
    files are fetched or kept by the instance."""
    return {**{key: item.get(key) or ("" if key == "source_directory" else None)
               for key in ("name", "repository", "commit", "roots", "source_directory")},
            "vendored": item.get("vendored") is True}


def validate_cache(receipt: dict) -> dict:
    """Validate small immutable identities and presence, without builds or hashing libraries.

    This is a readiness gate, not a replacement for the environment's registered
    full content manifests. Call prepare_cache explicitly for a real import check.
    """
    try:
        baseline = baseline_for(receipt.get("pins")) if isinstance(receipt, dict) else None
    except ValueError:
        baseline = None
    if baseline is None or receipt.get("schema_version") != 1:
        raise CacheError("Cache receipt pins or schema differ from the supported baselines")
    try:
        directory = _path(Path(receipt["cache_directory"]))
        if not Path(receipt["cache_directory"]).is_absolute():
            raise CacheError("Cache directory must be absolute")
        if receipt["receipt_path"] != str(directory / "ready.json"):
            raise CacheError("Cache receipt path differs from its owned directory")
        if _read_json(directory / "owner.json") != _owner(baseline):
            raise CacheError("Cache owner identity changed")
        if _read_json(directory / "ready.json") != receipt:
            raise CacheError("The saved ready receipt differs from the requested cache")
        mathlib = _path(directory / "mathlib")
        if receipt["mathlib_directory"] != str(mathlib):
            raise CacheError("Mathlib directory differs from the owned cache")
        manifest_sha, dependencies = _manifest(mathlib)
        if receipt["manifest_sha256"] != manifest_sha or receipt["dependencies"] != dependencies:
            raise CacheError("The locked Mathlib dependency manifest changed")
        packages = receipt.get("packages", [])
        if not isinstance(packages, list) or ("packages" in receipt and not packages):
            raise CacheError("The recorded packages are malformed")
        for item in packages:
            try:
                pin = package_pin({key: value for key, value in item.items() if key in PACKAGE_KEYS})
            except (ValueError, AttributeError) as error:
                raise CacheError(f"A recorded package pin is malformed: {error}") from error
            checkout = _path(directory / "packages" / pin.name)
            source = (checkout.joinpath(*pin.source_directory.split("/"))
                      if pin.source_directory and not pin.vendored else checkout)
            if (item.get("checkout") != str(checkout) or item.get("source_root") != str(source)
                    or item.get("library_root") != str(directory / "package-builds" / pin.name / ".lake/build/lib/lean")
                    or pin.source_sha256 is None or pin.lean_options is None or type(item.get("modules")) is not int):
                raise CacheError(f"The recorded paths of package {pin.name} differ from the owned cache")
        sources = [str(mathlib), *(item["source_root"] for item in dependencies),
                   *(item["source_root"] for item in packages)]
        candidates = [str(mathlib / ".lake/build/lib/lean"), *(item["library_root"] for item in dependencies),
                      *(item["library_root"] for item in packages)]
        roots = receipt["library_roots"]
        if (receipt["source_roots"] != sources or not isinstance(roots, list) or not roots
                or roots[0] != candidates[0] or roots != [root for root in candidates if root in roots]
                or any(item["library_root"] not in roots for item in packages)):
            raise CacheError("The recorded source/library roots differ from the pinned lock")
        for item in packages:
            if item.get("vendored") and _read_json(Path(item["checkout"]) / _OWNER) != _vendored_owner(
                    item["repository"], item["commit"], item["source_sha256"]):
                raise CacheError(f"The files written out of the vendored package {item['name']} changed owner")
        for root, url, commit in [(mathlib, baseline.mathlib_repository, baseline.mathlib_commit), *(
                (Path(item["source_root"]), item["url"], item["commit"]) for item in dependencies), *(
                (Path(item["checkout"]), item["repository"], item["commit"]) for item in packages
                if not item.get("vendored"))]:
            if _read_json(root / _OWNER) != {"schema_version": 1, "url": url, "commit": commit}:
                raise CacheError("Pinned checkout ownership changed")
            head = _path(root / ".git/HEAD")
            if not head.is_file():
                raise _Incomplete(f"Missing dependency Git identity: {root}")
            if head.read_text(encoding="ascii").strip() != commit:
                raise CacheError(f"Dependency HEAD differs from its exact detached pin: {root}")
        if _path(mathlib / "lean-toolchain").read_text(encoding="utf-8").strip() != baseline.lean_toolchain:
            raise CacheError("Mathlib requires a different Lean toolchain")
        for field in ("lean_executable", "lake_executable"):
            executable = _path(Path(receipt[field]))
            if not Path(receipt[field]).is_absolute() or not executable.is_file():
                raise _Incomplete(f"Missing pinned executable: {field}")
        if Path(receipt["lean_executable"]).parent != Path(receipt["lake_executable"]).parent:
            raise CacheError("Lean and Lake must come from the same real toolchain")
        sentinels = receipt["sentinels"]
        if not isinstance(sentinels, list) or len(sentinels) != len(roots):
            raise CacheError("Incomplete library sentinel identities")
        for root_value, item in zip(roots, sentinels, strict=True):
            sentinel = _path(Path(item["path"]))
            if (not sentinel.is_relative_to(root_value) or sentinel.suffix != ".olean"
                    or type(item["size"]) is not int or item["size"] <= 0):
                raise CacheError("Invalid compiled library sentinel")
            if not sentinel.is_file() or sentinel.stat().st_size != item["size"]:
                raise _Incomplete(f"Missing or changed prepared library artifact: {sentinel}")
        if Path(sentinels[0]["path"]) != Path(roots[0]) / "Mathlib.olean":
            raise CacheError("The ready receipt must bind the full Mathlib import")
        if receipt["verification"] != _verification(baseline, packages):
            raise CacheError("The cache lacks successful exact import verification")
    except (KeyError, TypeError, IndexError, OSError, UnicodeError) as error:
        raise CacheError(f"Invalid or inaccessible pinned cache: {error}") from error
    return receipt


def _verification(baseline: Baseline, packages: list[dict]) -> dict:
    """What a ready receipt says was imported; without packages, Mathlib alone."""
    value: dict[str, Any] = {"lean_commit": baseline.lean_commit, "mathlib_commit": baseline.mathlib_commit,
                             "import": "Mathlib", "succeeded": True}
    if packages:
        value["package_roots"] = [root for item in packages for root in item["roots"]]
    return value


def _owned_directory(root: Path, baseline: Baseline) -> Path:
    """This baseline's directory in the cache root, made or recognized as this module's own."""
    directory = _path(root / _directory(baseline))
    if directory.exists() and not (directory / "owner.json").exists() and any(directory.iterdir()):
        raise CacheError(f"Refusing an unowned cache directory: {directory}")
    directory.mkdir(exist_ok=True)
    if (directory / "owner.json").exists():
        if _read_json(directory / "owner.json") != _owner(baseline):
            raise CacheError("An existing cache belongs to different pins")
    else:
        _write_json(directory / "owner.json", _owner(baseline))
    _path(directory / "empty-hooks").mkdir(exist_ok=True)
    return directory


async def resolve_packages(cache_root: Path, *, baseline: Baseline = DEFAULT_BASELINE,
                           packages: Sequence[PackagePin] = (),
                           progress: Callable[[str], Any] | None = None,
                           kept: Kept | None = None) -> tuple[PackagePin, ...]:
    """Read the pinned packages and return their pins completed: each with the options it is
    compiled with and the content hash of the closure of its roots. A fetched package is checked
    out; a vendored one is read from what the instance keeps of it (`kept`) and held to its pin.

    Nothing is compiled. An instance calls this before it freezes its initial Library, so that
    the Library's lock records what was read; prepare_cache then compiles exactly that.
    """
    if not packages:
        return ()
    root = _path(cache_root)
    root.mkdir(parents=True, exist_ok=True)
    locks = _path(root / ".locks")
    locks.mkdir(exist_ok=True)
    async with _cache_lock(locks / (baseline.cache_key + ".lock")):
        preparation = _Preparation(_owned_directory(root, baseline), progress, baseline)
        return tuple([(await preparation.read_package(pin, [], kept))[0] for pin in packages])


async def prepare_cache(cache_root: Path, *, baseline: Baseline = DEFAULT_BASELINE,
                        packages: Sequence[PackagePin] = (),
                        progress: Callable[[str], Any] | None = None,
                        kept: Kept | None = None) -> dict:
    """Prepare one baseline, and the pinned packages, inside an explicitly selected project cache.

    Each project instance shares this cache among its workers. An already
    installed exact Elan toolchain may be reused read-only; any needed new
    installation, Git checkout, Mathlib archive and build stays in cache_root.
    Each package is compiled after Mathlib imports, against Mathlib and the packages before it;
    the packages of a cache are those of its first preparation. `kept` reads the files of a
    vendored package, and is called only when that package is compiled.
    """
    root = _path(cache_root)
    root.mkdir(parents=True, exist_ok=True)
    locks = _path(root / ".locks")
    locks.mkdir(exist_ok=True)
    if progress:
        progress("Waiting for the instance's pinned dependency cache lock")
    async with _cache_lock(locks / (baseline.cache_key + ".lock")):
        directory = _owned_directory(root, baseline)
        preparation = _Preparation(directory, progress, baseline)
        ready_path = directory / "ready.json"
        previous = _read_json(ready_path) if ready_path.exists() else None
        wanted = [_package_identity(pin.document()) for pin in packages]
        if previous is not None and [_package_identity(item) for item in previous.get("packages", [])] != wanted:
            raise CacheError("The prepared cache holds other package pins; the packages of an instance are "
                             "fixed when it is first prepared")
        package_roots = [list(pin.roots) for pin in packages]
        ready = False
        if previous is not None:
            try:
                validate_cache(previous)
                ready = True
            except _Incomplete:
                preparation.notify("Repairing missing prepared dependency artifacts")
        lean, lake = await preparation.toolchain(previous)
        mathlib = directory / "mathlib"
        await preparation.checkout(mathlib, baseline.mathlib_repository, baseline.mathlib_commit)
        if (mathlib / "lean-toolchain").read_text(encoding="utf-8").strip() != baseline.lean_toolchain:
            raise CacheError("The pinned Mathlib checkout has a different lean-toolchain")
        manifest_sha, dependencies = _manifest(mathlib)
        for dependency in dependencies:
            await preparation.checkout(Path(dependency["source_root"]), dependency["url"], dependency["commit"])
        roots = _available_library_roots(mathlib, dependencies)
        if ready and previous is not None:
            if (str(lean) != previous["lean_executable"] or str(lake) != previous["lake_executable"]):
                raise CacheError("The resolved toolchain differs from the recorded ready cache")
            if await preparation.import_mathlib(lean, previous["library_roots"], package_roots):
                preparation.notify("Reusing the verified instance dependency cache")
                return validate_cache(previous)
            ready = False
            imported = False
        else:
            # A process may have stopped after cache extraction but before its
            # ready receipt. Verify these retained artifacts before downloading
            # or decompressing again; exact source pins were checked above.
            imported = await preparation.import_mathlib(lean, roots)
        # Invalidate the readiness marker before mutating an earlier cache.
        if previous is not None and not ready:
            _write_json(directory / "previous-ready.json", previous)
            ready_path.unlink()
        if not imported:
            preparation.notify("Downloading and unpacking the exact Mathlib build cache")
            await preparation.command([str(lake), "--no-cache", "exe", "cache", "get"], cwd=mathlib, check=False)
            roots = _available_library_roots(mathlib, dependencies)
            imported = await preparation.import_mathlib(lean, roots)
        if not imported:
            preparation.notify("Building the missing Mathlib import closure (no time limit)")
            # The module olean facet follows the actual import closure without
            # requesting every dependency package's unrelated default targets.
            try:
                await preparation.command([str(lake), "--no-cache", "build", "+Mathlib:olean"], cwd=mathlib)
            finally:
                await asyncio.to_thread(drop_setup_files, mathlib)  # As for a package.
            roots = _available_library_roots(mathlib, dependencies)
            if not await preparation.import_mathlib(lean, roots):
                raise CacheError(f"The prepared cache cannot import Mathlib; see {directory / 'last-command.json'}")
        prepared = []
        for pin in packages:
            entry = await preparation.package(pin, lake, roots, kept)
            prepared.append(entry)
            roots = [*roots, entry["library_root"]]
        if prepared and not await preparation.import_mathlib(lean, roots, package_roots):
            raise CacheError("The prepared cache cannot import Mathlib together with the roots of the pinned "
                             f"packages; see {directory / 'last-command.json'}")
        sentinels = _sentinels(roots)
        preparation.notify("Mathlib import succeeded; verifying final pinned dependency identities")
        await preparation.check_lean(lean)
        await preparation.check_checkout(mathlib, baseline.mathlib_repository, baseline.mathlib_commit)
        for dependency in dependencies:
            await preparation.check_checkout(Path(dependency["source_root"]), dependency["url"], dependency["commit"])
        if _manifest(mathlib) != (manifest_sha, dependencies):
            raise CacheError("Lake changed the exact locked dependency manifest")
        receipt = {"schema_version": 1, "pins": baseline.pins(), "cache_directory": str(directory),
            "mathlib_directory": str(mathlib), "lean_executable": str(lean), "lake_executable": str(lake),
            "library_roots": roots,
            "source_roots": [str(mathlib), *(item["source_root"] for item in dependencies),
                             *(item["source_root"] for item in prepared)],
            "manifest_sha256": manifest_sha, "dependencies": dependencies, "sentinels": sentinels,
            "verification": _verification(baseline, prepared), "receipt_path": str(ready_path)}
        if prepared:
            receipt["packages"] = prepared
        _write_json(ready_path, receipt)
        preparation.notify("The exact Lean/Mathlib dependency cache is ready")
        return validate_cache(receipt)
