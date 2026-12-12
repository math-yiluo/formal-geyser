"""Resident incremental sessions for development checks.

A development check of one module first starts the Lean language server (`lean --server`)
for its worker's workspace and opens the module; later checks of the same module send only
its new text, and Lean elaborates again only what changed, with every import still loaded.
Lake builds the module's project imports when the module is opened (`lake setup-file`);
a check whose imports or project dependencies changed opens it again. A session runs in the
sandbox and in its own operating-system jobs, in a directory of its own beside the build
slots, which holds only the module and the project modules it imports. An idle session is
closed; its directory is kept for a while, so that its worker's next session writes only what
changed. A check a session cannot serve uses the ordinary build.
"""
from __future__ import annotations

import asyncio
import functools
import hashlib
import json
import logging
import os
import shutil
import time
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from pathlib import Path
from typing import Any, Callable
from uuid import uuid4

from .. import offload
from ..coordination.runtime.process import OwnedProcessHost, ProcessHostError
from ..coordination.storage import collected_thread_call, digest
from ..lake_build import _synchronize, environment_key, private_compilation
from ..mathematical_artifacts import module_imports
from ..paths import module_name, module_path
from ..process import process_environment
from ..tooling import SORRY_REASON, LeanTooling, uses_sorry
from .osjobs import JobGroup

logger = logging.getLogger(__name__)
FRAME_BYTES = 64 * 1024 * 1024
# A session whose last check ended this recently is closed for a new one only after the others.
GRACE_SECONDS = 120.0
# Closed sessions' directories kept, for each session the pool may hold, and for how many idle
# times. A directory holds its modules' sources and their build outputs.
KEPT_PER_SESSION = 1
KEPT_IDLE_TIMES = 3
SEVERITIES = {1: "error", 2: "warning", 3: "information", 4: "information"}


class SessionFailed(RuntimeError):
    """The session could not answer; the check uses the ordinary build instead."""


class CheckTimedOut(TimeoutError):
    """The check did not end within its time limit. Its session is closed, since Lean would go on
    elaborating, and no build repeats it: the same input would not end there either. It carries
    what Lean had reported by then: its diagnostics, and the line ranges it was still working on."""

    diagnostics: dict | None = None
    processing: tuple[tuple[int, int], ...] = ()


class LspConnection:
    """JSON-RPC 2.0 over a language server's standard streams, framed by Content-Length."""

    def __init__(self, host: OwnedProcessHost):
        self.host = host
        self._ids = 0
        self._pending: dict[int, asyncio.Future] = {}
        self.diagnostics: dict[str, tuple[int | None, list]] = {}
        self.progress: dict[str, tuple[int | None, list]] = {}
        self.stderr: list[str] = []
        self.closed = asyncio.Event()
        self._reader = asyncio.create_task(self._read(), name="lean-session-reader")
        self._errors = asyncio.create_task(self._drain_stderr(), name="lean-session-stderr")

    async def _send(self, message: dict) -> None:
        body = json.dumps(message).encode("utf-8")
        self.host.stdin.write(b"Content-Length: %d\r\n\r\n" % len(body) + body)
        await self.host.stdin.drain()

    async def request(self, method: str, params: Any, timeout: float | None = None) -> Any:
        if self.closed.is_set():
            raise SessionFailed("The Lean server has stopped")
        self._ids += 1
        future: asyncio.Future = asyncio.get_running_loop().create_future()
        self._pending[self._ids] = future
        await self._send({"jsonrpc": "2.0", "id": self._ids, "method": method, "params": params})
        return await asyncio.wait_for(future, timeout)

    async def notify(self, method: str, params: Any) -> None:
        if self.closed.is_set():
            raise SessionFailed("The Lean server has stopped")
        await self._send({"jsonrpc": "2.0", "method": method, "params": params})

    async def _read(self) -> None:
        stream = self.host.stdout
        try:
            while True:
                length = None
                while True:
                    line = await stream.readline()
                    if not line:
                        return
                    line = line.strip()
                    if not line:
                        break
                    name, _, value = line.decode("ascii", errors="replace").partition(":")
                    if name.strip().casefold() == "content-length":
                        length = int(value.strip())
                if length is None or length > FRAME_BYTES:
                    raise SessionFailed("The Lean server sent an unreadable message")
                await self._handle(json.loads(await stream.readexactly(length)))
        except (asyncio.IncompleteReadError, ValueError, SessionFailed, ConnectionError) as error:
            logger.warning("Lean session connection ended: %s", error)
        finally:
            self.closed.set()
            for future in self._pending.values():
                if not future.done():
                    future.set_exception(SessionFailed("The Lean server has stopped"))

    async def _handle(self, message: dict) -> None:
        if "id" in message and "method" not in message:  # A response.
            future = self._pending.pop(message["id"], None)
            if future is not None and not future.done():
                if "error" in message:
                    future.set_exception(SessionFailed(str(message["error"].get("message", message["error"]))))
                else:
                    future.set_result(message.get("result"))
        elif "id" in message:  # A request from the server, such as registering a capability.
            await self._send({"jsonrpc": "2.0", "id": message["id"], "result": None})
        elif message.get("method") == "textDocument/publishDiagnostics":
            params = message.get("params") or {}
            self.diagnostics[params.get("uri", "")] = (params.get("version"), params.get("diagnostics") or [])
        elif message.get("method") == "$/lean/fileProgress":  # The ranges Lean is still working on.
            params = message.get("params") or {}
            document = params.get("textDocument") or {}
            self.progress[document.get("uri", "")] = (document.get("version"), params.get("processing") or [])

    async def _drain_stderr(self) -> None:
        while line := await self.host.stderr.readline():
            self.stderr.append(line.decode("utf-8", errors="replace"))
            del self.stderr[:-200]

    async def close(self) -> None:
        for task in (self._reader, self._errors):
            task.cancel()
        await asyncio.gather(self._reader, self._errors, return_exceptions=True)


class Document:
    def __init__(self, version: int, header: str, dependencies: str):
        self.version, self.header, self.dependencies = version, header, dependencies


class Session:
    def __init__(self, key: str, root: Path, host: OwnedProcessHost, connection: LspConnection, group: JobGroup,
                 environment_key: str, owner: str = "", directory: str = ""):
        self.key, self.root, self.host, self.connection, self.group = key, root, host, connection, group
        self.environment_key = environment_key
        self.owner, self.directory = owner, directory  # Whose working files it checks (SessionPool.warm).
        self.documents: dict[str, Document] = {}
        self.lock = asyncio.Lock()
        self.last_used = time.monotonic()
        self.checks = 0

    @property
    def alive(self) -> bool:
        return not self.connection.closed.is_set()

    async def close(self) -> None:
        with suppress(Exception):
            if self.alive:
                await self.connection.request("shutdown", None, timeout=10)
                await self.connection.notify("exit", None)
        try:
            await self.host.stop(grace=5)
        finally:
            await self.connection.close()
            await asyncio.to_thread(self.group.close)


def _uri(path: Path) -> str:
    return path.resolve().as_uri()


def _prepared_session(root: Path, sources: dict[str, bytes], key: str, libraries: list[Path], module: str) -> str:
    """Project the sources into a session's directory and digest the project modules `module`
    imports, in one bookkeeping call (offload). The sources are the module and those modules
    (executor.closure_sources), so the directory holds nothing else: what an earlier check of
    another module left there is removed with its compiled outputs (_synchronize)."""
    from .executor import project_closure

    _synchronize(root, sources, key, libraries)
    imported = project_closure(sources, [module]) - {module}
    return digest({path: hashlib.sha256(body).hexdigest() for path, body in sources.items()
                   if module_name(path) in imported})


def _header(source: bytes) -> str:
    """What decides a module's environment: its imports."""
    try:
        return digest(sorted(module_imports(source.decode("utf-8-sig"))))
    except (ValueError, UnicodeDecodeError):
        return hashlib.sha256(source).hexdigest()  # The server reports the header error.


def _current(reports: dict[str, tuple[int | None, list]], uri: str, version: int) -> list:
    """What Lean last published for this version of the document; nothing if what it last
    published was for an older version, which no longer applies."""
    published, items = reports.get(uri, (None, []))
    return [] if published is not None and published != version else items


def _processing(items: list) -> tuple[tuple[int, int], ...]:
    """The line ranges, numbered from 1, that Lean reported it was still working on."""
    ranges = []
    for item in items:
        if item.get("kind", 1) != 1:  # 2 marks a fatal error, not work in progress.
            continue
        start = ((item.get("range") or {}).get("start") or {})
        end = ((item.get("range") or {}).get("end") or {})
        first, last = int(start.get("line", 0)) + 1, int(end.get("line", 0)) + 1
        if last > first and not end.get("character"):
            last -= 1  # A range that ends where the next line starts.
        ranges.append((first, max(first, last)))
    return tuple(ranges)


def _diagnostics(path: str, items: list) -> dict:
    messages = []
    for item in items:
        start = (item.get("range") or {}).get("start") or {}
        end = (item.get("range") or {}).get("end") or {}
        messages.append({"severity": SEVERITIES.get(item.get("severity", 1), "error"), "fileName": path,
                         "pos": {"line": int(start.get("line", 0)) + 1, "column": int(start.get("character", 0))},
                         "endPos": {"line": int(end.get("line", 0)) + 1, "column": int(end.get("character", 0))},
                         "data": str(item.get("message", ""))})
    return {"messages": messages, "other_output": [],
            "errors": sum(item["severity"] == "error" for item in messages),
            "warnings": sum(item["severity"] == "warning" for item in messages)}


class SessionPool:
    """The service's resident sessions, keyed by worker, working directory and environment."""

    def __init__(self, *, sandbox, limit: int = 6, idle_seconds: float = 600.0,
                 command: Callable[[Path], list[str]] | None = None, group_limits: dict[str, int] | None = None,
                 threads: int | None = None, grace_seconds: float = GRACE_SECONDS):
        self.sandbox = sandbox
        self.limit = limit
        self.idle_seconds = idle_seconds
        self.command = command or (lambda lean: [str(lean), "--server"])
        self.group_limits = dict(group_limits or {})  # Each session's JobGroup memory bounds.
        # Each server's Lean threads, whatever its checks are charged (None: the first check's).
        self.threads = threads
        self.grace_seconds = grace_seconds
        self.sessions: dict[str, Session] = {}
        # Whose files (worker, directory) have a check queued or starting: the service sets it
        # before each scheduling decision, and their sessions are the last to be closed.
        self.expected: set[tuple[str, str]] = set()
        self._opening = 0  # Servers being started, which count toward the limit.
        # One start at a time for a session's name: its lock, and how many hold or wait for it.
        self._names: dict[str, tuple[asyncio.Lock, list[int]]] = {}
        # Closed sessions' directories, kept for their workers' next sessions: path and when closed.
        self._kept: dict[str, tuple[Path, float]] = {}
        self._closing: dict[str, asyncio.Task] = {}  # A name's server being closed in the background.
        self._removals: set[asyncio.Task] = set()  # Other directories being removed in the background.
        self._swept: set[Path] = set()  # Session parents whose leftovers of an earlier service are gone.

    @staticmethod
    def eligible(request) -> bool:
        return (request.directory is not None and len(request.modules) == 1 and not request.inspections
                and not request.kernel_replay)

    @staticmethod
    def buildable(request) -> bool:
        """A development check no server answers (several modules, or inspections), which builds
        in its worker's own directory (build) instead of a build slot."""
        return (request.directory is not None and not request.kernel_replay
                and (len(request.modules) != 1 or bool(request.inspections))
                # The directory holds what the modules import: an inspection reads one of them.
                and all(item.module in request.modules for item in request.inspections))

    @staticmethod
    def directory_of(request) -> str:
        """What a session checks: a draft checked over the workspace has a session of its own."""
        return str(request.directory) + (" + " + request.overlay if request.overlay else "")

    def warm(self, owner: str, directory: str) -> bool:
        """Whether this worker's files have a live session: its next check there is incremental."""
        return any(session.alive and session.owner == owner and session.directory == directory
                   for session in self.sessions.values())

    def _closable(self) -> tuple[list[Session], list[Session]]:
        """The idle sessions a new one may replace, in the order they are closed, and those whose
        worker has a check waiting (`expected`), which are closed only when there is no other. Of
        the first, one whose last check ended more than `grace_seconds` ago goes before one that
        answered since, and the least recently used first: a worker's next check often follows its
        last within minutes, and then costs seconds instead of a new session."""
        now = time.monotonic()
        idle = [item for item in self.sessions.values() if not item.lock.locked()]
        wanted = [item for item in idle if (item.owner, item.directory) in self.expected]
        free = [item for item in idle if item not in wanted]
        return (sorted(free, key=lambda item: (now - item.last_used < self.grace_seconds, item.last_used)),
                sorted(wanted, key=lambda item: item.last_used))

    def places(self) -> tuple[int, int]:
        """How many new sessions can start now, by taking a free place or closing an idle session
        whose worker has no check waiting; and how many more by closing one whose worker has.
        A session being started is not counted: the service counts the checks on their way to
        one (LeanService._session_places)."""
        free, wanted = self._closable()
        return self.limit - len(self.sessions) + len(free), len(wanted)

    @asynccontextmanager
    async def _named(self, name: str):
        """One start at a time for a session's name; other names do not wait."""
        lock, users = self._names.setdefault(name, (asyncio.Lock(), [0]))
        users[0] += 1
        try:
            async with lock:
                yield
        finally:
            users[0] -= 1
            if not users[0] and self._names.get(name, (None,))[0] is lock:
                del self._names[name]

    async def check(self, tooling: LeanTooling, request, sources: dict[str, bytes], *, owner: str,
                    threads: int, borrow: Callable[[JobGroup], None], give_back: Callable[[JobGroup], None],
                    time_limit: float | None = None, paused: Callable[[], float] | None = None) -> dict:
        module = request.modules[0]
        relative = module_path(module)
        executable = await asyncio.to_thread(tooling.executable)
        lake = await asyncio.to_thread(tooling.lake_executable)
        libraries = await tooling.library_paths()
        await collected_thread_call(tooling.check_module_paths, list(sources), libraries)
        key = environment_key(tooling, lake)
        try:
            session = await self._session(tooling, owner, self.directory_of(request), key, executable, lake,
                                          libraries, threads)
        except (OSError, TimeoutError, ProcessHostError) as error:
            raise SessionFailed(f"The Lean server did not start: {error}") from error
        async with session.lock:
            borrow(session.group)
            try:
                return await self._elaborate(session, sources, module, relative, libraries, time_limit, paused)
            except CheckTimedOut:
                await self.discard(session)
                raise
            except (SessionFailed, OSError, TimeoutError) as error:
                await self.discard(session)
                raise SessionFailed(str(error)) from error
            finally:
                session.last_used = time.monotonic()
                give_back(session.group)

    async def _session(self, tooling, owner, directory, key, executable, lake, libraries, threads) -> Session:
        name = digest({"owner": owner, "directory": directory, "environment": key})[:20]
        # Only the starts of one name wait for each other.
        async with self._named(name):
            session = self.sessions.get(name)
            if session is not None and session.alive:
                return session
            if session is not None:
                self.sessions.pop(name, None)
                self._close_later(session, keep=False)  # Its server stopped by itself: start clean.
            while len(self.sessions) + self._opening >= self.limit:
                free, wanted = self._closable()
                if not free and not wanted:
                    raise SessionFailed("Every Lean session is busy")
                victim = (free or wanted)[0]
                self.sessions.pop(victim.key, None)
                self._close_later(victim, keep=True)
            self._opening += 1
            try:
                session = await self._open(tooling, name, owner, directory, key, executable, lake, libraries, threads)
            finally:
                self._opening -= 1
            self.sessions[name] = session
            return session

    async def _directory(self, tooling, name: str) -> Path:
        """The directory of the session `name`, a kept one if it has one, once its earlier server
        has ended. Its caller holds the name (_named)."""
        closing = self._closing.get(name)
        if closing is not None:
            await asyncio.shield(closing)
        parent = Path(tooling.blobs.root).parent / "lake"
        self._sweep(parent / "sessions")
        self._kept.pop(name, None)
        root = parent / "sessions" / name
        root.mkdir(parents=True, exist_ok=True)
        return root

    @asynccontextmanager
    async def build(self, tooling: LeanTooling, request, sources: dict[str, bytes], *, owner: str, threads: int):
        """Build the request's modules in its worker's own directory, the one its session uses,
        and give the compilation's report; inspection reads the build while the directory is
        held (lake_build.private_compilation). No session of that worker's starts or checks
        meanwhile, and none is needed: the build is Lake's, in the job's own processes. The
        directory is then kept as a closed session's is, unless the build did not end as a build
        ends (stopped, crashed, or its check failed on the way): a build slot discards its
        outputs then, and this directory, which has no receipt to check them against, is removed
        unless a live session is using it."""
        lake = await asyncio.to_thread(tooling.lake_executable)
        key = environment_key(tooling, lake)
        name = digest({"owner": owner, "directory": self.directory_of(request), "environment": key})[:20]
        async with AsyncExitStack() as held:
            await held.enter_async_context(self._named(name))
            session = self.sessions.get(name)
            if session is not None:
                await held.enter_async_context(session.lock)  # Its check in flight ends first.
            root = await self._directory(tooling, name)
            ended = False
            try:
                async with private_compilation(tooling, root, sources, request.modules,
                                               threads=threads) as report:
                    yield report
                process = report.get("process") or {}
                # As lake_build.compilation decides whether a slot's outputs get a receipt.
                ended = bool(process.get("tree_quiet") and not process.get("timed_out")
                             and not process.get("output_limited") and not process.get("error")
                             and (process.get("returncode") == 0 or process.get("returncode") == 1
                                  and report["diagnostics"]["errors"] > 0))
            finally:
                if name not in self.sessions:
                    if ended:
                        self._kept[name] = (root, time.monotonic())
                        await self._prune()
                    else:
                        await self._remove(root)

    async def _open(self, tooling, name, owner, directory, key, executable, lake, libraries, threads) -> Session:
        """Start the server of the session `name` in its directory, a kept one if it has one."""
        root = await self._directory(tooling, name)
        parent = root.parent.parent
        cache = (parent / "cache" / key).resolve()
        cache.mkdir(parents=True, exist_ok=True)
        temporary = root / ".tmp"
        temporary.mkdir(exist_ok=True)
        env = process_environment(libraries)
        env.update(LEAN=str(executable), LAKE=str(lake), LEAN_SYSROOT=str(executable.parent.parent),
                   LAKE_CACHE_DIR=str(cache), LAKE_ARTIFACT_CACHE="true", LAKE_RESTORE_ARTIFACTS="true",
                   LEAN_NUM_THREADS=str(max(1, self.threads or threads)), TMPDIR=str(temporary))
        command, env = self.sandbox.wrap(self.command(executable), cwd=root, env=env, writable=[root, cache])
        group = await asyncio.to_thread(functools.partial(JobGroup, **self.group_limits))
        try:
            host = await OwnedProcessHost.start(command, cwd=root, env=env, max_frame_bytes=FRAME_BYTES,
                                                startup_timeout=60.0, group=group, register=False)
        except BaseException:
            await asyncio.to_thread(group.close)
            raise
        connection = LspConnection(host)
        session = Session(name, root, host, connection, group, key, owner, directory)
        try:
            await connection.request("initialize", {"processId": os.getpid(), "rootUri": _uri(root),
                                                    "capabilities": {}}, timeout=120)
            await connection.notify("initialized", {})
        except BaseException:
            await self.discard(session)
            raise
        return session

    def _close_later(self, session: Session, *, keep: bool) -> None:
        """Close a session that is no longer in the pool without making its successor wait. With
        `keep`, its directory stays for its worker's next session (_prune bounds them)."""
        async def close() -> None:
            try:
                await session.close()
            except Exception:
                logger.exception("Closing a Lean session failed")
            if keep:
                self._kept[session.key] = (session.root, time.monotonic())
            else:
                await self._remove(session.root)
            await self._prune()

        task = asyncio.create_task(close(), name="lean-session-close")
        self._closing[session.key] = task
        task.add_done_callback(lambda done: self._closing.pop(session.key, None)
                               if self._closing.get(session.key) is done else None)

    @staticmethod
    async def _remove(root: Path) -> None:
        """Remove a session's directory. It moves aside first, so that a new session of the same
        name meanwhile starts in a fresh one."""
        discarded = root.with_name(f".discarded-{root.name}-{uuid4().hex[:8]}")
        try:
            root.rename(discarded)
        except OSError:
            return
        await asyncio.to_thread(shutil.rmtree, discarded, True)

    async def _prune(self) -> None:
        """Remove kept directories past their number or their time, the longest closed first."""
        now = time.monotonic()
        kept = sorted(self._kept.items(), key=lambda item: item[1][1])
        most = KEPT_PER_SESSION * self.limit
        expired = [name for index, (name, (_, closed)) in enumerate(kept)
                   if len(kept) - index > most or now - closed >= KEPT_IDLE_TIMES * self.idle_seconds]
        for name in expired:
            kept_entry = self._kept.pop(name, None)  # A session opened meanwhile took it.
            if kept_entry is not None and name not in self.sessions and name not in self._closing:
                await self._remove(kept_entry[0])

    def _sweep(self, sessions: Path) -> None:
        """Once for each place sessions live: remove what an earlier service left there. No session
        survives its service, and nothing else removes their directories. They move aside before
        the first session's directory is made, and are removed in the background."""
        if sessions in self._swept:
            return
        self._swept.add(sessions)
        try:
            names = [entry.name for entry in os.scandir(sessions)]
        except OSError:
            return
        aside = []
        for name in names:
            target = sessions / name
            if not name.startswith(".discarded-"):
                if name in self.sessions or name in self._kept or name in self._closing:
                    continue
                moved = sessions / f".discarded-{name}-{uuid4().hex[:8]}"
                try:
                    target.rename(moved)
                except OSError:
                    continue
                target = moved
            aside.append(target)
        if aside:
            task = asyncio.create_task(asyncio.to_thread(lambda: [shutil.rmtree(path, True) for path in aside]),
                                       name="lean-session-sweep")
            self._removals.add(task)
            task.add_done_callback(self._removals.discard)

    @staticmethod
    async def _diagnostics(connection, uri: str, version: int, started: float, time_limit: float | None,
                           paused: Callable[[], float] | None) -> None:
        """Wait for Lean's diagnostics of this version, for at most `time_limit` seconds of the
        check's own time: the time its job spends suspended does not count."""
        waiting = asyncio.ensure_future(connection.request("textDocument/waitForDiagnostics",
                                                           {"uri": uri, "version": version}))
        if time_limit is None:
            await waiting
            return
        paused_before = paused() if paused else 0.0
        try:
            while True:
                left = time_limit - (time.monotonic() - started) + ((paused() if paused else 0.0) - paused_before)
                if left <= 0:
                    raise CheckTimedOut(f"Lean did not answer within {time_limit:g} seconds")
                done, _ = await asyncio.wait({waiting}, timeout=left)
                if done:
                    await waiting
                    return
        finally:
            if not waiting.done():
                waiting.cancel()
                await asyncio.gather(waiting, return_exceptions=True)

    async def _elaborate(self, session: Session, sources: dict[str, bytes], module: str, relative: str,
                         libraries: list[Path], time_limit: float | None = None,
                         paused: Callable[[], float] | None = None) -> dict:
        started = time.monotonic()
        dependencies = await offload.call(_prepared_session, session.root, sources, session.environment_key,
                                          libraries, module)
        text = sources[relative].decode("utf-8-sig", errors="replace")
        header = _header(sources[relative])
        uri = _uri(session.root / "source" / relative)
        document = session.documents.get(uri)
        reason = None
        connection = session.connection
        if document is None:
            reason = "opened"
        elif document.header != header:
            reason = "imports changed"
        elif document.dependencies != dependencies:
            reason = "a project dependency changed"
        if reason is None:
            assert document is not None
            document.version += 1
            await connection.notify("textDocument/didChange", {
                "textDocument": {"uri": uri, "version": document.version}, "contentChanges": [{"text": text}]})
        else:
            if document is not None:
                await connection.notify("textDocument/didClose", {"textDocument": {"uri": uri}})
            document = session.documents[uri] = Document(1, header, dependencies)
            await connection.notify("textDocument/didOpen", {"textDocument": {
                "uri": uri, "languageId": "lean4", "version": 1, "text": text}, "dependencyBuildMode": "always"})
        document.header, document.dependencies = header, dependencies
        try:
            await self._diagnostics(connection, uri, document.version, started, time_limit, paused)
        except CheckTimedOut as error:
            # Stopped with nothing said, a check that does not end gives no clue where.
            error.diagnostics = _diagnostics(relative, _current(connection.diagnostics, uri, document.version))
            error.processing = _processing(_current(connection.progress, uri, document.version))
            raise
        diagnostics = _diagnostics(relative, _current(connection.diagnostics, uri, document.version))
        has_sorry = uses_sorry(diagnostics)
        session.checks += 1
        report = {"ok": not diagnostics["errors"] and not has_sorry, "proof_accepted": False,
                  "validation_method": "lean-server", "diagnostics": diagnostics,
                  "modules": [{"module": module, "source_sha256": hashlib.sha256(sources[relative]).hexdigest()}],
                  "built_modules": [module], "reused_modules": [],
                  "session": {"incremental": reason is None, "reopened": reason, "checks": session.checks,
                              "seconds": round(time.monotonic() - started, 3)},
                  "process": {"returncode": 0 if not diagnostics["errors"] else 1, "tree_quiet": True,
                              "timed_out": False, "output_limited": False, "error": None},
                  "workspace": str(session.root)}
        if has_sorry:
            report["reason"] = SORRY_REASON
        return report

    async def discard(self, session: Session) -> None:
        """Close a session that failed and remove its directory: what it built is in the shared
        cache, which the next session restores from. The directory moves aside first, so that a
        new session of the same key meanwhile starts in a fresh one."""
        if self.sessions.get(session.key) is session:
            self.sessions.pop(session.key, None)
        discarded = session.root.with_name(f".discarded-{session.root.name}-{uuid4().hex[:8]}")
        with suppress(OSError):
            session.root.rename(discarded)
        try:
            await session.close()
        except Exception:
            logger.exception("Closing a Lean session failed")
        await asyncio.to_thread(shutil.rmtree, discarded, True)

    @property
    def closing(self) -> bool:
        """Whether a session is still being closed in the background: its memory is not back yet."""
        return bool(self._closing)

    async def evict(self, *, idle_seconds: float | None = None, one: bool = False, largest: bool = False,
                    keep=()) -> int:
        """Close sessions idle for longer than `idle_seconds` (the pool's own limit by default),
        or, with `one`, the least recently used idle session, or with `largest` too the idle one
        that holds the most memory: the fewest workers then lose a session for the memory it
        gives back. None of the workers' files in `keep` (worker and directory). Their
        directories are kept for a while (_close_later); those kept too long, or too many, are
        removed."""
        idle = sorted((session for session in self.sessions.values()
                       if not session.lock.locked() and (session.owner, session.directory) not in keep),
                      key=lambda session: session.last_used)
        if one and largest and idle:
            held = await asyncio.to_thread(lambda: [session.group.usage().private_memory for session in idle])
            idle = [session for _, session in sorted(zip(held, idle), key=lambda pair: -pair[0])
                    if not session.lock.locked() and self.sessions.get(session.key) is session][:1]
        elif one:
            idle = idle[:1]
        else:
            limit = self.idle_seconds if idle_seconds is None else idle_seconds
            idle = [session for session in idle if time.monotonic() - session.last_used >= limit]
        for session in idle:
            self.sessions.pop(session.key, None)
            self._close_later(session, keep=True)
        await self._prune()
        return len(idle)

    async def settled(self) -> None:
        """Wait for the sessions being closed, and the directories being removed, in the background."""
        while self._closing or self._removals:
            await asyncio.gather(*self._closing.values(), *self._removals, return_exceptions=True)
            # On Python 3.13 gather can finish inline when every task is already done.
            # Let their scheduled callbacks remove the entries before checking again.
            await asyncio.sleep(0)

    async def close(self) -> None:
        for session in list(self.sessions.values()):
            await self.discard(session)
        await self.settled()
        for root, _ in list(self._kept.values()):
            await self._remove(root)
        self._kept.clear()

    def status(self) -> list[dict]:
        now = time.monotonic()
        return [{"key": session.key, "checks": session.checks, "busy": session.lock.locked(),
                 "idle_seconds": round(now - session.last_used), "documents": len(session.documents),
                 "private_memory": session.group.usage().private_memory}
                for session in self.sessions.values()]
