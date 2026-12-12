"""Compile permits: which Lean processes of the running jobs may run now.

Lake takes `LEAN_NUM_THREADS` when a build starts and compiles that many modules at once until it
ends. Without permits, a build's threads are decided before anyone knows what it will have to
compile; it is given none of the threads other work leaves later, and none can be taken back; and it
is sized as that many processes of its largest kind.

With `[lean_service] compile_permits` every Lean process of a job asks before it runs:

- A Lake build starts from a stand-in for the registered toolchain (`stand_in`): its `lake` is a
  copy of the registered one, checked against its pin, and its `lean` is `lean_gate.py`, which
  Lake starts wherever it would start the compiler. Lake itself is started wide. Each compile
  writes a request into a directory of the job's scratch, waits for a grant, and then becomes the
  registered compiler with the threads the grant gives. Lake's traces do not name the compiler's
  path, so a slot or the artifact cache filled by one is up to date for the other.
- A process the service starts itself for the job (a kernel replay group, an inspection) asks with
  `acquire` and ends with `release`.
- The scheduler says how many threads each job's processes may hold (`allow`, from
  scheduler.allowances) and how much memory may still be let in. A waiting process is granted when
  its job has a thread for it and what its module held when it was last compiled fits (for a
  module never measured, what modules mostly hold: `_unmeasured`), in the order they asked. One that does not fit is passed over, until it has waited HEAD_SECONDS:
  then only what cannot delay it goes before it (`_shadow`): a compile that ends before the
  memory it waits for comes free, or one that fits beside it then. A job with no process running
  is granted one whatever memory there is, so every job goes on, unless the Integrator has the
  machine (`blocked`).
- A compile's request file is locked by the process that wrote it, and the compiler it becomes
  keeps the lock: the compile has ended, however it ended, when the lock is free. Nothing here
  depends on process numbers, which a sandbox may number in its own way.
- Each compile is measured (its largest private memory, its seconds) and sizes the next compile of
  the same module (`sizes`; the service keeps them in its store).

`step` does all of it and is called a few times a second from a thread of its own (`start`), so a
compile that ends hands its thread to the next one without waiting for the service's event loop.
The event loop never waits for a step either: what it asks (`add`, `acquire`, `release`, `allow`)
is queued and taken in at the next step, and what it reads (`demand`) is what the last step left.

- A compile that ends is asked one thing more: whether it wrote its module's compiled file
  (`_wrote`). Lean writes none for a module with an error, so a compile that was granted and left
  none has failed. One that wrote it has run in full, however short it was, and its seconds and
  size count for the module's next compile (`_record`). A build that asks for it (`build` with
  `end_after_error`) is ended some time after its first failed compile: from then on every
  compile that waits is refused, its stand-in compiler ends without compiling, and Lake, which
  starts nothing behind a failed module, ends by itself once the compiles that run have ended,
  with its report of the errors it met and its outputs as they are (`built` says so).

A build writes its own request directory, so everything read there is data. A request names its
module by where its output goes, and that counts only below the build's own directory; a compile
is measured only in a process that names the registered compiler; and a module's size goes down
slowly by a compile that ran about as long as the module's compiles do, and to what a much
shorter one held only when that one wrote the module's compiled file (`_record`). That file is
the build's own too: with it a build can bring down the size of a module it names to what a
process of its own held, no further, and the next compile of the module, measured as every
compile is, puts it up again at once.
"""
from __future__ import annotations

import asyncio
import errno
import itertools
import json
import logging
import os
import re
import shlex
import shutil
import stat
import sys
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Mapping
from uuid import uuid4

from ..coordination.storage import digest
from ..registry import EnvironmentUnavailable, file_sha256
from .osjobs import process_memory
from .scheduler import GIB, OVERDUE, Demand

logger = logging.getLogger(__name__)
GATE = Path(__file__).with_name("lean_gate.py")
REQUESTS, GRANTS, ALIVE = "FORMAL_GEYSER_PERMIT_REQUESTS", "FORMAL_GEYSER_PERMIT_GRANTS", "alive"
STAND_IN_VERSION = 1
STEP_SECONDS = 0.2
# The service touches a build's `alive` file this often; the gate goes ahead by itself once the
# file is three minutes old (lean_gate.SILENT_SECONDS).
ALIVE_SECONDS = 5.0
MEASURE_SECONDS = 1.0
# A waiting process that does not fit in memory lets later ones of its job go first for this
# long; then it is the head of its job's waiting processes, and only what cannot delay it goes
# before it (`_shadow`), so that the memory it needs can come free. Were nothing of
# its job to go before it at all, a build with several large modules ready at once would run
# them one after the other while its other compiles waited.
HEAD_SECONDS = 60.0
# How long the compile of a module that was never measured is taken to run, where that decides
# whether it may go before a head: as the modules that were, at the time below which this share
# of them lie, once UNMEASURED_MODULES are measured; until then it is not known, and such a
# compile does not go before a head by its time.
UNMEASURED_SECONDS_SHARE = 0.95
# A process that has waited this long is not on its way to a permit any more: its job is held up
# (scheduler.Demand.overdue). Shorter, and every compile that arrives between two steps would count.
OVERDUE_SECONDS = 2.0
# A compile is sized at what its module held when it was last compiled, with this margin, and at
# least MIN_MEMORY: a compile that ended between two measurements was hardly seen.
SAFETY = 1.15
MIN_MEMORY = GIB // 2
# A module that was never compiled by permit is sized as the modules that were: at the size below
# which UNMEASURED_SHARE of them lie, once UNMEASURED_MODULES are measured, and at UNMEASURED until
# then; never above what its job gives one process. Its job's whole estimate, what the job's
# largest process ever held, would let only one compile of new modules run at a time, while most
# modules hold far less.
UNMEASURED = 2 * GIB
UNMEASURED_MODULES = 50
UNMEASURED_SHARE = 0.95
# A compile that ran for less than this share of its module's last full compile says nothing of
# how little the module holds (`_record`).
COMPLETE_SHARE = 0.5
# A compile wrote its module's compiled file when that file is no older than the compile's permit,
# less this: a file's time is the file system's, which runs a little behind the clock.
WRITTEN_SLACK = 2.0
# What a refused compile is granted (lean_gate.REFUSED): no thread. A gate older than refusals
# reads it as one thread and compiles.
REFUSED = 0
FAILED_LISTED = 50  # Failed modules a build's summary names (`built`).
MOST_REQUESTS = 1024  # Of one build, waiting or running at once: Lake starts no more compiles than its threads.
STEP_REQUESTS = 128  # Of one build, taken in at one step: the rest wait for the next.
MOST_REFUSED = 4096  # Names in a build's request directory that are remembered as no requests.
# The most a request holds; the gate writes none that is larger (lean_gate.REQUEST_BYTES).
REQUEST_BYTES = 65536
REQUEST_NAME = re.compile(r"[0-9]+-[0-9a-f]{16}\.json")  # As lean_gate.py names them.
# Failures to open or read a request that may pass: it is tried again at the next step.
_PASSING = frozenset({errno.EMFILE, errno.ENFILE, errno.ENOMEM, errno.EINTR, errno.EAGAIN, errno.EIO, errno.ENOENT})
_RETRY = object()
_making = threading.Lock()  # One stand-in is made at a time.


def stand_in(root: Path, lean: Path, lake: Path, lake_sha256: str, python: str | None = None) -> Path:
    """The `lake` of a stand-in for the toolchain of `lean` and `lake`, below `root`; made if it is
    not there, and checked each time. Beside each other, as in the toolchain (`bin`), it has a
    copy of the registered Lake, checked against `lake_sha256`, and a `lean` that starts
    lean_gate.py with the registered `lean`; everything else of the toolchain is a link to the
    registered one, which is read and never changed. Lake takes the `lean` beside itself for the
    compiler, and the directory above the two for the toolchain."""
    python = python or sys.executable
    gate = GATE.read_bytes()
    tools = lean.parent
    if lake.parent != tools or tools.parent == tools:
        raise EnvironmentUnavailable("Compile permits need the registered lean and lake in one directory of a toolchain")
    name = digest({"version": STAND_IN_VERSION, "lean": str(lean), "lake": lake_sha256,
                   "gate": digest(gate.decode("utf-8")), "python": python})[:24]
    home = root / name
    copy = home / tools.name
    stub = ("#!/bin/sh\n# Stands in for the Lean compiler in builds whose compiles run by permit.\n"
            f"exec {shlex.quote(python)} -I -S {shlex.quote(str(home / 'lean_gate.py'))} {shlex.quote(str(lean))} \"$@\"\n")

    def sound() -> bool:
        try:
            return ((copy / "lean").read_text(encoding="utf-8") == stub
                    and (home / "lean_gate.py").read_bytes() == gate
                    and not (copy / "lake").is_symlink()
                    and file_sha256(copy / "lake") == lake_sha256)
        except OSError:
            return False

    if sound():
        return copy / "lake"
    with _making:  # Two builds that both found it missing: the second finds what the first made.
        if not sound():
            if file_sha256(lake) != lake_sha256:
                raise EnvironmentUnavailable("Registered executable content has changed")
            root.mkdir(parents=True, exist_ok=True)
            making = root / f"{name}.making-{uuid4().hex}"
            (making / tools.name).mkdir(parents=True)
            try:
                for entry in tools.parent.iterdir():
                    if entry.name not in {tools.name, "lean_gate.py"}:
                        (making / entry.name).symlink_to(entry)
                for entry in tools.iterdir():
                    if entry.name not in {"lean", "lake"}:
                        (making / tools.name / entry.name).symlink_to(entry)
                shutil.copy2(lake, making / tools.name / "lake")  # Some tens of kilobytes: it loads Lake's library.
                (making / "lean_gate.py").write_bytes(gate)
                (making / tools.name / "lean").write_text(stub, encoding="utf-8")
                (making / tools.name / "lean").chmod(0o755)
                if home.exists():
                    shutil.rmtree(home)  # Unsound: a registered executable changed, or it was left half made.
                os.replace(making, home)
            except OSError as error:
                raise EnvironmentUnavailable(f"The stand-in toolchain for compile permits could not be made: {error}") from error
            finally:
                shutil.rmtree(making, ignore_errors=True)
            if not sound():
                raise EnvironmentUnavailable("The stand-in toolchain for compile permits could not be made")
    return copy / "lake"


def compiled_module(arguments: list[str], root: str | None = None) -> tuple[str | None, str | None]:
    """The module a compile's arguments name, from where Lake has its .olean written, and its
    source file; None for what the arguments do not tell. With `root`, the directory its build
    runs in, a module counts only if that output is below it: the arguments are the build's own
    word, and a build names the modules of its own tree."""
    module, source, _ = _compiled(arguments, root)
    return module, source


def _compiled(arguments: list[str], root: str | None = None) -> tuple[str | None, str | None, str | None]:
    """As compiled_module, and with `root` the .olean itself, where the service reads it: a build
    runs in its directory under the name the service knows it by."""
    source = next((item for item in arguments if item.endswith(".lean") and not item.startswith("-")), None)
    module = written = None
    for index, item in enumerate(arguments[:-1]):
        output = arguments[index + 1]
        if item == "-o" and output.endswith(".olean"):
            if root is not None:
                output = os.path.normpath(os.path.join(root, output))
                if not output.startswith(os.path.normpath(root) + os.sep):
                    continue
            _, found, relative = output.replace(os.sep, "/").rpartition("/.lake/build/lib/lean/")
            if found and relative:
                module = relative[:-len(".olean")].replace("/", ".")
                written = output if root is not None else None
    return module, source, written


@dataclass
class _Process:
    """A process that runs by permit: a compile Lake asked for (`handle`: its request file, held
    open, whose lock says whether it lives) or one the service starts itself (`waiter`)."""
    id: str
    arrived: float
    expected: int  # The private memory it is expected to hold at its peak.
    most: int = 1  # The most threads it is given.
    module: str | None = None
    source: str | None = None
    handle: int | None = None
    waiter: asyncio.Future | None = None
    threads: int = 0  # What it was given; 0 while it waits.
    granted_at: float = 0.0
    pid: int | None = None  # Found among its job's processes, to measure it.
    memory: int = 0  # What it held when it was last measured,
    peak: int = 0  # and the most it held.
    output: str | None = None  # A compile's .olean, where the service reads it (`_wrote`).
    granted_wall: float = 0.0  # The time of day of its permit, to compare with that file's.
    refused: bool = False  # It was told to end without compiling: its build is ending.


@dataclass
class _Job:
    id: str
    estimate: int  # What a process of it is expected to hold while nothing is known of its module.
    pids: Callable[[], list[int]] | None = None  # The job's processes now, as this machine numbers them.
    requests: Path | None = None  # While its Lake build runs: where its compiles ask,
    grants: Path | None = None  # where they are answered,
    root: str | None = None  # the directory the build runs in,
    lean: str | None = None  # and the registered compiler its compiles become.
    processes: dict[str, _Process] = field(default_factory=dict)
    seen: set[str] = field(default_factory=set)  # The request files of its compiles that wait or run.
    refused: set[str] = field(default_factory=set)  # Names in its request directory that are no requests.
    allowed: int = 1
    blocked: bool = False
    named: bool = True  # The last decision names it: it runs, and is not suspended.
    peak: int = 0  # The most threads its processes held at once,
    most: int = 0  # and the most processes it ran at once.
    starved: float = 0.0  # Seconds it ran with processes waiting and none running.
    touched: float = 0.0
    measured: float = 0.0
    # Of its Lake build: how long after its first failed compile it is ended (None: never), when
    # that compile ended, the modules whose compiles failed (the first FAILED_LISTED by name),
    # whether it is being ended, and how many compiles were refused for that.
    grace: float | None = None
    failed_at: float | None = None
    failed: list[str] = field(default_factory=list)
    failures: int = 0
    ending: bool = False
    refusals: int = 0


@dataclass(frozen=True)
class Held(Demand):
    """A job's processes now (scheduler.Demand), with what the running ones are expected to hold
    together (`expected`), what its compiles held when they were last measured (`measured`), how
    many of the running ones the service started itself and nobody measures one by one (`own`),
    the most threads its processes held at once (`peak`) and the most processes it ran at once
    (`processes`), and the seconds it ran with none running while some waited (`starved`)."""
    expected: int = 0
    measured: int = 0
    own: int = 0
    peak: int = 0
    processes: int = 0
    starved: float = 0.0


class Permits:
    def __init__(self, root: Path, *, compile_threads: int = 1, clock: Callable[[], float] = time.monotonic,
                 wall: Callable[[], float] = time.time):
        self.root = Path(root)
        self.compile_threads = max(1, compile_threads)
        self.clock = clock
        self.wall = wall  # The time of day, as the file system gives a file's.
        # What each module's compile held at its peak, and how long it ran, when it last ran in full.
        self.sizes: dict[str, int] = {}
        self.seconds: dict[str, float] = {}
        self._usual: tuple[int, int] | None = None  # How many modules were measured, and `_unmeasured` for them.
        self._usual_seconds: tuple[int, float | None] | None = None  # The same for `_unmeasured_seconds`.
        self._jobs: dict[str, _Job] = {}
        self._order: list[str] = []
        self._memory = self._commit = 0
        self._granted = 0  # The expected memory of every process granted so far.
        self._finished: deque[tuple[str, int, float]] = deque()
        # What the event loop asked for, taken in under the lock in the order it was asked;
        # the scheduler's decisions, of which the last counts; and what the last step left.
        self._asked: deque[tuple] = deque()
        self._decisions: deque[tuple] = deque()
        self._left: tuple[int, dict[str, Held]] = (0, {})
        self._mark = 0  # `_granted` as of the demand the event loop read last.
        self._stepped: float | None = None
        self._lock = threading.Lock()
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        shutil.rmtree(self.root / "jobs", ignore_errors=True)  # Grants of an earlier service: no build reads them.

    # The thread

    def start(self) -> None:
        if self._thread is None:
            self._stop.clear()
            self._thread = threading.Thread(target=self._run, name="lean-permits", daemon=True)
            self._thread.start()

    def stop(self) -> None:
        thread, self._thread = self._thread, None
        if thread is not None:
            self._stop.set()
            self._wake.set()
            thread.join(timeout=10)

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self.step()
            except Exception:
                logger.exception("Granting compile permits failed; it is retried")
            self._wake.wait(STEP_SECONDS)
            self._wake.clear()

    # What the event loop asks: queued, never waited for

    def add(self, job_id: str, *, estimate: int, pids: Callable[[], list[int]] | None = None) -> None:
        """A job starts its run: its processes run by permit until `remove`."""
        self._asked.append(("add", _Job(job_id, max(MIN_MEMORY, estimate), pids)))
        self._wake.set()

    async def acquire(self, job_id: str) -> str | None:
        """Wait for a permit for a process the service starts itself for the job: its
        identifier, for `release`. None if the job's processes do not run by permit."""
        future: asyncio.Future = asyncio.get_running_loop().create_future()
        process = _Process(uuid4().hex, self.clock(), MIN_MEMORY, waiter=future)
        self._asked.append(("acquire", job_id, process))
        self._wake.set()
        try:
            granted = await future
        except BaseException:
            self.release(job_id, process.id)
            raise
        return process.id if granted else None

    def release(self, job_id: str, permit: str | None) -> None:
        if permit is not None:
            self._asked.append(("release", job_id, permit))
            self._wake.set()

    def demand(self) -> dict[str, Held]:
        """What each job's processes held and asked for at the last step."""
        self._mark, held = self._left
        return held

    def allow(self, allowed: Mapping[str, int], *, blocked=(), order=(), memory: int = 0, commit: int = 0) -> None:
        """The scheduler's decision: the threads each job's processes may hold, the jobs that are
        given nothing new (the Integrator has the machine), the order in which jobs are served,
        and the memory, private and committed, that waiting processes may still be let into, as
        of the demand read last: what was granted since then is taken off it. A job the decision
        does not name (a suspended one) keeps what it holds and is given nothing new."""
        self._decisions.append((dict(allowed), frozenset(blocked), list(order), memory, commit, self._mark))
        self._wake.set()

    def finished(self) -> list[tuple[str, int, float]]:
        """The modules whose compiles ended since the last call: module, the size it now has, the
        seconds its compile runs."""
        items = []
        while self._finished:
            items.append(self._finished.popleft())
        return items

    # What a job's own thread asks, which may wait for a step

    def remove(self, job_id: str) -> None:
        with self._lock:
            self._take_in()
            job = self._jobs.pop(job_id, None)
            if job is not None:
                self._close(job)
        self._wake.set()

    def build(self, job_id: str, requests: Path, *, root: Path | None = None, lean: Path | None = None,
              end_after_error: float | None = None) -> dict[str, str]:
        """The job's Lake build starts, in `root` and with `lean` for its compiler: its compiles
        ask in `requests`, which the build may write. The environment that tells them so. With
        `end_after_error`, the build is ended that many seconds after its first failed compile
        (`_serve`); it needs `root`, without which no compile is known to have failed."""
        with self._lock:
            self._take_in()
            job = self._jobs[job_id]
            self._close(job)
            grants = self.root / "jobs" / job_id
            shutil.rmtree(grants, ignore_errors=True)
            grants.mkdir(parents=True)
            shutil.rmtree(requests, ignore_errors=True)
            requests.mkdir(parents=True)
            (grants / ALIVE).write_bytes(b"")
            job.requests, job.grants, job.touched = requests, grants, self.clock()
            job.root, job.lean = (None if root is None else str(root)), (None if lean is None else str(lean))
            job.grace = None if end_after_error is None else max(0.0, end_after_error)
            job.failed_at, job.failed, job.failures, job.ending, job.refusals = None, [], 0, False, 0
        return {REQUESTS: str(requests), GRANTS: str(grants)}

    def built(self, job_id: str) -> dict | None:
        """The job's Lake build has ended: its compiles are measured a last time and forgotten.
        If the build was ended after an error (`end_after_error`), what was done: the seconds it
        was given after its first failed compile, how many compiles failed and the first of
        their modules, and how many compiles were refused. Lake starts no compile behind a
        failed or refused module, so more modules than those were left uncompiled."""
        ended = None
        with self._lock:
            self._take_in()
            job = self._jobs.get(job_id)
            if job is not None:
                self._reap(job, self.clock())
                if job.ending and job.refusals:
                    ended = {"after_seconds": job.grace, "failed": job.failures,
                             "failed_modules": list(job.failed), "refused": job.refusals}
                self._close(job)
        self._wake.set()
        return ended

    def _close(self, job: _Job) -> None:
        """Forget the job's compiles and remove where they were answered."""
        for process in [process for process in job.processes.values() if process.waiter is None]:
            if process.handle is not None:
                os.close(process.handle)
            del job.processes[process.id]
        if job.grants is not None:
            shutil.rmtree(job.grants, ignore_errors=True)
        job.requests = job.grants = job.root = job.lean = None
        job.seen.clear()
        job.refused.clear()

    # A step

    def step(self) -> None:
        """Take in what was asked, see which processes ended, measure those that run, grant what
        may run now, and leave what each job holds for `demand`."""
        now = self.clock()
        with self._lock:
            self._take_in()
            elapsed = 0.0 if self._stepped is None else max(0.0, now - self._stepped)
            self._stepped = now
            position = {job_id: index for index, job_id in enumerate(self._order)}
            for job in sorted(self._jobs.values(), key=lambda job: position.get(job.id, len(position))):
                try:
                    self._serve(job, now, elapsed)
                except Exception:
                    logger.exception("Lean job %s: its compile permits could not be served; it is retried", job.id)
            self._leave(now)

    def _take_in(self) -> None:
        """What the event loop asked since the last time, in its order, and its last decision."""
        while self._asked:
            kind, *rest = self._asked.popleft()
            if kind == "add":
                self._jobs[rest[0].id] = rest[0]
                continue
            job = self._jobs.get(rest[0])
            if kind == "acquire":
                process = rest[1]
                if job is None:
                    self._answer(process, None)  # Its job's processes do not run by permit.
                else:
                    process.expected = job.estimate
                    job.processes[process.id] = process
            elif job is not None:
                job.processes.pop(rest[1], None)
        decision = None
        while self._decisions:
            decision = self._decisions.popleft()
        if decision is not None:
            allowed, blocked, order, memory, commit, mark = decision
            for job in self._jobs.values():
                job.named = job.id in allowed
                job.allowed = allowed.get(job.id, 0)
                job.blocked = job.id in blocked or not job.named
            self._order = order
            since = self._granted - mark  # Granted after the demand the decision was made from.
            self._memory, self._commit = memory - since, commit - since

    def _leave(self, now: float) -> None:
        result = {}
        for job in self._jobs.values():
            running = [process for process in job.processes.values() if process.threads]
            waiting = [process for process in job.processes.values() if not process.threads and not process.refused]
            result[job.id] = Held(
                used=sum(process.threads for process in running), waiting=len(waiting),
                overdue=sum(1 for process in waiting if now - process.arrived >= OVERDUE_SECONDS),
                expected=sum(max(process.expected, process.peak) for process in running),
                measured=sum(process.memory for process in running),
                own=sum(1 for process in running if process.handle is None),
                peak=job.peak, processes=job.most, starved=job.starved)
        self._left = (self._granted, result)

    def _serve(self, job: _Job, now: float, elapsed: float) -> None:
        if job.requests is not None:
            self._scan(job, now)
            self._reap(job, now)
            if now - job.measured >= MEASURE_SECONDS:
                job.measured = now
                self._measure(job)
            if job.grants is not None and now - job.touched >= ALIVE_SECONDS:
                job.touched = now
                os.utime(job.grants / ALIVE)
            if (not job.ending and job.grace is not None and job.failed_at is not None
                    and now - job.failed_at >= job.grace):
                job.ending = True
                logger.info("Lean job %s: its build is ended, %.0f s after its first failed compile (%s): the "
                            "compiles that wait are refused, those that run end by themselves", job.id,
                            now - job.failed_at, job.failed[0] if job.failed else "a module it did not name")
            if job.ending:
                # Suspended or not: a refusal is read when its compile runs again.
                for process in job.processes.values():
                    if process.handle is not None and not process.threads and not process.refused:
                        self._refuse(job, process)
        used = sum(process.threads for process in job.processes.values())
        waiting = sorted((process for process in job.processes.values() if not process.threads and not process.refused),
                         key=lambda process: process.arrived)
        if not job.blocked:
            # The head: the first process that does not fit and has waited HEAD_SECONDS. With one,
            # `shadow` is when it can start and `spare` what is to spare then (`_shadow`).
            head: _Process | None = None
            shadow, spare = now, (0, 0)
            for index, process in enumerate(waiting):
                room = job.allowed - used
                if used and room < 1:
                    break
                if used and (process.expected > self._memory or process.expected > self._commit):
                    if head is None and now - process.arrived >= HEAD_SECONDS:
                        head = process
                        shadow, spare = self._shadow(job, head, now)
                    continue
                beside = False
                if head is not None:
                    # Behind the head only what cannot delay it: a process that ends before the
                    # head can start, or one that still fits beside it then and leaves it a thread.
                    seconds = self._seconds(process)
                    if seconds is None or now + seconds > shadow:
                        if room < 2 or process.expected > spare[0] or process.expected > spare[1]:
                            continue
                        beside = True
                # What its job has to spare, shared with the processes that wait behind it.
                threads = max(1, min(process.most, room // (len(waiting) - index)))
                if beside:
                    threads = min(threads, room - 1)
                if not self._grant(job, process, threads, now):
                    continue
                used += threads
                self._granted += process.expected
                self._memory -= process.expected
                self._commit -= process.expected
                if beside:
                    spare = (spare[0] - process.expected, spare[1] - process.expected)
        job.peak = max(job.peak, used)
        job.most = max(job.most, sum(1 for process in job.processes.values() if process.threads))
        # A suspended job (one the decision does not name) waits as a whole, and that time is
        # counted as its suspension.
        if job.named and not used and waiting:
            job.starved += elapsed

    def _seconds(self, process: _Process) -> float | None:
        """How long the process is taken to run once it is granted: what its module's last full
        compile ran, or what modules mostly run for one never measured (`_unmeasured_seconds`).
        None where nothing says: a process the service starts itself, a compile that names no
        module of its build, or a module never measured while few are."""
        if process.module is None:
            return None
        usual = self.seconds.get(process.module)
        return usual if usual is not None else self._unmeasured_seconds()

    def _unmeasured_seconds(self) -> float | None:
        """How long the compile of a module that was never measured is taken to run; None until
        UNMEASURED_MODULES are measured. Worked out again only when their number has changed."""
        count = len(self.seconds)
        if self._usual_seconds is None or self._usual_seconds[0] != count:
            usual = None
            if count >= UNMEASURED_MODULES:
                seconds = sorted(self.seconds.values())
                usual = seconds[min(len(seconds) - 1, int(len(seconds) * UNMEASURED_SECONDS_SHARE))]
            self._usual_seconds = (count, usual)
        return self._usual_seconds[1]

    def _shadow(self, job: _Job, head: _Process, now: float) -> tuple[float, tuple[int, int]]:
        """When `head`, which waits for memory at the head of its job's waiting processes, can
        start if nothing more of the job is granted: once enough of the job's running processes
        have ended, each at the time its module's compile runs for, or, past that time, after
        OVERDUE of what it has run (scheduler.Job.ends). And the memory, private and committed,
        that is to spare then beside the head.

        Of a process that nothing says how long it runs, both are taken the careful way: for the
        time it may end at once, so nothing goes before the head by ending before it; for what
        is to spare it may still run then, so its memory is not counted as given back. If the
        head does not fit even when all of them have ended, it starts when nothing of its job
        runs (a job with no process running is granted one whatever memory there is), and
        nothing is to spare. What other jobs give back is not counted: the head may then start
        earlier than this says, never later for what went before it, as long as compiles run as
        long as they did before."""
        def usual(process: _Process) -> float | None:
            return self.seconds.get(process.module) if process.module is not None else None

        def ends(process: _Process) -> float:
            seconds = usual(process)
            if seconds is None:
                return now
            expected = process.granted_at + seconds
            return expected if expected > now else now + (now - process.granted_at) * OVERDUE

        memory, commit, shadow = self._memory, self._commit, now
        sure = 0  # What the processes whose time is known have given back by then.
        for process in sorted((process for process in job.processes.values() if process.threads), key=ends):
            if head.expected <= memory and head.expected <= commit:
                break
            shadow = ends(process)
            back = max(process.expected, process.peak)  # What its end gives back (Held.expected).
            memory, commit = memory + back, commit + back
            if usual(process) is not None:
                sure += back
        if head.expected > memory or head.expected > commit:
            return shadow, (0, 0)
        return shadow, (max(0, self._memory + sure - head.expected), max(0, self._commit + sure - head.expected))

    def _scan(self, job: _Job, now: float) -> None:
        """Take in the job's new request files. The build may write its request directory, so what
        is there is data, and nothing there may hold this up: only a regular file with a request's
        name is opened, never waited for; at most STEP_REQUESTS are read at a step; one that is not
        a request is not read again; one that could not be read now is."""
        assert job.requests is not None
        try:
            with os.scandir(job.requests) as entries:
                names = [entry.name for entry in itertools.islice(entries, 4 * MOST_REQUESTS)
                         if REQUEST_NAME.fullmatch(entry.name)]
        except OSError:
            return
        read = 0
        for name in names:
            if name in job.seen or name in job.refused:
                continue
            if read >= STEP_REQUESTS or len(job.seen) >= MOST_REQUESTS:
                break
            read += 1
            request = self._request(job.requests / name, name)
            if request is _RETRY:
                continue
            if request is None:
                if len(job.refused) < MOST_REFUSED:
                    job.refused.add(name)
                continue
            handle, arguments = request
            job.seen.add(name)
            module, source, output = _compiled(arguments, job.root)
            size = self.sizes.get(module) if module is not None else None
            if size:
                expected = max(MIN_MEMORY, int(size * SAFETY))
            elif module is not None:
                expected = min(job.estimate, self._unmeasured())  # Never measured: as modules are.
            else:
                expected = job.estimate  # Not a module of this build: nothing is known of it.
            identifier = name[:-len(".json")]
            job.processes[identifier] = _Process(identifier, now, expected, most=self.compile_threads,
                                                 module=module, source=source, handle=handle, output=output)

    @staticmethod
    def _request(path: Path, name: str):
        """A request file's open handle and the arguments it gives; None for what is not a
        request, _RETRY for one that could not be read now."""
        try:
            handle = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except OSError as error:
            return _RETRY if error.errno in _PASSING else None
        keep = False
        try:
            if not stat.S_ISREG(os.fstat(handle).st_mode):
                return None
            raw = os.read(handle, REQUEST_BYTES + 1)
            if len(raw) > REQUEST_BYTES:
                return None
            body = json.loads(raw.decode("utf-8"))
            arguments = body["arguments"]
            if (body["id"] != name[:-len(".json")] or not isinstance(arguments, list)
                    or not all(isinstance(item, str) for item in arguments)):
                return None
            keep = True
            return handle, arguments
        except OSError as error:
            return _RETRY if error.errno in _PASSING else None
        except Exception:  # Whatever it holds, it is not a request: deep nesting ends in a RecursionError.
            return None
        finally:
            if not keep:
                os.close(handle)

    @staticmethod
    def _ended(handle: int) -> bool:
        """Whether the process that wrote a request, and the compiler it became, have ended: they
        hold its lock for as long as they live."""
        import fcntl

        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return False
        except OSError:
            return False  # Not known: it is asked again at the next step.
        fcntl.flock(handle, fcntl.LOCK_UN)
        return True

    def _reap(self, job: _Job, now: float) -> None:
        for process in [process for process in job.processes.values() if process.handle is not None]:
            assert process.handle is not None
            if not self._ended(process.handle):
                continue
            os.close(process.handle)
            del job.processes[process.id]
            job.seen.discard(process.id + ".json")
            for path in ((job.requests / (process.id + ".json")) if job.requests is not None else None,
                         (job.grants / process.id) if job.grants is not None else None):
                if path is not None:
                    try:
                        path.unlink()
                    except OSError:
                        pass
            if process.threads and process.module is not None:
                wrote = self._wrote(process)
                if wrote is False:
                    job.failures += 1
                    if len(job.failed) < FAILED_LISTED:
                        job.failed.append(process.module)
                    if job.failed_at is None:
                        job.failed_at = now
                if process.peak:
                    self._record(process.module, process.peak, now - process.granted_at, completed=wrote is True)

    def _wrote(self, process: _Process) -> bool | None:
        """Whether a compile that was granted and has ended wrote its module's compiled file: it
        is there, and no older than the permit. Lean writes none for a module with an error, and
        Lake leaves the file where the compiler wrote it (it links it into its cache), so False
        is a failed compile, or one that was stopped. None where nothing says: the request named
        no output below its build's directory, or the file cannot be read."""
        if process.output is None:
            return None
        try:
            status = os.lstat(process.output)
        except FileNotFoundError:
            return False
        except OSError:
            return None
        if not stat.S_ISREG(status.st_mode):
            return None
        return status.st_mtime >= process.granted_wall - WRITTEN_SLACK

    def _refuse(self, job: _Job, process: _Process) -> None:
        """Tell a waiting compile of a build that is being ended to end without compiling."""
        assert job.grants is not None
        try:
            temporary = job.grants / (process.id + ".tmp")
            temporary.write_text(f"{REFUSED}\n", encoding="ascii")
            os.replace(temporary, job.grants / process.id)
        except OSError as error:
            logger.warning("Lean job %s: a compile could not be refused (%s); it is tried again", job.id, error)
            return
        process.refused = True
        job.refusals += 1

    def _unmeasured(self) -> int:
        """What the compile of a module that was never measured is expected to hold, margin
        included: worked out again only when the number of measured modules has changed."""
        count = len(self.sizes)
        if self._usual is None or self._usual[0] != count:
            usual = UNMEASURED
            if count >= UNMEASURED_MODULES:
                sizes = sorted(list(self.sizes.values()))
                usual = sizes[min(len(sizes) - 1, int(len(sizes) * UNMEASURED_SHARE))]
            self._usual = (count, max(MIN_MEMORY, int(usual * SAFETY)))
        return self._usual[1]

    def _record(self, module: str, peak: int, seconds: float, *, completed: bool = False) -> None:
        """A compile of `module` ended, having held `peak` for `seconds`. A higher peak counts at
        once. A lower one counts a tenth at a time from a compile that ran at least
        COMPLETE_SHARE of what the module's last full compile ran. A shorter one that failed at
        its first lines, or that its build's end stopped, held little and says nothing of the
        next: it moves nothing down. A shorter one that wrote the module's compiled file
        (`completed`) was a full compile of a module that has changed, and the module's seconds
        and size become what it ran and held: a module rewritten to
        compile quickly would otherwise stay on record with its old time and size, since no
        compile of it reaches half of that time again, and wait for memory it does not need. The build names the module, runs the
        process and writes that file, so one build can move a size down to what a process of
        its own held; the module's next compile is measured and puts it up at once."""
        size, usual = self.sizes.get(module), self.seconds.get(module)
        full = usual is None or seconds >= COMPLETE_SHARE * usual
        if size is None or peak >= size or (completed and not full):
            self.sizes[module] = peak
        elif full:
            self.sizes[module] = max(peak, int(size * 0.9))
        if full or completed:
            self.seconds[module] = seconds
        self._finished.append((module, self.sizes[module], self.seconds.get(module, seconds)))

    def _measure(self, job: _Job) -> None:
        """The private memory of each compile that runs. A compile is found among the job's
        processes by the source file on its command line, after the registered compiler's path
        (the compiler itself, or the gate that becomes it): the number its request gives is the
        sandbox's own."""
        running = [process for process in job.processes.values() if process.threads and process.handle is not None]
        if not running or job.pids is None:
            return
        if any(process.pid is None for process in running):
            sources = {process.source: process for process in running if process.pid is None and process.source}
            try:
                pids = job.pids()
            except OSError:
                pids = []
            taken = {process.pid for process in running}
            for pid in pids:
                if pid in taken or not sources:
                    continue
                try:
                    with open(f"/proc/{pid}/cmdline", "rb") as stream:
                        arguments = stream.read(REQUEST_BYTES).decode("utf-8", "replace").split("\0")
                except OSError:
                    continue
                for index, argument in enumerate(arguments[1:], 1):
                    process = sources.get(argument)
                    if process is not None and (job.lean is None or job.lean in arguments[:index]):
                        del sources[argument]
                        process.pid = pid
                        break
        for process in running:
            if process.pid is not None:
                process.memory = process_memory(process.pid)
                process.peak = max(process.peak, process.memory)

    def _grant(self, job: _Job, process: _Process, threads: int, now: float) -> bool:
        if process.waiter is not None:
            if not self._answer(process, threads):
                return False  # Its event loop has closed: nobody waits any more.
        else:
            assert job.grants is not None
            try:
                temporary = job.grants / (process.id + ".tmp")
                temporary.write_text(f"{threads}\n", encoding="ascii")
                os.replace(temporary, job.grants / process.id)
            except OSError as error:
                logger.warning("Lean job %s: a compile permit could not be written (%s); it is tried again",
                               job.id, error)
                return False
        process.threads, process.granted_at, process.granted_wall = threads, now, self.wall()
        return True

    @staticmethod
    def _answer(process: _Process, threads: int | None) -> bool:
        waiter = process.waiter
        assert waiter is not None

        def answer() -> None:
            if not waiter.done():
                waiter.set_result(threads)
        try:
            waiter.get_loop().call_soon_threadsafe(answer)
        except RuntimeError:
            return False
        return True
