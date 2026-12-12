"""The Lean service's core: its jobs, the scheduling loop, execution and measurement.

Clients submit jobs and wait for them. A development check (interactive lane) belongs to
its client: when nobody waits for it any more it is abandoned. An official check (job
lane) is the shared, durable record of one frozen input: the same input under the same
environment is one job, its definitive result is reused, and it survives pauses, client
restarts and the service's own restarts. Every second the scheduler decides what runs;
the service carries that out and measures each job's processes, so that the next similar
job is sized from what this one really used.
"""
from __future__ import annotations

import asyncio
import functools
import logging
import math
import os
import shutil
import time
from collections import deque
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any
from uuid import uuid4

from .. import cgroups, offload
from ..coordination.models import REPLAY_SETTINGS, LeanServiceConfig
from ..coordination.storage import collected, collected_thread_call, digest
from ..lake_adopt import ADOPT
from ..lake_build import integrator_replay_groups
from ..lake_dedupe import SlotDeduper
from ..process import ProcessRunner, process_environment
from ..registry import RegistryError
from . import machine as machine_module
from .executor import (
    JobSpec,
    content_key,
    development_digest,
    memory_limited,
    repeated_timeout_reason,
    run_check,
    stopped_reason,
    timed_out,
)
from .osjobs import JobGroup
from .permits import Held, Permits, stand_in
from .sandbox import Unsandboxed
from .scheduler import (
    CLASSES,
    GIB,
    Job,
    Machine,
    Policy,
    allowances,
    idle_allowances,
    kept_memory,
    kept_threads,
    pinned_waiting,
    plan,
    rank,
    spare_memory,
)
from .sessions import SessionPool
from .store import Store, prepare_result
from .warm import WarmSet

logger = logging.getLogger(__name__)
# What the operator may change while the service runs (LeanService.set_settings), and what takes
# a restart of the service to change. The operator's values are kept in the store and stand in
# for project.toml's until they are reset.
LIVE_SETTINGS = ("integrator_first", "integrator_min_threads", "integrator_spare_threads", "integrator_threads",
                 "validation_threads", "validation_idle_threads", "validation_slots", "per_owner", "compile_threads",
                 *REPLAY_SETTINGS)
RESTART_SETTINGS = ("compile_permits",)
# Per Lean process, until jobs like it have been measured.
DEFAULT_MEMORY, DEFAULT_COMMIT = 27 * GIB // 20, 33 * GIB // 20  # 1.35 and 1.65 GiB
MIN_MEMORY, MIN_COMMIT = GIB, 5 * GIB // 4
# A development check that a resident session serves is sized by what its session held.
SESSION_MEMORY, SESSION_COMMIT = MIN_MEMORY, MIN_COMMIT  # One on modules no session has measured.
SESSION_MIN_MEMORY, SESSION_MIN_COMMIT = GIB // 2, 3 * GIB // 4
# A job's committed memory is its private memory, resident or swapped out, and the scheduler
# compares its size with exactly that. A recorded size is taken at no more than this many times the
# job's memory.
COMMIT_OVER_MEMORY = 1.5
DEFAULT_SECONDS = {"interactive": 60.0, "official": 180.0, "integrator": 900.0}
SAFETY = 1.15  # Estimates are the last observed peak with this margin.
# A development check nobody has asked about for this long is abandoned. A waiting client asks every
# 25 s (client.POLL_SECONDS), asks again after a poll that timed out for as long as this
# (client.UNANSWERED_SECONDS), and cancels the check itself when it stops waiting; this is for a
# client that is gone. It must outlast a client that only stands still.
CLIENT_SECONDS = 300.0
SAMPLE_SECONDS = 10.0
TICK_SECONDS = 1.0
# A validation's build keeps the threads its CPU over this long shows it uses, plus one
# (_release_idle_threads): its Lake build may start no more processes than it was given, so this
# overcommits the machine by at most a validation's few threads (validation_threads).
RELEASE_WINDOW_SECONDS = 120.0
# A build that kept fewer threads than it started with has them back once its CPU over this long
# shows it uses what it kept: its Lake may still start as many processes as it was started with.
REGAIN_WINDOW_SECONDS = 20.0
# A reading of free memory serves this long while the next ones fail; past it free memory is
# unknown and nothing starts or resumes: taken as unlimited, it would start every queued check.
MEASUREMENT_SECONDS = 30.0
# A job's cgroup that could not be removed is tried again after this long, doubling to the most.
CLEANUP_SECONDS, CLEANUP_MAX_SECONDS = 5.0, 300.0
# A job that could not start stays queued and is tried again after this long, doubling to the most;
# meanwhile other jobs may start.
START_RETRY_SECONDS, START_RETRY_MAX_SECONDS = 1.0, 60.0
# bwrap, which the Codex sandbox runs, refuses a command of more than 9,000 arguments in all. A
# longer command reads its arguments from a file instead (argument_file_command). Its shell still
# hands them to the program in one exec, which Linux limits to 2 MiB of arguments and environment: a
# build names only the modules no other one imports (lake_build.lake_targets).
ARGUMENT_FILE_LIMIT = 1000
# A job's cgroup may hold, in memory, `process_memory_gib` for each of its threads and this much
# beside: the Library .olean pages it reads are charged to the first cgroup that reads them, and
# a development check whose own memory stays within its limit must not lose them to reclaim.
JOB_MEMORY_SLACK_GIB = 8
MAX_RECENT_DEV_TIMEOUTS = 256


def job_memory_limits(config: LeanServiceConfig, threads: int) -> dict[str, int]:
    """The bounds of a job's, or a resident session's, cgroup (JobGroup): the kernel keeps what its
    processes hold in memory within `process_memory_gib` for each thread, plus the pages it reads
    (JOB_MEMORY_SLACK_GIB), and as much again in swap, so that one whose growth outruns the
    service's one-second measurement (_limit_memory) takes neither the machine's memory nor its
    swap. Without a process limit there is no bound."""
    if not config.process_memory_gib:
        return {}
    own = config.process_memory_gib * max(1, threads) * GIB
    return {"memory_max": int(own + JOB_MEMORY_SLACK_GIB * GIB), "swap_max": int(own)}


def measure_memory() -> tuple[int, int] | None:
    """Free memory and commit (machine.memory), within the service's own scope's memory limit."""
    return machine_module.memory(cgroups.current_root())


def argument_file_command(argv, directory: Path) -> tuple[list[str], Path]:
    """`argv` as a short command whose shell, inside the sandbox, reads all its arguments but the
    executable from a file in `directory`: the returned path, for the caller to remove. The shell
    splits the file at whitespace, so no argument may contain any."""
    arguments = [str(item) for item in argv[1:]]
    if any(not item or any(character.isspace() for character in item) for item in arguments):
        raise ValueError("An argument file holds only nonempty arguments without whitespace")
    path = directory / f"arguments-{uuid4().hex}"
    path.write_text("\n".join(arguments) + "\n", encoding="utf-8")
    # `set -f`: the arguments are not file name patterns.
    return ["/bin/sh", "-c", 'set -f; exec "$0" $(cat "$1")', str(argv[0]), str(path)], path


async def carried_out(awaitable):
    """`awaitable` awaited to its end even when the caller is cancelled meanwhile, which is then
    raised. Ending a job is not left halfway: a cgroup taken from the job and never removed, a
    job left running with no run, or its end never recorded."""
    task = asyncio.ensure_future(awaitable)
    cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            cancelled = True
        except BaseException:
            break
    if cancelled:
        if not task.cancelled():
            task.exception()
        raise asyncio.CancelledError
    return task.result()


def estimate_key(spec: JobSpec) -> str:
    """Whose measurements size the job: development checks of the same modules, or the same
    frozen snapshot checked again. A job nothing like has run yet takes the defaults.

    A check of a snapshot names every module of the Library, so by its modules it would share its
    history with every candidate on the same Library, whatever each changed. By its snapshot, a
    candidate tried again is sized as it measured, and no other candidate is."""
    request = spec.request
    if request.snapshot is not None:
        return digest({"kind": spec.kind, "snapshot": request.snapshot, "replay": request.kernel_replay,
                       "inspections": len(request.inspections)})
    return digest({"kind": spec.kind, "modules": sorted(request.modules), "replay": request.kernel_replay,
                   "inspections": len(request.inspections), "official": False})


# The replay settings a check that waits goes on following (LeanService._follow): those of the
# checks of a frozen snapshot. Not the deferred replay of an initial Library, whose setting says
# whether the operator may ask for that replay: one asked for is not turned into a check without
# it. And not a development check's: it waits for minutes, and where it runs (a resident session,
# its worker's directory or a build slot) was decided with its choice (_sched).
FOLLOWED_SETTINGS = frozenset(REPLAY_SETTINGS) - {"replay_deferred", "replay_dev_checks"}


def with_replay(spec: JobSpec, replay: bool) -> tuple[JobSpec, str | None, str, str]:
    """`spec` with this replay choice, and what a job's row keeps of it: its content key, its
    estimate key and its JSON. A check of a snapshot names every module of the Library
    (megabytes of JSON), so this runs on a thread."""
    changed = spec.model_copy(update={"request": spec.request.model_copy(update={"kernel_replay": replay})})
    return changed, content_key(changed), estimate_key(changed), changed.model_dump_json()


def threads_in_use(samples, assigned: int, window: float = RELEASE_WINDOW_SECONDS) -> int | None:
    """The threads a running build needs, from its CPU over the last `window` seconds (`samples`:
    monotonic time and CPU seconds): the cores it used, rounded up, plus one, and never more than
    it holds; None until its samples span the window."""
    if len(samples) < 2 or samples[-1][0] - samples[0][0] < window:
        return None
    cores = (samples[-1][1] - samples[0][1]) / (samples[-1][0] - samples[0][0])
    return min(assigned, max(1, math.ceil(cores) + 1))


def cores_used(samples, window: float) -> float | None:
    """The cores a running job used over the last `window` seconds or a little more, from its
    samples (monotonic time and CPU seconds); None until they span that long."""
    if len(samples) < 2:
        return None
    latest, cpu = samples[-1]
    for at, before in reversed(samples):
        if latest - at >= window:
            return (cpu - before) / (latest - at)
    return None


class ServiceJob:
    def __init__(self, row: dict[str, Any], spec: JobSpec, sched: Job):
        self.id = row["id"]
        self.row = row
        self.spec = spec
        self.sched = sched
        self.group: JobGroup | None = None
        self.task: asyncio.Task | None = None
        self.scratch: Path | None = None
        self.done = asyncio.Event()
        self.runnable = asyncio.Event()
        self.runnable.set()
        # Held while its processes are frozen or thawed and its state is set to say so. The plan's
        # suspend and resume, the operator's freeze and the sampler's freeze of what started in a
        # suspended job each wait on a thread for the cgroup, and each decides by the job's state:
        # one at a time, and by the state as it is once the one before has ended. Otherwise
        # the sampler could read `suspended` while a resume waits for its thaw and freeze the job
        # after it: a job recorded as running that uses no CPU.
        self.freezing = asyncio.Lock()
        self.cancel_requested = False
        self.abandoned = False
        self.memory_limited: int | None = None  # What its largest process held when it was stopped for it.
        self.peak_observed = 0  # The most private memory its processes and borrowed sessions held at a sample.
        self.borrowed: list[JobGroup] = []  # A resident session's processes, while this job uses them.
        # The most its borrowed sessions held at a sample, private and committed: they size the
        # next check of the same modules (_record).
        self.peak_borrowed = self.peak_borrowed_commit = 0
        # What its session checks (worker, directory) if a resident session serves it, and whether
        # its run still has to reach that session: it then takes a place in the pool (_session_places).
        request = spec.request
        self.session_key = (str(row["owner"]), SessionPool.directory_of(request)) if sched.session else None
        self.session_claim = False
        self.suspended_since: float | None = None
        self.run_paused_base = 0.0  # Suspended seconds before the current run started.
        self.peak_committed = 0
        self.cpu_seconds = 0.0
        # Its current run's (monotonic time, CPU seconds), over RELEASE_WINDOW_SECONDS.
        self.cpu_samples: deque[tuple[float, float]] = deque()
        self.start_failures = 0  # In a row; a start resets it.
        self.start_retry_at = 0.0  # A queued job whose start failed is not started before then.
        # Its current run: the threads it started with, the most private memory its own processes
        # held (read as its cgroup is released), and whether it was stopped for want of memory.
        self.run_threads = 0
        self.run_peak = 0
        self.exhausted = False
        self.run_starved = 0.0  # What the permits counted of `starved` in its current run.
        # With compile permits: the seconds it had processes waiting for a permit and none running,
        # in all its runs. They count as its suspended time does: not toward a time limit.
        self.starved = 0.0
        # Whether its check builds in a build slot as far as its request tells (Job.slot, which
        # also counts a check that turns out to), and the seconds it was queued while every
        # build slot was taken, in all.
        self.slot = sched.slot
        self.slot_queue = 0.0
        # Clear while its build waits for a build slot, or for the job's threads once it has
        # one (Job.lent): the job then holds no thread.
        self.threaded = asyncio.Event()
        self.threaded.set()

    def paused_total(self, now: float) -> float:
        return self.row["suspended_seconds"] + (now - self.suspended_since if self.suspended_since else 0.0)

    def idle_total(self, now: float) -> float:
        """The seconds it could not run: suspended, or waiting for a permit with nothing running."""
        return self.paused_total(now) + self.starved


@dataclass
class Lingering:
    """A job's cgroup that could not be removed. Something of the job may still run in it, so until
    it is removed (`_keep_removing`, without a time limit) its threads stay taken, its scratch stays,
    and the job, if it was queued again, does not start a second run beside the first."""
    group: JobGroup
    threads: int
    scratch: Path | None
    since: float
    task: asyncio.Task | None = None


class JobRunner:
    """Starts a job's Lean and Lake processes: in its cgroup, in the sandbox, never while it is
    suspended, and with its suspended time left out of any timeout."""

    # A build that takes compiled outputs from an earlier build is started from the stand-in
    # toolchain here (run), so lake_build does not choose that toolchain's Lake itself.
    stand_in_builds = True

    def __init__(self, service: LeanService, job: ServiceJob):
        self.service = service
        self.job = job
        self._ended_early: dict | None = None  # Of its last Lake build (build_ended_early).
        # The kernel's kills in each borrowed session's cgroup when the job took it, and how many
        # of the session's processes it killed while the job used it.
        self._kills_at_borrow: dict[int, int] = {}
        self.session_kills = 0

    def paused_seconds(self) -> float:
        """How long the job has been suspended, or kept waiting for a permit with nothing of it
        running, in all: a time limit leaves that out."""
        return self.job.idle_total(self.service.clock())

    def build_ended_early(self) -> dict | None:
        """If the Lake build this runner ran last was ended after an error in one of its modules
        (permits.Permits.built): what was done, for the build's report. Read once."""
        ended, self._ended_early = self._ended_early, None
        return ended

    def memory_stop(self) -> tuple[str, float, int] | None:
        """When the service stopped the job for its memory: its lane, the limit in GiB and what
        its largest process held (executor.memory_limited)."""
        if self.job.memory_limited is None:
            return None
        return self.job.sched.lane, self.service.config.process_memory_gib, self.job.memory_limited

    def session_unavailable(self) -> None:
        """No session serves the job after all: it takes no place in the pool, and builds in a
        build slot."""
        self.job.session_claim = False
        self.job.sched.slot = True

    def slot_waiting(self) -> None:
        """The job's build finds every build slot held and waits for one
        (lake_build._compilation_slot): until it has one the job holds no thread."""
        self.service.slot_waiting(self.job)

    async def slot_taken(self) -> None:
        """Its build has a slot after that wait: return once the job has its threads again."""
        await self.service.slot_taken(self.job)

    @contextmanager
    def shared_build_slot(self, workspace: Path):
        from ..lake_slot import bind_slot
        from .sandbox import CodexSandbox

        with bind_slot(workspace, isinstance(self.service.sandbox, CodexSandbox)) as slot:
            try:
                yield slot
            finally:
                # Also give back the allocation when Lake or checkpointing failed.
                if self.job.sched.shape == "replay":
                    self._single_phase()

    def _single_phase(self) -> None:
        sched = self.job.sched
        sched.shape = "single"
        if getattr(self.service, "permits", None) is None:
            sched.elastic = None
            if sched.assigned > 1:
                sched.assigned = 1
                self.service.wake()

    @contextmanager
    def replay_pool(self, pending: int, threads: int):
        """The Integrator's replay width. Each helper still takes a permit when permits are enabled."""
        sched = self.job.sched
        if sched.shape != "replay":
            yield None
            return
        try:
            width = min(sched.most(), self.service.threads)
            if self.service.permits is None:
                # A long Lake build may have lent idle cores while reserving their memory.
                # Reclaim only free cores from its original grant, respecting waiting jobs.
                available = sched.assigned
                if sched.elastic is not None and sched.state == "running":
                    jobs = [job.sched for job in self.service.jobs.values()]
                    used = sum(job.assigned for job in jobs if job.state == "running" and job is not sched)
                    reserved = kept_threads(jobs, self.service.policy)
                    reserved += sum(job.lent for job in jobs if job.regains is not None)
                    # As _machine: the threads of a cgroup that could not be removed are not free.
                    reserved += sum(item.threads for item in self.service.lingering.values())
                    available = max(available, self.service.threads - used - reserved)
                width = min(width, threads, available)
            width = max(1, min(width, integrator_replay_groups(pending, max(1, width))))
            if self.service.permits is None:
                sched.assigned, sched.elastic = width, None
                self.service.wake()
            yield width
        finally:
            self._single_phase()

    def borrow(self, group: JobGroup) -> None:
        """While the job uses a resident session, suspending the job suspends the session too."""
        self.job.session_claim = False
        self.job.borrowed.append(group)
        self._kills_at_borrow[id(group)] = group.oom_kills()
        if self.job.sched.state == "suspended":
            group.suspend()

    def give_back(self, group: JobGroup) -> None:
        if group in self.job.borrowed:
            self.job.borrowed.remove(group)
            self.session_kills += self._session_kills(group)
            self._kills_at_borrow.pop(id(group), None)
            if group.suspended:
                group.resume()

    def _session_kills(self, group: JobGroup) -> int:
        return max(0, group.oom_kills() - self._kills_at_borrow.get(id(group), 0))

    def kernel_kills(self) -> int:
        """How many of the job's processes, its borrowed sessions' included, the kernel ended for
        want of memory during its run."""
        own = self.job.group.oom_kills() if self.job.group is not None else 0
        return own + self.session_kills + sum(self._session_kills(group) for group in self.job.borrowed)

    async def run(self, argv, *, cwd: Path, timeout: float | None = None, output_limit: int = 1048576,
                  env=None, stdin: bytes | None = None):
        from ..lake_slot import current_slot
        from .sandbox import CodexSandbox

        job, service = self.job, self.service
        await job.runnable.wait()
        build = Path(argv[0]).name == "lake" and "build" in argv[1:2]
        if build:
            job.sched.shape = "build"
        assert job.scratch is not None
        # The sandbox lets a process write its working directory, so a process that needs no
        # particular one, such as a version probe, runs in the job's scratch directory.
        lake = Path(job.spec.request.blobs).parent / "lake"
        if not any(Path(cwd).resolve().is_relative_to(root.resolve())
                   for root in (lake / "workspaces", lake / "sessions", job.scratch)):
            cwd = job.scratch
        temporary = job.scratch / "tmp"
        temporary.mkdir(parents=True, exist_ok=True)
        environment = dict(env if env is not None else process_environment())
        environment["TMPDIR"] = str(temporary)
        slot = current_slot()
        sandbox = service.sandbox if slot is not None and isinstance(service.sandbox, CodexSandbox) else None
        writable = [job.scratch]
        if sandbox is not None and slot is not None:
            if build:
                if Path(cwd) != slot.root:
                    raise ValueError("Shared Lake build outside its locked slot")
                writable.append(slot.root / ".lake")
                writable.extend(slot.packages)
        else:
            writable.insert(0, Path(cwd))
        if environment.get("LAKE_CACHE_DIR"):
            writable.append(Path(environment["LAKE_CACHE_DIR"]))
        for directory in writable:
            # Created here, so that the sandbox can grant them.
            directory.mkdir(parents=True, exist_ok=True)
        permits, permit, arguments = getattr(service, "permits", None), None, None
        launched = False  # Whether a process of this call may have run in the slot.
        try:
            registered = Path(argv[0])
            if build and (permits is not None or environment.get(ADOPT)):
                # From the stand-in toolchain, whose compiler asks for a permit (permits.py) and
                # takes the outputs of an earlier build where the build has approved it
                # (lake_adopt.py).
                argv = [str(await asyncio.to_thread(service.stand_in_lake, job, registered)), *argv[1:]]
            if permits is not None and build:
                # Lake starts wide, and each of its compiles asks for a permit; the scheduler
                # decides how many run.
                grace = getattr(service, "error_grace", None)
                environment.update(await asyncio.to_thread(functools.partial(
                    permits.build, job.id, job.scratch / "permits", root=Path(cwd), lean=registered.with_name("lean"),
                    end_after_error=grace(job.sched) if callable(grace) else None)))
                environment["LEAN_NUM_THREADS"] = str(service.width(job.sched))
            elif permits is not None:
                permit = await permits.acquire(job.id)  # A Lean process the check starts itself.
            if len(argv) > ARGUMENT_FILE_LIMIT:
                argv, arguments = argument_file_command(argv, temporary)
            tag = "slot-" + uuid4().hex if sandbox is not None else ""
            if sandbox is not None and slot is not None:
                command, environment = sandbox.wrap_slot(
                    argv, cwd=Path(cwd), env=environment, writable=writable,
                    lake=slot.root / ".lake" if build else None, attestation=tag)
            else:
                command, environment = service.sandbox.wrap(argv, cwd=Path(cwd), env=environment, writable=writable)
            base = job.idle_total(service.clock())
            launched = True
            result = await service.process_runner.run(
                command, cwd=cwd, timeout=timeout, output_limit=output_limit, env=environment, stdin=stdin,
                group=job.group, register=False, paused=lambda: job.idle_total(service.clock()) - base)
            if slot is not None:
                slot.quiet &= result.tree_quiet
                first, newline, rest = result.stderr.partition("\n")
                if (not slot.quiet or result.error or result.timed_out or result.output_limited
                        or not newline or first != tag + "=isolated"):
                    slot.confined = False
                elif build:
                    slot.attested = True
                if newline and first in (tag + "=isolated", tag + "=verify"):
                    result = replace(result, stderr=rest)
            return result
        except asyncio.CancelledError:
            if slot is not None:
                # ProcessRunner drains the cancelled process tree. Without its attestation
                # the slot verifies fully before retaining the already quiescent build.
                slot.confined = False
            raise
        except BaseException:
            if slot is not None:
                slot.confined = False
                if launched:
                    # Before a process was started nothing ran in the slot, and its receipt
                    # stands: an error in the preparation (a permit, the stand-in toolchain, the
                    # argument file) is no reason to rebuild the slot's outputs.
                    slot.quiet = False
            raise
        finally:
            if arguments is not None:
                arguments.unlink(missing_ok=True)
            if permits is not None:
                if build:
                    self._ended_early = await asyncio.to_thread(permits.built, job.id)
                else:
                    permits.release(job.id, permit)
            if build:
                if slot is not None and getattr(job.sched, "lane", None) == "integrator" and job.spec.request.kernel_replay:
                    job.sched.shape = "replay"  # Keep the build allocation until the replay pool is sized.
                else:
                    self._single_phase()


class LeanService:
    def __init__(self, root: Path, config: LeanServiceConfig | None = None, *, sandbox=None, runner=None,
                 measure=None, threads: int | None = None, clock=time.time, session_command=None):
        self.root = Path(root).resolve()
        self.base_config = config or LeanServiceConfig()  # As project.toml has it.
        self.state_dir = self.root / ".task-based" / "lean-service"
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.store = Store(self.state_dir / "service.sqlite3", result_days=self.base_config.result_days)
        self._settings_lock = asyncio.Lock()
        self._admission_lock = asyncio.Lock()
        # The operator's settings stand in for project.toml's (set_settings); `config` is what
        # the service runs with.
        stored = self.store.settings()
        self.paused_lanes: set[str] = set(stored.pop("paused_lanes", [])) & set(CLASSES)
        self.overrides: dict[str, Any] = {name: value for name, value in stored.items()
                                          if name in LIVE_SETTINGS + RESTART_SETTINGS}
        self.config = self._configured(LIVE_SETTINGS + RESTART_SETTINGS)
        self.deduper = SlotDeduper(self.root / ".task-based" / "objects" / "lake")
        self.sandbox = sandbox or Unsandboxed()
        self.process_runner = runner or ProcessRunner()
        self.measure = measure or measure_memory
        self.threads = threads or self.config.threads or machine_module.logical_cores()
        self.clock = clock
        self.instance = uuid4().hex
        self.jobs: dict[str, ServiceJob] = {}
        self.finished: dict[str, ServiceJob] = {}  # Recent, for clients still waiting.
        # Exact development timeouts during this service's lifetime, indexed separately from proof evidence.
        self._dev_timeouts: dict[tuple[str, str], tuple[str, float]] = {}
        self.lingering: dict[str, Lingering] = {}  # By job ID.
        # Job records whose write failed, by job ID: the job's row and the fields to write from it
        # again each second (_write), and since when writes have been failing.
        self._unwritten: dict[str, tuple[dict[str, Any], set[str]]] = {}
        self._unwritten_since: float | None = None
        self._measured: tuple[float, tuple[int, int]] | None = None  # The last reading of free memory.
        self._memory_unknown = False
        self.policy = Policy(per_owner=self.config.per_owner, aging_seconds=self.config.aging_minutes * 60,
                             validation_slots=self.config.validation_slots,
                             validation_threads=self.config.validation_threads,
                             validation_idle_threads=self.config.validation_idle_threads or 0,
                             integrator_threads=self.config.integrator_threads,
                             integrator_first=self.config.integrator_first,
                             integrator_spare_threads=self.config.integrator_spare_threads,
                             compile_threads=self.config.compile_threads,
                             paused_lanes=frozenset(self.paused_lanes),
                             large_memory=machine_module.large_memory(self.config.large_memory_gib,
                                                                      self.config.service_memory_gib))
        # With `compile_permits`, every Lean process of a job asks before it runs (permits.py).
        self.permits: Permits | None = (Permits(self.state_dir / "permits", compile_threads=self.config.compile_threads)
                                        if self.config.compile_permits else None)
        self._held: dict[str, Held] = {}  # What each job's processes held and asked for at the last decision.
        self._integrator_has_machine = False
        self._spared: set[str] = set()  # The development checks that go on while it has (scheduler.allowances).
        self._slots_full: float | None = None  # When the last decision was made, if no build slot was free then.
        self._wake = asyncio.Event()
        self._tasks: list[asyncio.Task] = []
        self._closing = False
        self._cpu = machine_module.CpuMeter()
        # How the builds in shared slots were verified since this start (_note_slot_io, status).
        self._slot_io: dict[str, Any] = {"builds": 0, "verified_in_full": 0, "reasons": {}}
        self._last: dict[str, float | int | None] = {"memory_available": None, "commit_available": None,
                                                    "cpu_busy": None}
        self.warm: WarmSet | None = None  # Set by the server: the library pages it keeps resident.
        # Seconds the event loop ran the sampling timer late, in all: blocking work on the loop
        # delays every running job, and each job's result gives its share (`event_loop_lag`).
        self.loop_lag = 0.0
        # A session's server keeps the threads a single Lean process is given, though its checks
        # are charged one: it elaborates one file, and rarely uses a second core.
        self.sessions = SessionPool(sandbox=self.sandbox, limit=self.config.sessions,
                                    idle_seconds=self.config.session_idle_minutes * 60, command=session_command,
                                    group_limits=job_memory_limits(self.config, 1),
                                    threads=self.policy.single_threads)
        self.warm_changed = asyncio.Event()

    # Lifecycle

    async def start(self) -> None:
        # Each check's reading, syncing and hashing of the Library runs in these processes, so
        # checks use the machine's cores instead of sharing this process's one interpreter.
        await asyncio.to_thread(offload.configure, self.config.bookkeeping_processes)
        now = self.clock()
        for row in await asyncio.to_thread(self.store.live):
            spec = JobSpec.model_validate_json(row["spec_json"])
            restarted = row["state"] != "queued"
            row.update(state="queued", requeues=row["requeues"] + int(restarted),
                       last_polled_at=now if spec.lane == "interactive" else row["last_polled_at"])
            estimate = await self._estimate(spec)
            job = ServiceJob(row, spec, self._sched(row["id"], spec, estimate, row["submitted_at"]))
            job.sched.requeues = row["requeues"]
            # What each of its processes held before it was stopped, and the threads it may start
            # with if that was for want of memory (_stopped).
            job.sched.held_each = row.get("held_each") or 0
            job.sched.held_processes = row.get("held_processes") or 0
            job.sched.narrowed = row.get("thread_limit") or 0
            # What the operator set for it stays with it.
            job.sched.pinned, job.sched.paused = row.get("pinned_at"), bool(row.get("paused"))
            self._size_threads(job)
            self.jobs[job.id] = job
            await self._write(job, "state", "requeues", "last_polled_at")
        # Nothing has started yet, so every job takes its kind's replay setting as it is now:
        # the operator's, or project.toml's as it was read at this start.
        await self._follow_settings()
        if self.permits is not None:
            for module, (memory, seconds) in (await asyncio.to_thread(self.store.module_sizes)).items():
                self.permits.sizes[module], self.permits.seconds[module] = memory, seconds
            self.permits.start()
        self._tasks = [asyncio.create_task(self._schedule_loop(), name="lean-service-schedule"),
                       asyncio.create_task(self._sample_loop(), name="lean-service-sample")]
        self.wake()

    async def close(self) -> None:
        """Stop: running jobs are queued again for the next start."""
        self._closing = True
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        await self.sessions.close()
        running = [job.task for job in self.jobs.values() if job.task is not None and not job.task.done()]
        for task in running:
            task.cancel()
        await asyncio.gather(*running, return_exceptions=True)
        removing = [item.task for item in self.lingering.values() if item.task is not None]
        for task in removing:
            task.cancel()
        await asyncio.gather(*removing, return_exceptions=True)
        if self.permits is not None:
            await asyncio.to_thread(self.permits.stop)
            await self._keep_sizes()
        for group in [*(job.group for job in self.jobs.values() if job.group is not None),
                      *(item.group for item in self.lingering.values())]:
            try:
                await asyncio.to_thread(group.close)
            except Exception:
                logger.exception("A Lean job's cgroup cannot be removed; the service's unit ends what is left in it")
        await self._flush()
        if self._unwritten:
            # Their jobs are queued again at the next start, as the store still shows them live.
            logger.error("The records of %d Lean jobs could not be written before the service stopped",
                         len(self._unwritten))
        await asyncio.to_thread(offload.shutdown)
        self.store.close()

    def wake(self) -> None:
        self._wake.set()

    # Client operations

    async def submit(self, body: dict[str, Any]) -> dict[str, Any]:
        if "validation_attempt" in body:
            async with self._admission_lock:
                # Finish binding the job even if the HTTP request disconnects.
                return await collected(asyncio.create_task(self._submit_validation(body)))
        setting = body.get("replay_setting")
        spec = JobSpec.submitted(body, self.config)
        key = await asyncio.to_thread(content_key, spec)
        repeated = await self._timed_out_submission(spec)
        async with self._admission_lock:
            wanted = self._followed(setting)
            if wanted is not None and spec.request.kernel_replay != wanted:
                # The operator changed the setting while the check's identity was computed, and
                # the checks that wait have already been given the new choice (_follow_settings).
                spec = JobSpec.submitted(body, self.config)
                key = await asyncio.to_thread(content_key, spec)
            elif repeated is not None:
                result = repeated["result"]
                previous = self._previous_timeout(self._dev_scope(spec), result["sources_sha256"])
                if previous == (repeated["id"], result["retry_at"]):
                    return repeated
            return await collected(asyncio.create_task(self._admit(spec, key, uuid4().hex, setting)))

    def _dev_scope(self, spec: JobSpec) -> str:
        return digest({"owner": spec.owner, "request": spec.request.model_dump(mode="json"),
                       "minutes": self.config.check_minutes, "sessions": bool(self.config.sessions),
                       "compile_threads": self.config.compile_threads})

    def _previous_timeout(self, scope: str, sources: str) -> tuple[str, float] | None:
        key = (scope, sources)
        previous = self._dev_timeouts.get(key)
        if previous is not None and previous[1] <= self.clock():
            del self._dev_timeouts[key]
            return None
        return previous

    async def _timed_out_submission(self, spec: JobSpec) -> dict[str, Any] | None:
        if (not self._dev_timeouts or spec.lane != "interactive" or spec.request.directory is None
                or not self.config.check_minutes):
            return None
        scope = self._dev_scope(spec)
        if not any(s == scope and expiry > self.clock() for (s, _), (_, expiry) in self._dev_timeouts.items()):
            return None
        request = spec.request
        closure = bool(self.config.sessions and (SessionPool.eligible(request) or SessionPool.buildable(request)))
        try:
            sources = await offload.call(development_digest, request, closure)
        except (OSError, ValueError, KeyError, RegistryError):
            return None  # Let the normal check diagnose missing or unreadable working inputs.
        previous = self._previous_timeout(scope, sources)
        if previous is None:
            return None
        job_id, retry_at = previous
        try:
            row = await self.wait(job_id, 0)
        except KeyError:
            return None
        result = row.get("result")
        if not result or self._previous_timeout(scope, sources) != previous:
            return None
        compilation = result["compilation"]
        return {**row, "deduplicated": True, "result": {
            **result, "previous_timeout": job_id, "retry_at": retry_at,
            "compilation": {**compilation, "reason": repeated_timeout_reason(job_id, retry_at)
                            + " " + compilation["reason"]}}}

    async def _admit(self, spec: JobSpec, key: str | None, job_id: str, setting: str | None = None) -> dict[str, Any]:
        """Admit the check, or join the job that already is this check. `setting`: the replay
        setting its submission named, which its choice follows while it waits (_follow)."""
        now = self.clock()
        if key is not None:
            for job in self.jobs.values():
                if job.row["content_key"] == key:
                    await self._upgrade(job, spec)
                    return {**self.view(job), "deduplicated": True}
            stored = await asyncio.to_thread(self.store.reusable, key, kernel_replay=spec.request.kernel_replay)
            if stored is not None:
                return {**self._row_view(stored), "deduplicated": True}
        row = {"id": job_id, "content_key": key, "estimate_key": estimate_key(spec), "lane": spec.lane,
               "kind": spec.kind, "owner": spec.owner, "label": spec.label, "blocking": int(spec.blocking),
               "spec_json": spec.model_dump_json(), "state": "queued", "submitted_at": now,
               "last_polled_at": now, "requeues": 0, "suspensions": 0, "suspended_seconds": 0.0, "threads": 0,
               "replay_setting": setting}
        await asyncio.to_thread(self.store.insert, row)
        estimate = await self._estimate(spec)
        job = ServiceJob(row, spec, self._sched(job_id, spec, estimate, now))
        self.jobs[job_id] = job
        self.wake()
        return {**self.view(job), "deduplicated": False}

    async def _submit_validation(self, body: dict[str, Any]) -> dict[str, Any]:
        """Bind the attempt to its job and that job's replay choice durably before admission, in
        one submit. The choice is the named setting's until the job starts (_follow): a job that
        waits is bound with the choice it has now, a job admitted here takes the setting as it
        is, and a job that has started or ended keeps what it ran with."""
        body = body.copy()
        attempt = body.pop("validation_attempt")
        previous = body.pop("previous_job", None)
        recovering = body.pop("recovering", False)
        if not isinstance(attempt, str) or len(attempt) != 64 or any(c not in "0123456789abcdef" for c in attempt):
            raise ValueError("Invalid validation attempt")
        setting = body.get("replay_setting")
        spec = JobSpec.submitted(body, self.config)
        followed = self._followed(setting) is not None
        if spec.lane not in {"official", "integrator"} or spec.request.snapshot is None:
            raise ValueError("A validation attempt requires a frozen official or Integrator check")

        def frozen_inputs():
            return digest({"lane": spec.lane, "setting": body.get("replay_setting"),
                           "request": spec.request.model_dump(mode="json", exclude={"kernel_replay"})})

        inputs = await asyncio.to_thread(frozen_inputs)
        binding = await asyncio.to_thread(self.store.validation_attempt, attempt)
        if binding is None:
            job_id = uuid4().hex
            if recovering:
                # Older TaskHubs can name the previous job, whose choice the attempt then has.
                # With no identifiable admission the check has not started: it takes its
                # setting as it is, as every check that waits does. One that names no setting
                # requires replay.
                if not followed:
                    spec.request.kernel_replay = True
                identity = await asyncio.to_thread(self.store.job_identity, previous) if previous else None
                if identity is not None:
                    for replay in (True, False):
                        spec.request.kernel_replay = replay
                        if identity["content_key"] == await asyncio.to_thread(content_key, spec):
                            break
                    else:
                        # A recipe upgrade can change a key while the recorded request is still available.
                        stored = await asyncio.to_thread(self.store.job_spec, previous)
                        if stored is None:
                            raise ValueError("Cannot verify the previously queued validation inputs")
                        spec.request.kernel_replay = stored.request.kernel_replay
                        if stored.request != spec.request:
                            raise ValueError("The previously queued Lean job has different validation inputs")
                    job_id = previous
            await asyncio.to_thread(self.store.reserve_validation, attempt, inputs, spec.request.kernel_replay, job_id)
            bound = (job_id, spec.request.kernel_replay)
        else:
            if binding["inputs"] != inputs:
                raise ValueError("The validation attempt has different frozen inputs")
            job_id = binding["job_id"]
            bound = (job_id, bool(binding["kernel_replay"]))
            # A job that is here has the choice it waits or runs with, or ran with; the binding
            # follows it (_follow), and is set right below if a write of it was lost.
            known = self.jobs.get(job_id) or self.finished.get(job_id)
            spec.request.kernel_replay = known.spec.request.kernel_replay if known is not None else bound[1]
        key = await asyncio.to_thread(content_key, spec)
        identity = await asyncio.to_thread(self.store.job_identity, job_id)
        if identity is not None:
            if identity["state"] == "done" and identity["outcome"] != "completed":
                return {**await self.wait(job_id, 0), "deduplicated": True}
            if identity["content_key"] == key and (identity["state"] != "done" or identity["has_result"]):
                if live := self.jobs.get(job_id):
                    await self._upgrade(live, spec)
                job = await self.wait(job_id, 0)
                compilation = (job.get("result") or {}).get("compilation") or {}
                if not compilation.get("missing_replay_evidence"):
                    if bound != (job_id, spec.request.kernel_replay):
                        await asyncio.to_thread(self.store.bind_validation_job, attempt, job_id,
                                                spec.request.kernel_replay)
                    return {**job, "deduplicated": True}
            # Expired receipt, missing evidence, or a new checker recipe: another job.
            job_id = uuid4().hex
        wanted = self._followed(setting)
        if wanted is not None and spec.request.kernel_replay != wanted:
            # A job admitted now has not started, so it takes its setting as it is. A check that
            # names no setting keeps the attempt's choice.
            spec.request.kernel_replay = wanted
            key = await asyncio.to_thread(content_key, spec)
        if bound != (job_id, spec.request.kernel_replay):
            await asyncio.to_thread(self.store.bind_validation_job, attempt, job_id, spec.request.kernel_replay)
        job = await self._admit(spec, key, job_id, setting)
        if job["id"] != job_id:
            await asyncio.to_thread(self.store.bind_validation_job, attempt, job["id"])
        return job

    async def wait(self, job_id: str, timeout: float) -> dict[str, Any]:
        job = self.jobs.get(job_id) or self.finished.get(job_id)
        if job is None:
            row = await asyncio.to_thread(self.store.get, job_id, for_waiter=True)
            if row is None:
                raise KeyError(job_id)
            return self._row_view(row)
        job.row["last_polled_at"] = self.clock()
        if not job.done.is_set():
            try:
                await asyncio.wait_for(job.done.wait(), max(0.0, timeout))
            except TimeoutError:
                pass
        job.row["last_polled_at"] = self.clock()
        return self.view(job)

    async def cancel(self, job_id: str) -> dict[str, Any]:
        job = self.jobs.get(job_id)
        if job is None:
            return await self.wait(job_id, 0)
        if job.task is None:
            await self._finish(job, None, "cancelled")
        else:
            job.cancel_requested = True
            job.task.cancel()
            await job.done.wait()
        return self.view(job)

    @staticmethod
    def _state(job: ServiceJob) -> str:
        """A job's state as its views give it. One whose build waits for a build slot, or for
        its threads once it has one, is not shown running: it holds no thread and computes
        nothing (`slot`). To the scheduler and in its row it stays a running job, which is what
        a restart queues again."""
        return "slot" if job.sched.state == "running" and job.sched.lent else job.sched.state

    def view(self, job: ServiceJob) -> dict[str, Any]:
        state = "done" if job.done.is_set() else self._state(job)
        view = {"id": job.id, "lane": job.sched.lane, "owner": job.row["owner"], "label": job.row["label"],
                "blocking": job.sched.blocking, "state": state, "outcome": job.row.get("outcome"),
                "submitted_at": job.row["submitted_at"], "started_at": job.sched.started_at,
                "threads": job.sched.assigned, "requeues": job.row["requeues"],
                "suspensions": job.row["suspensions"], **self._controls(job)}
        if state == "queued":
            queued = sorted((item.sched for item in self.jobs.values() if item.sched.state == "queued"),
                            key=lambda item: rank(item, self.clock(), self.policy))
            view["position"] = 1 + [item.id for item in queued].index(job.id)
        if state == "done":
            view["result"] = job.row.get("result")
        return view

    def _row_view(self, row: dict[str, Any]) -> dict[str, Any]:
        return {"id": row["id"], "lane": row["lane"], "owner": row["owner"], "label": row["label"],
                "blocking": bool(row["blocking"]), "state": row["state"], "outcome": row["outcome"],
                "submitted_at": row["submitted_at"], "started_at": row["started_at"], "threads": row["threads"],
                "requeues": row["requeues"], "suspensions": row["suspensions"],
                **({"result": row["result"]} if "result" in row else {})}

    def status(self) -> dict[str, Any]:
        now = self.clock()
        jobs = sorted(self.jobs.values(), key=lambda job: rank(job.sched, now, self.policy))
        counts = {state: sum(self._state(job) == state for job in jobs)
                  for state in ("running", "queued", "suspended", "slot")}
        return {"instance": self.instance, "pid": os.getpid(), "sandbox": self.sandbox.name,
                "threads": self.threads, "threads_in_use": sum(job.sched.assigned for job in jobs
                                                               if job.sched.state == "running"),
                **self._last, "counts": counts, "sessions": self.sessions.status(),
                # The most builds at once (None: no limit), and the started jobs that build in a
                # slot: no further one starts once they are as many.
                "build_slots": self.config.build_slots or None, "build_slots_taken": self._slots_taken(),
                # Since this start: the builds in shared slots, how many were verified in full
                # (no directory watch, or one that was lost), and why (_note_slot_io).
                "slot_io": {**self._slot_io, "reasons": dict(self._slot_io["reasons"])},
                "jobs": [{"id": job.id, "lane": job.sched.lane, "owner": job.row["owner"], "label": job.row["label"],
                          # With compile permits `threads` is what its processes may hold, and `held`
                          # (below) what they were given. `slot`: its build waits for a build slot,
                          # or for its threads once it has one (`waits_for`), and it holds none.
                          "state": self._state(job), "threads": job.sched.assigned, "blocking": job.sched.blocking,
                          # Its replay choice: its setting's while it waits (_follow), then its own.
                          "kernel_replay": job.spec.request.kernel_replay,
                          **({"waits_for": "slot" if job.sched.regains is None else "threads"}
                             if self._state(job) == "slot" else {}),
                          "seconds": now - (job.sched.started_at if job.sched.state != "queued" and job.sched.started_at
                                            else job.row["submitted_at"]),
                          "private_memory": job.sched.observed_memory,
                          # With compile permits: its processes that wait for one.
                          **({"held": self._held[job.id].used, "waiting": self._held[job.id].waiting}
                             if job.id in self._held else {}),
                          **self._controls(job)}
                         for job in jobs],
                "settings": self.settings(),
                "compile_permits": self.permits is not None,
                "integrator_has_machine": self._integrator_has_machine,
                "cleanup": [{"id": job_id, "threads": item.threads, "seconds": now - item.since}
                            for job_id, item in self.lingering.items()],
                "unwritten": len(self._unwritten),
                "warm": self.warm.status() if self.warm is not None else None}

    # The operator's settings and controls

    def _configured(self, names) -> LeanServiceConfig:
        """project.toml's settings with the operator's values of `names` in their place."""
        return self.base_config.model_copy(update={name: value for name, value in self.overrides.items()
                                                   if name in names})

    def settings(self) -> dict[str, Any]:
        """Each setting the operator may change: its value, whether that is the operator's or
        project.toml's, and what project.toml says. One that takes a restart also says what the
        service runs with until then; `paused_lanes` is the operator's alone."""
        items: dict[str, Any] = {}
        for name in LIVE_SETTINGS + RESTART_SETTINGS:
            configured, changed = getattr(self.base_config, name), name in self.overrides
            items[name] = {"value": self.overrides[name] if changed else configured, "configured": configured,
                           "source": "operator" if changed else "config",
                           **({"running": getattr(self.config, name)} if name in RESTART_SETTINGS else {})}
        items["paused_lanes"] = {"value": sorted(self.paused_lanes), "configured": [],
                                 "source": "operator" if self.paused_lanes else "config"}
        return items

    async def set_settings(self, changes: dict[str, Any]) -> dict[str, Any]:
        """The operator changes settings: a value, or None to give one back to project.toml. They
        are kept in the store, so they outlast the service's restarts. All but `compile_permits`
        hold from the next decision on; thread limits reach a job when it next starts, and at
        once the builds that run by permit. A replay setting holds for the checks submitted from
        then on and for the checks of a frozen snapshot that have not started (_follow); one that
        runs keeps its choice."""
        async with self._settings_lock:
            return await collected(asyncio.create_task(self._set_settings(changes)))

    async def _set_settings(self, changes: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(changes, dict) or not changes:
            raise ValueError("Name the settings to change")
        unknown = sorted(set(changes) - set(LIVE_SETTINGS) - set(RESTART_SETTINGS) - {"paused_lanes"})
        if unknown:
            raise ValueError("Not a setting the operator changes here: " + ", ".join(unknown))
        overrides, lanes = dict(self.overrides), set(self.paused_lanes)
        for name, value in changes.items():
            if name == "paused_lanes":
                lanes = set(value or [])
                if not isinstance(value or [], list) or not lanes <= set(CLASSES):
                    raise ValueError("paused_lanes is a list of " + ", ".join(sorted(CLASSES)))
            elif value is None:
                overrides.pop(name, None)
            else:
                overrides[name] = value
        # Checked as project.toml's own values are: one wrong value changes nothing.
        checked = LeanServiceConfig.model_validate({**self.base_config.model_dump(), **overrides})
        overrides = {name: getattr(checked, name) for name in overrides}
        values = {name: (sorted(lanes) or None) if name == "paused_lanes" else overrides.get(name)
                  for name in changes}
        await asyncio.to_thread(self.store.set_settings, values)
        self.overrides = overrides
        self.config = self._configured(LIVE_SETTINGS).model_copy(update={
            name: getattr(self.config, name) for name in RESTART_SETTINGS})

        def hold(paused: set[str]) -> None:
            self.paused_lanes = paused
            self.policy = replace(
                self.policy, per_owner=self.config.per_owner, validation_slots=self.config.validation_slots,
                validation_threads=self.config.validation_threads,
                validation_idle_threads=self.config.validation_idle_threads or 0,
                integrator_threads=self.config.integrator_threads, integrator_first=self.config.integrator_first,
                integrator_spare_threads=self.config.integrator_spare_threads,
                compile_threads=self.config.compile_threads, paused_lanes=frozenset(paused))
            if self.permits is not None:
                self.permits.compile_threads = max(1, self.config.compile_threads)
            for job in self.jobs.values():
                self._size_threads(job)

        if FOLLOWED_SETTINGS & set(changes):
            # The change holds at once, but a lane it opens stays closed until the checks that
            # wait have the replay choice it sets: none of them starts with the choice of before.
            hold(lanes | self.paused_lanes)
            await self._follow_settings()
        hold(lanes)
        logger.warning("The operator changed Lean service settings: %s", ", ".join(
            f"{name}={changes[name]!r}" for name in sorted(changes)))
        self.wake()
        return self.settings()

    def _controls(self, job: ServiceJob) -> dict[str, Any]:
        """What the operator set for one job, for its views."""
        return {"pinned": job.sched.pinned is not None, "paused": job.sched.paused, "most": job.sched.most(),
                **({"thread_cap": job.row["thread_cap"]} if job.row.get("thread_cap") else {})}

    def _size_threads(self, job: ServiceJob) -> None:
        """Give a job the most threads it may hold as the settings now say, or as the operator
        said for it (`thread_cap`). A job that runs without permits keeps what its Lake was
        started with; one that runs by permit follows at the next decision."""
        sched = job.sched
        if sched.state == "running" and self.permits is None:
            return
        threads, floor = self._thread_limits(job.spec.lane, len(job.spec.request.modules), sched.processes, sched.session)
        cap = job.row.get("thread_cap")
        sched.threads = max(1, min(self.threads, cap)) if cap else threads
        sched.min_threads = min(floor, sched.threads)

    def _job(self, job_id: str) -> ServiceJob:
        job = self.jobs.get(job_id)
        if job is None:
            raise KeyError(job_id)
        return job

    async def pin(self, job_id: str, pinned: bool) -> dict[str, Any]:
        """Put a job first of all jobs but the Integrator's, behind the jobs pinned before it; or take the pin away.
        A job whose pin the operator took away is not pinned by the rule for long waits."""
        job = self._job(job_id)
        if pinned != (job.sched.pinned is not None):
            job.sched.pinned = self.clock() if pinned else None
            job.row["pinned_at"] = job.sched.pinned
            if pinned:
                await self._write(job, "pinned_at")
            else:
                job.row["pin_rule_done"] = 1
                await self._write(job, "pinned_at", "pin_rule_done")
            self.wake()
        return self.view(job)

    async def _pin_long_waits(self, now: float) -> None:
        """Pin each development check that has waited `check_pin_minutes` to start, as the operator
        would. Once for a job; not one the operator holds, and not one whose pin they took away."""
        limit = self.config.check_pin_minutes * 60
        if limit <= 0:
            return
        for job in list(self.jobs.values()):
            sched = job.sched
            if (sched.lane != "interactive" or sched.state != "queued" or sched.pinned is not None or sched.paused
                    or job.row.get("pin_rule_done") or now - sched.submitted_at < limit):
                continue
            sched.pinned = now
            job.row.update(pinned_at=now, pin_rule_done=1)
            await self._write(job, "pinned_at", "pin_rule_done")
            logger.warning("Lean job %s (%s) has waited %d minutes to start and is pinned: it goes before all but the Integrator's",
                           job.id, job.row.get("label"), (now - sched.submitted_at) // 60)

    async def _make_room(self, machine: Machine) -> None:
        """Close one idle session, the one that holds the most memory, while the pinned job that
        goes next lacks the memory to start: a session keeps what its last check took until it has
        been idle for `session_idle_minutes`. One at a time, and none while one is still being
        closed, so that no more are closed than it takes; never that of a worker whose own pinned
        check waits."""
        scheds = [job.sched for job in self.jobs.values()]
        waiting = pinned_waiting(scheds, self.policy)
        if not waiting or self.sessions.closing:
            return
        memory, commit = kept_memory(scheds, self.policy)
        spare = spare_memory(scheds, machine)
        if memory <= spare[0] and commit <= spare[1]:
            return
        keep = {job.session_key for job in self.jobs.values()
                if job.session_key is not None and job.sched.pinned is not None and job.sched.state == "queued"}
        if await self.sessions.evict(one=True, largest=True, keep=keep):
            logger.warning("An idle Lean session is closed for the memory of the pinned job %s", waiting[0].id)

    async def pause(self, job_id: str, paused: bool) -> dict[str, Any]:
        """Keep a job from starting, or freeze it if it runs, until the operator lets it go on."""
        job = self._job(job_id)
        if paused != job.sched.paused:
            if paused:
                # Frozen if it runs, also once a resume that is under way has ended (_suspend). If
                # it cannot be frozen it runs on, unpaused.
                await self._suspend(job, "operator")
            job.sched.paused = paused
            job.row["paused"] = int(paused)
            await self._write(job, "paused")
            self.wake()
        return self.view(job)

    async def set_threads(self, job_id: str, threads: int | None) -> dict[str, Any]:
        """The most threads one job may hold, in place of its class's; None gives it back to the
        settings. It reaches the job when it next starts, and at once a build that runs by permit."""
        job = self._job(job_id)
        if threads is not None and (isinstance(threads, bool) or not isinstance(threads, int) or threads < 1):
            raise ValueError("threads is a whole number from 1, or null")
        job.row["thread_cap"] = None if threads is None else min(self.threads, threads)
        await self._write(job, "thread_cap")
        self._size_threads(job)
        self.wake()
        return self.view(job)

    async def requeue(self, job_id: str) -> dict[str, Any]:
        """Stop a job's run and queue it again, at the head of its class: what its build has
        compiled stays in its slot and the cache."""
        job = self._job(job_id)
        if job.sched.state != "queued":
            await self._requeue(job, "the operator queued it again")
        return self.view(job)

    async def telemetry(self, hours: float) -> dict[str, Any]:
        return await asyncio.to_thread(self.store.telemetry, self.clock() - hours * 3600)

    # Scheduling

    async def _estimate(self, spec: JobSpec) -> dict | None:
        # Jobs on the same modules only. The lane's last job is no estimate.
        return await asyncio.to_thread(self.store.estimate, estimate_key(spec))

    def _sched(self, job_id: str, spec: JobSpec, estimate: dict | None, submitted_at: float) -> Job:
        modules = len(spec.request.modules)
        # A resident session serves it (executor.run_check): one module elaborated in a server
        # that is already there or starts for it.
        session = bool(self.config.sessions and spec.owner and SessionPool.eligible(spec.request))
        if estimate is not None:
            processes = max(1, estimate["processes"])
            # A check that Lake answered from its cache measures next to nothing; the next one on
            # the same modules may rebuild them. A session's check is measured with its session.
            memory = max(SESSION_MIN_MEMORY if session else MIN_MEMORY, int(estimate["memory"] * SAFETY))
            commit = max(SESSION_MIN_COMMIT if session else MIN_COMMIT,
                         min(int(estimate["committed"] * SAFETY), int(memory * COMMIT_OVER_MEMORY)))
            seconds = max(1.0, estimate["seconds"])
        elif session:
            processes, memory, commit = 1, SESSION_MEMORY, SESSION_COMMIT
            seconds = DEFAULT_SECONDS[spec.lane]
        else:
            processes, memory, commit = modules, DEFAULT_MEMORY, DEFAULT_COMMIT
            seconds = DEFAULT_SECONDS[spec.lane]
        processes = max(1, min(self.threads, processes))
        if session:
            processes = 1
        threads, floor = self._thread_limits(spec.lane, modules, processes, session)
        # Any other check builds in a build slot, but a development check that builds in its
        # worker's own directory (executor.run_check).
        private = bool(self.config.sessions and spec.owner and not session and SessionPool.buildable(spec.request))
        return Job(id=job_id, lane=spec.lane, owner=spec.owner, shape="build", threads=threads, min_threads=floor,
                   memory=memory, commit=commit, processes=processes, seconds=seconds, blocking=spec.blocking,
                   submitted_at=submitted_at, session=session, slot=not session and not private)

    def _thread_limits(self, lane: str, modules: int, processes: int, session: bool) -> tuple[int, int]:
        """The most threads a job of this kind may hold, and the fewest it starts with."""
        if session:
            threads = 1
        elif lane == "integrator":
            threads = self.policy.integrator_threads
        else:
            threads = max(self.policy.single_threads, processes) if modules > 1 else self.policy.single_threads
        if lane == "official":
            # Lake restores nearly all of it from its cache (LeanServiceConfig.validation_threads).
            threads = min(threads, self.policy.validation_threads)
        threads = min(self.threads, threads)
        # The Integrator's build of the whole tree waits for a quarter of the machine, or for
        # `integrator_min_threads`: the threads it starts with are the ones it keeps. With compile
        # permits it starts at once and takes threads as they come free. A development check starts
        # with whatever fits, one process if need be.
        floor = self.config.integrator_min_threads or self.threads // 4
        return threads, (max(1, min(threads, floor))
                         if processes > 1 and lane == "integrator" and self.permits is None else 1)

    async def _upgrade(self, job: ServiceJob, spec: JobSpec) -> None:
        """A second request for the same input may need it sooner."""
        changed = False
        if CLASSES[spec.lane] < CLASSES[job.sched.lane]:
            job.sched.lane = spec.lane
            changed = True
        if spec.blocking and not job.sched.blocking:
            job.sched.blocking = True
            changed = True
        if changed:
            job.row.update(lane=job.sched.lane, blocking=int(job.sched.blocking))
            await self._write(job, "lane", "blocking")
            self.wake()

    def _followed(self, name: Any) -> bool | None:
        """The choice a replay setting has now, if it is one that waiting checks follow
        (FOLLOWED_SETTINGS); None for any other name and for none."""
        return bool(getattr(self.config, name)) if isinstance(name, str) and name in FOLLOWED_SETTINGS else None

    def _waits(self, job: ServiceJob) -> bool:
        """Whether nothing of the job has started, or will from what it holds now: it is queued,
        and its run, which reads its request when it begins, has not been made (_start)."""
        return self.jobs.get(job.id) is job and job.sched.state == "queued" and job.task is None

    async def _follow(self, job: ServiceJob) -> bool:
        """Give a check that waits the replay choice its setting has now; whether it changed.
        Called with the admission lock held.

        A check's submission names the kind of check it is by a replay setting, and its choice
        was taken from that setting when it was admitted. Until the check starts, the choice is
        still the operator's to make: a setting changed while a check waits holds for it, in
        either direction, and so does the setting found at a start of the service, when every
        job waits.
        A check that has started keeps what it runs with, and so does one that named no setting.

        The job stays the job it was to its clients: its ID, its place in the queue and what the
        operator set for it. Its content key, its estimate key and its recorded request change
        with the choice, and the validation attempts bound to it are bound to the new choice. Two
        waiting jobs may so come to be the same check; each runs, and the second finds the
        first's outputs. It keeps the size it was given, which earlier checks of its snapshot,
        if there were any, measured with the other choice."""
        name = job.row.get("replay_setting")
        wanted = self._followed(name)
        if wanted is None or not self._waits(job) or job.spec.request.kernel_replay == wanted:
            return False
        spec, key, estimate, text = await asyncio.to_thread(with_replay, job.spec, wanted)
        # From here to the change nothing else runs: the job still waits, and takes all of it.
        if not self._waits(job) or self._followed(name) != wanted or job.spec.request.kernel_replay == wanted:
            return False
        job.spec = spec
        job.row.update(content_key=key, estimate_key=estimate, spec_json=text)
        await self._write(job, "content_key", "estimate_key", "spec_json")
        try:
            await asyncio.to_thread(self.store.follow_validations, job.id, wanted)
        except Exception:
            # The attempt's next submission finds the job with its choice and sets it right.
            logger.exception("Lean job %s: its validation attempts were not bound to its new replay choice", job.id)
        return True

    async def _follow_settings(self) -> int:
        """Every check that waits takes the replay choice its setting has now (_follow); how many
        changed. The admission lock is taken for one job at a time: a submission waits for one
        job's change, not for the queue's."""
        followed = 0
        for job in list(self.jobs.values()):
            try:
                async with self._admission_lock:
                    followed += await self._follow(job)
            except Exception:
                # It keeps the choice it has; the next change of a setting, or start, tries again.
                logger.exception("Lean job %s could not be given its replay setting's choice", job.id)
        if followed:
            logger.warning("%d Lean checks that had not started follow the kernel replay settings", followed)
            self.wake()
        return followed

    def _machine(self) -> Machine | None:
        """What the machine has free now; None while free memory is unknown (MEASUREMENT_SECONDS).
        The threads a cgroup that could not be removed still holds are not free."""
        now = self.clock()
        measured = self.measure()
        if measured is not None:
            self._measured = (now, measured)
        elif self._measured is not None and now - self._measured[0] <= MEASUREMENT_SECONDS:
            measured = self._measured[1]
        if (measured is None) != self._memory_unknown:
            self._memory_unknown = measured is None
            logger.warning("Free memory cannot be measured: no Lean job starts or resumes until it can"
                           if measured is None else "Free memory is measured again")
        memory, commit = measured if measured is not None else (None, None)
        self._last.update(memory_available=memory, commit_available=commit)
        if memory is None or commit is None:
            return None
        config = self.config
        held = sum(item.threads for item in self.lingering.values())
        places, reserved = self._session_places()
        return Machine(threads=max(0, self.threads - held), memory=memory, commit=commit,
                       reserve=int(config.reserve_gib * GIB),
                       commit_reserve=int(config.commit_reserve_gib * GIB),
                       low_watermark=int(config.low_watermark_gib * GIB),
                       critical_watermark=int(config.critical_watermark_gib * GIB),
                       session_places=places, session_reserved=reserved,
                       build_slots=max(0, config.build_slots - self._slots_taken()) if config.build_slots else None)

    def _slots_taken(self) -> int:
        """The started jobs that build in a build slot: each holds one from soon after its start
        until it ends, suspended too, or waits for one."""
        return sum(1 for job in self.jobs.values() if job.sched.slot and job.sched.state != "queued")

    def _session_places(self) -> tuple[int | None, int]:
        """Mark each queued session check whose worker has a live session (`warm`), tell the pool
        whose sessions are expected, and count the new sessions that may start now
        (Machine.session_places, session_reserved). A check that started and has not reached its
        session yet is counted: its session is expected if it lives, and takes a place if not."""
        if not self.config.sessions:
            return None, 0
        expected: set[tuple[str, str]] = set()
        starting: set[tuple[str, str]] = set()
        for job in self.jobs.values():
            key = job.session_key
            if key is None:
                continue
            if job.sched.state == "queued":
                job.sched.warm = self.sessions.warm(*key)
                if job.sched.warm:
                    expected.add(key)
            elif job.session_claim:
                (expected if self.sessions.warm(*key) else starting).add(key)
        self.sessions.expected = expected
        places, reserved = self.sessions.places()
        return max(0, places - len(starting)), reserved

    async def _schedule_loop(self) -> None:
        while True:
            try:
                await asyncio.wait_for(self._wake.wait(), TICK_SECONDS)
            except TimeoutError:
                pass
            self._wake.clear()
            try:
                await self.schedule()
            except Exception:
                logger.exception("Lean scheduling failed; it is retried")

    async def schedule(self) -> None:
        """One scheduling decision, carried out."""
        if self._closing:
            return
        await self._recover()
        machine = self._machine()
        if machine is None:
            return
        now = self.clock()
        await self._pin_long_waits(now)
        # What a queued job waited while every build slot was taken is kept apart from the rest
        # of its time in the queue (its result's `timings.slot_queue`).
        full = machine.build_slots == 0
        if full and self._slots_full is not None:
            for each in self.jobs.values():
                if each.sched.slot and each.sched.state == "queued" and not each.sched.paused:
                    each.slot_queue += max(0.0, now - self._slots_full)
        self._slots_full = now if full else None
        allowed: dict[str, int] = {}
        if self.permits is not None:
            # What each job's processes may hold comes before any start: running work first.
            self._held = self.permits.demand()
            allowed, self._integrator_has_machine, self._spared = allowances(
                [job.sched for job in self.jobs.values()], self._held, machine.threads, now, self.policy)
            for each in self.jobs.values():
                self._account(each, allowed.get(each.id))
        # A job queued again waits while its previous run's cgroup is lingering, and one that could
        # not start waits until it is tried again.
        actions = plan([job.sched for job in self.jobs.values()
                        if job.id not in self.lingering and job.start_retry_at <= now], machine, now, self.policy)
        for action in actions:
            job = self.jobs.get(action.job_id)
            if job is None:
                continue
            try:
                if action.kind == "start":
                    await self._start(job, action.threads)
                elif action.kind == "suspend":
                    await self._suspend(job, action.reason)
                elif action.kind == "resume":
                    await self._resume(job)
                elif action.kind == "requeue":
                    await self._requeue(job, action.reason)
                elif action.kind == "regain" and self._regain(job, action.threads) and job.id in allowed:
                    allowed[job.id] = max(allowed[job.id], action.threads)  # With permits: what it may hold again.
            except Exception:
                # The rest of the decision is still carried out; the next one tries this again.
                logger.exception("Lean job %s: %s failed; it is retried", job.id, action.kind)
        await self._make_room(machine)
        if self.permits is not None:
            self._permit(machine, allowed, now)

    def _account(self, job: ServiceJob, allowed: int | None) -> None:
        """With compile permits, before a plan: the job holds the threads its processes may hold
        (scheduler.allowances), is sized by the processes it runs, and its measurements follow
        what the permits saw."""
        sched, held = job.sched, self._held.get(job.id)
        if held is not None:
            job.starved += max(0.0, held.starved - job.run_starved)
            job.run_starved = held.starved
            # How many processes it ran at once, which is what sizes one of them (_stopped,
            # _record): with `compile_threads` above one its threads are more than its processes.
            if held.processes > job.run_threads:
                job.run_threads = held.processes
                job.row["threads"] = max(job.row["threads"] or 0, held.processes)
            # At its most threads, its waiting processes wait for its own (Job.waiting).
            sched.waiting = held.overdue if held.used < sched.most() else 0
        self._size(job)
        if sched.lent:
            sched.assigned = 0  # Its build waits for a build slot, or for its threads: it holds none.
        elif allowed is not None:
            # It may hold less than its processes do (the Integrator's builds, above the spare
            # threads): until those end it counts at what it holds.
            sched.assigned = max(allowed, held.used if held is not None else 0)
        elif held is not None and sched.state == "suspended":
            # What its frozen processes hold is what a resume needs free, not what it was allowed
            # while it had processes waiting.
            sched.assigned = max(1, held.used)

    def _size(self, job: ServiceJob) -> None:
        """With compile permits: the job is sized by the processes it runs (Job.elastic). A build
        holds its compiles, each sized by its module, and Lake itself with the gates of the
        compiles that wait: what the job holds beyond what its compiles were last measured at.
        Without that, a build whose compiles neared their sizes would look outgrown, and a quarter
        of what it held would be kept free for it."""
        sched, held = job.sched, self._held.get(job.id)
        if held is None:
            return
        if not held.used:
            # None of its processes runs by permit now. A check in a resident session runs without
            # one and stays sized as a whole, and so does a job that is suspended. A build or a
            # validation that runs holds what is seen of it: the process it starts next asks for its
            # permit and is let in by the memory there is then. Sized as a whole, validations that
            # wait for a build slot would keep the memory of whole validations from other work.
            sched.elastic = ((sched.observed_memory, sched.observed_commit)
                             if sched.state == "running" and not sched.session else None)
        elif held.own:
            sched.elastic = (held.expected, held.expected)  # Processes that nobody measures one by one.
        else:
            sched.elastic = (held.expected + max(0, sched.observed_memory - held.measured),
                             held.expected + max(0, sched.observed_commit - held.measured))

    def _permit(self, machine: Machine, allowed: dict[str, int], now: float) -> None:
        """With compile permits, after a plan was carried out: give the builds that still wait
        the threads no queued job took, and hand the decision to the permits. The memory that may
        still be let in is counted from what the permits hold now, not from what they held before
        the plan was carried out: what was granted meanwhile would be let in twice."""
        assert self.permits is not None
        decided = set(allowed)
        scheds = [job.sched for job in self.jobs.values()]
        if not self._integrator_has_machine:
            allowed = idle_allowances(scheds, self._held, allowed, machine.threads, now, self.policy)
        running = sorted((sched for sched in scheds if sched.state == "running"),
                         key=lambda sched: rank(sched, now, self.policy))
        self._held = self.permits.demand()
        may = {}
        for sched in running:
            # One whose build began to wait for a build slot since the decision holds none.
            may[sched.id] = 0 if sched.lent else allowed.get(sched.id, max(1, sched.assigned))
            held = self._held.get(sched.id)
            sched.assigned = max(may[sched.id], held.used if held is not None else 0)  # As in _account.
        for job in self.jobs.values():
            self._size(job)
        measured = self.measure()
        if measured is not None:
            machine = replace(machine, memory=measured[0], commit=measured[1])
        memory, commit = spare_memory(scheds, machine)
        if not self._integrator_has_machine:
            # What the pinned job that goes next needs to start is kept for it: the compiles that
            # wait are let into what is spare beyond it. Each job still runs one, so every build
            # goes on. Not while the Integrator has the machine: its compiles are not kept back.
            kept = kept_memory(scheds, self.policy)
            memory, commit = memory - kept[0], commit - kept[1]
        # While the Integrator has the machine nothing else is given a permit, but for the
        # development checks within the spare threads: those that ran at the decision
        # (allowances), and those the plan has just started, which it started within them.
        blocked = {sched.id for sched in running
                   if self._integrator_has_machine and sched.lane != "integrator" and sched.id not in self._spared
                   and not (sched.lane == "interactive" and sched.id not in decided)}
        self.permits.allow(may, order=[sched.id for sched in running], blocked=blocked, memory=memory, commit=commit)

    def width(self, sched: Job) -> int:
        """With compile permits: the most threads the job's processes may ever hold, which is how
        wide its Lake build starts."""
        if sched.lane == "integrator":
            # All of the machine: what its compiles may hold is the allowance's to say, so the
            # operator can widen a build that runs (set_settings, set_threads). The compiles
            # beyond its allowance wait at the gate.
            return self.threads
        most = max(sched.threads, self.policy.validation_idle_threads) if sched.lane == "official" else sched.threads
        return max(1, min(self.threads, min(most, sched.narrowed) if sched.narrowed else most))

    def error_grace(self, sched: Job) -> float | None:
        """With compile permits: the seconds after its first failed compile at which the job's
        Lake build is ended (`integrator_error_minutes`); None for a build that runs to its end,
        which is every build but the Integrator's of a batch."""
        minutes = self.config.integrator_error_minutes
        return minutes * 60.0 if minutes > 0 and sched.lane == "integrator" else None

    def stand_in_lake(self, job: ServiceJob, lake: Path) -> Path:
        """The Lake to start in place of the registered `lake`: the stand-in toolchain's, whose
        compiler asks for a permit (permits.stand_in)."""
        return stand_in(self.state_dir / "permits" / "toolchains", lake.with_name("lean"), lake,
                        str(job.spec.request.environment.get("lake_executable_sha256")))

    async def _start(self, job: ServiceJob, threads: int) -> None:
        """Start the job's run. Its state changes only once its cgroup and scratch directory exist,
        together with the task of its run; until then a failure leaves it queued, holding nothing."""
        now = self.clock()
        if self.permits is not None:
            threads = 1  # Its processes take theirs as they ask (permits.py).
        try:
            group = await asyncio.to_thread(functools.partial(
                JobGroup, **job_memory_limits(self.config, threads if self.permits is None else self.width(job.sched))))
        except OSError as error:
            # No process of the job may run outside its cgroup: it ends, unavailable.
            logger.error("Lean job %s could not start: %s", job.id, error)
            await self._finish(job, {"error": {"type": "EnvironmentUnavailable", "message": str(error)},
                                     "definitive": False}, "failed")
            return
        scratch = self.state_dir / "scratch" / job.id
        if self.jobs.get(job.id) is not job:
            await self._not_started(job, group, None)  # It ended meanwhile: cancelled by its client, say.
            return
        try:
            scratch.mkdir(parents=True, exist_ok=True)
        except OSError as error:
            await self._not_started(job, group, error)
            return
        job.group, job.scratch, job.start_failures, job.start_retry_at = group, scratch, 0, 0.0
        job.session_claim = job.session_key is not None  # Until its run reaches its session, or cannot.
        job.sched.state, job.sched.assigned, job.sched.started_at = "running", threads, now
        job.sched.observed_memory = job.sched.observed_commit = 0
        job.run_threads, job.run_peak, job.exhausted = threads, 0, False
        job.run_starved = 0.0
        job.sched.waiting, job.sched.elastic = 0, None
        job.sched.lent, job.sched.regains = 0, None
        job.threaded.set()
        job.cpu_samples.clear()
        job.run_paused_base = job.idle_total(now)
        job.runnable.set()
        most = threads
        if self.permits is not None:
            self.permits.add(job.id, estimate=job.sched.need(1)[0], pids=group.pids)
            # The most Lean processes its check starts at once by itself (a kernel replay's): its
            # threads, or fewer once it was stopped for want of memory with more. Each asks first.
            most = max(1, min(job.sched.threads, job.sched.narrowed or job.sched.threads))
        job.task = asyncio.create_task(self._run(job, most), name="lean-job-" + job.id)
        # However the run ends, the next decision looks at it (_recover).
        job.task.add_done_callback(lambda _: self.wake())
        job.row.update(state="running", started_at=now, threads=max(job.row["threads"], threads))
        names = ["state", "started_at", "threads"]
        if job.row.get("queue_seconds") is None:
            job.row["queue_seconds"] = now - job.row["submitted_at"]
            names.append("queue_seconds")
        await self._write(job, *names)

    async def _not_started(self, job: ServiceJob, group: JobGroup, error: OSError | None) -> None:
        """Undo a start that failed before the job's run began: its cgroup, empty, is removed and
        the job, if still queued, is tried again later (START_RETRY_SECONDS)."""
        try:
            await asyncio.to_thread(group.close)
        except Exception:
            logger.exception("Lean job %s: its unused cgroup cannot be removed", job.id)
        if error is None or self.jobs.get(job.id) is not job or job.sched.state != "queued":
            return
        job.start_failures += 1
        delay = min(START_RETRY_SECONDS * 2 ** (job.start_failures - 1), START_RETRY_MAX_SECONDS)
        job.start_retry_at = self.clock() + delay
        logger.warning("Lean job %s could not start (%s: %s); it stays queued and is tried again in %.0f s",
                       job.id, type(error).__name__, error, delay)

    # Build slots

    def slot_waiting(self, job: ServiceJob) -> None:
        """A running job's build waits for a build slot. The scheduler starts a check that
        builds in a slot only while one is free (Job.slot), so this is a slot that another
        process holds, or a check that turned out to build in one. Until it has the slot the
        job computes nothing: it holds no thread, and the next decision gives what it held to
        other work. In everything else it stays a running job: its owner's count, a
        validation's place, its size, its time.

        No more jobs than there are slots give their threads back so: one past that keeps its
        thread while it waits. The scheduler does not foresee a check
        whose session fails, and were the sessions to fail for every worker, each development
        check would start with the thread the one before it gave back, read its worker's whole
        directory and wait here."""
        sched = job.sched
        if self.jobs.get(job.id) is not job or sched.state == "queued" or sched.lent:
            return
        sched.slot = True  # Whatever its request told: it takes one of the slots.
        if sum(1 for each in self.jobs.values() if each.sched.lent) >= self.config.build_slots:
            return
        sched.lent, sched.assigned, sched.regains = max(1, sched.assigned), 0, None
        job.threaded.clear()
        self.wake()

    async def slot_taken(self, job: ServiceJob) -> None:
        """The build has its slot after that wait: return once the job has its threads again,
        which the scheduler gives it before anything starts or resumes (its `regain`), and
        after `regain_seconds` whatever is free. The slot is held meanwhile."""
        if not job.sched.lent:
            return
        job.sched.regains = self.clock()
        self.wake()
        await job.threaded.wait()

    def _regain(self, job: ServiceJob, threads: int) -> bool:
        """Give a job that has its build slot the threads it gave back; False if it asks for none."""
        sched = job.sched
        if not sched.lent or sched.regains is None:
            return False
        sched.assigned, sched.lent, sched.regains = threads, 0, None
        job.cpu_samples.clear()  # Its CPU while it waited says nothing of the threads its build uses.
        job.threaded.set()
        return True

    @staticmethod
    async def _signal(job: ServiceJob, action: str) -> bool:
        """Freeze or thaw a job's processes. False when the job ended before or meanwhile: a plan is
        carried out one action at a time, its release took the cgroup, and its state stays as it ended.

        A session the job takes while this waits for a cgroup was frozen or left running by the
        state the job still had (JobRunner.borrow): it is frozen or thawed as well, so that every
        group the job has when this returns is as the state the caller then sets."""
        group = job.group
        if group is None:
            return False
        done: list[JobGroup] = []
        try:
            while True:
                rest = [each for each in (group, *job.borrowed) if not any(each is other for other in done)]
                if not rest:
                    break
                for each in rest:
                    await asyncio.to_thread(getattr(each, action))
                    done.append(each)
        except OSError:
            if job.group is group:
                raise
            return False
        return job.group is group

    async def _suspend(self, job: ServiceJob, reason: str) -> None:
        """Freeze a running job; one that does not run, once whatever froze or thawed it has ended,
        is left as it is. Its next process waits (`runnable`) only while it is suspended: a freeze
        that fails, even part-way, is undone and the job runs on (_undo_freeze)."""
        async with job.freezing:
            if job.sched.state != "running":
                return
            job.runnable.clear()
            try:
                frozen = await self._signal(job, "suspend")
            except OSError as error:
                await self._undo_freeze(job, error)
                raise  # The decision logs it; a later one may suspend the job again.
            if not frozen:
                job.runnable.set()  # It ended meanwhile: nothing of it was suspended.
                return
            now = self.clock()
            job.sched.state, job.sched.suspended_at, job.sched.suspended_for = "suspended", now, reason
            job.suspended_since = now
            job.row.update(state="suspended", suspensions=job.row["suspensions"] + 1)
            await self._write(job, "state", "suspensions")

    async def _undo_freeze(self, job: ServiceJob, error: OSError) -> None:
        """A freeze that failed may have frozen part of the job (its cgroup, not a session it borrows,
        say) while its state stays running, which nothing would thaw. Thaw all of it, so the job runs
        on as its state says. If that fails too, its run is stopped and it is queued again, so it
        never waits with nothing to resume it."""
        thawed = True
        for each in [each for each in (job.group, *job.borrowed) if each is not None]:
            try:
                await asyncio.to_thread(each.resume)
            except OSError:
                thawed = False
                logger.exception("Lean job %s: a group its failed freeze may have frozen cannot be thawed", job.id)
        job.runnable.set()
        if not thawed and job.group is not None:
            logger.error("Lean job %s could not be frozen (%s) nor thawed; its run is stopped and queued again",
                         job.id, error)
            await self._requeue(job, "a failed freeze could not be undone")

    async def _requeue(self, job: ServiceJob, reason: str) -> None:
        """Stop a suspended job, which holds memory it cannot use, and queue it again (_stopped)."""
        task = job.task
        if task is None or task.done():
            return
        logger.warning("Lean job %s is stopped and queued again: %s", job.id, reason)
        job.exhausted = reason == "memory_exhausted"
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    async def _resume(self, job: ServiceJob) -> None:
        """Thaw a suspended job. One the operator froze since the plan was made stays frozen, and so
        does one that is not suspended any more."""
        async with job.freezing:
            if job.sched.state != "suspended" or job.sched.paused:
                return
            if not await self._signal(job, "resume"):
                return
            now = self.clock()
            job.row["suspended_seconds"] = job.paused_total(now)
            job.suspended_since = None
            job.sched.state, job.sched.suspended_at, job.sched.suspended_for = "running", None, None
            job.row["state"] = "running"
            job.runnable.set()
            await self._write(job, "state", "suspended_seconds")

    # Execution

    async def _run(self, job: ServiceJob, threads: int) -> None:
        # Development checks and validations end by time; the Integrator's job does not, since a
        # legitimate rebuild of much of the Library may take long and a timeout holds up its batch.
        lane = job.sched.lane
        minutes = {"interactive": self.config.check_minutes, "official": self.config.validation_minutes}.get(lane, 0)
        lag = self.loop_lag
        runner = JobRunner(self, job)
        scope = (self._dev_scope(job.spec) if lane == "interactive" and job.spec.request.directory
                 and minutes and not job.row.get("thread_cap") else None)
        try:
            result = await run_check(job.spec.request, runner=runner, threads=threads,
                                     scratch=job.scratch, sessions=self.sessions if self.config.sessions else None,
                                     owner=job.row["owner"], time_limit=minutes * 60 if minutes else None,
                                     time_limit_reason=stopped_reason(lane, minutes * 60) if minutes else None,
                                     build_slots=self.config.build_slots or None,
                                     **({"previous_timeout": functools.partial(self._previous_timeout, scope)}
                                        if scope is not None else {}))
            if isinstance(result.get("timings"), dict):
                result["timings"]["event_loop_lag"] = round(self.loop_lag - lag, 3)
                if job.sched.slot:
                    # Its time in the queue while every build slot was taken; what its build
                    # then still waited for a slot is the compilation's own `slot`.
                    result["timings"]["slot_queue"] = round(job.slot_queue, 3)
            outcome = "completed"
        except asyncio.CancelledError:
            # A second cancellation meanwhile (a client's cancel beside a stop for memory, say) does
            # not leave the job running with no run.
            await carried_out(self._stopped(job))
            return
        except Exception as error:
            logger.exception("Lean job %s failed", job.id)
            result = {"error": {"type": "RuntimeError", "message": f"{type(error).__name__}: {error}"},
                      "definitive": False}
            outcome = "failed"
        try:
            killed = await asyncio.to_thread(runner.kernel_kills)
        except OSError:
            killed = 0  # Its cgroup is unreadable: what the run reported stands.
        if killed:
            # The kernel ended one of its processes when memory ran out: whatever the run then
            # reported, such as a Lean process ended by a signal, is no finding about the check.
            group = job.group
            observed = max(job.peak_observed, group.peak_private_memory if group is not None else 0)
            logger.warning("Lean job %s: the kernel ended %d of its processes for want of memory; it held %.1f GiB",
                           job.id, killed, observed / GIB)
            job.memory_limited = observed
            result = memory_limited(job.spec.request, lane, self.config.process_memory_gib, observed,
                                    result=result if outcome == "completed" else None, by_system=True)
            outcome = "completed"
        await self._finish(job, result, outcome)
        if scope is not None and outcome == "completed" and "session_fallback" not in result:
            sources = result.get("sources_sha256")
            if sources and result.get("lane_timeout") and timed_out(result):
                # A bounded cooldown permits an unchanged retry after load or the build cache changes.
                key = (scope, sources)
                self._dev_timeouts.pop(key, None)
                self._dev_timeouts[key] = (job.id, self.clock() + min(30, minutes) * 60)
                if len(self._dev_timeouts) > MAX_RECENT_DEV_TIMEOUTS:
                    del self._dev_timeouts[next(iter(self._dev_timeouts))]
            elif sources and result.get("definitive"):
                self._dev_timeouts.pop((scope, sources), None)

    async def _release(self, job: ServiceJob) -> bool:
        """End and measure whatever still runs in the job's cgroup, and remove it. False when it
        cannot be removed: it is then kept, lingering, with the job's threads and scratch."""
        if job.id in self.lingering:
            return False
        if self.permits is not None:
            await asyncio.to_thread(self.permits.remove, job.id)
        group, job.group = job.group, None
        if group is not None:
            try:
                usage = await asyncio.to_thread(group.usage)
                job.cpu_seconds += usage.cpu_seconds
                job.peak_committed = max(job.peak_committed, usage.committed_memory)
                job.row["peak_private_memory"] = max(job.row.get("peak_private_memory") or 0, group.peak_private_memory)
                job.run_peak = max(job.run_peak, group.peak_private_memory)
            except Exception:
                logger.exception("Lean job %s: its last measurement failed", job.id)
            try:
                await asyncio.to_thread(group.close)
            except Exception:
                # The most it ran with: a build's threads are given back as it ends, cancelled too.
                threads = max(1, job.sched.assigned, job.row.get("threads") or 0)
                logger.exception("Lean job %s: its cgroup cannot be removed; it keeps %d threads until it is",
                                 job.id, threads)
                item = self.lingering[job.id] = Lingering(group, threads, job.scratch, self.clock())
                item.task = asyncio.create_task(self._keep_removing(job.id, item), name="lean-cleanup-" + job.id)
                return False
        if job.scratch is not None:
            await asyncio.to_thread(shutil.rmtree, job.scratch, True)
        return True

    async def _keep_removing(self, job_id: str, item: Lingering) -> None:
        delay = CLEANUP_SECONDS
        while True:
            await asyncio.sleep(delay)
            try:
                await asyncio.to_thread(item.group.close)
                break
            except Exception as error:
                delay = min(delay * 2, CLEANUP_MAX_SECONDS)
                logger.warning("Lean job %s: its cgroup still cannot be removed (%s); tried again in %.0f s",
                               job_id, error, delay)
        if item.scratch is not None:
            await asyncio.to_thread(shutil.rmtree, item.scratch, True)
        del self.lingering[job_id]
        logger.warning("Lean job %s: its cgroup was removed after %.0f s", job_id, self.clock() - item.since)
        self.wake()

    async def _recover(self) -> None:
        """A job whose run ended without ending the job (its task cancelled before it began, say)
        keeps no threads: it is stopped as its cancelled run would have been (_stopped), and so,
        unless its client cancelled it or it was stopped for its memory, queued again."""
        for job in list(self.jobs.values()):
            if job.sched.state == "queued" or (job.task is not None and not job.task.done()):
                continue
            task = job.task
            if task is None:
                how = "no run"
            elif task.cancelled():
                how = "its run cancelled"
            else:
                error = task.exception()
                how = "its run ended" + (f": {error!r}" if error is not None else "")
            logger.error("Lean job %s was left %s with %s; it is stopped as a cancelled run is", job.id,
                         job.sched.state, how)
            await self._stopped(job)

    async def _stopped(self, job: ServiceJob) -> None:
        """A cancelled run: cancelled by its client, stopped for its memory (it ends unavailable), or
        stopped with the service and queued again (to start once its cgroup is gone)."""
        await self._release(job)
        if job.cancel_requested:
            await self._finish(job, None, "cancelled")
            return
        if job.memory_limited is not None:
            await self._finish(job, memory_limited(job.spec.request, job.sched.lane, self.config.process_memory_gib,
                                                   job.memory_limited), "completed")
            return
        job.task = None
        job.session_claim = False
        sched = job.sched
        # It starts over sized at least at what it held in this run: no job on its modules has
        # ended to size it. The run could have as many processes as it had threads; each of those
        # counts at what one held, and a process it takes beyond them at the ordinary size
        # (Job.need). A run that held no more than it was sized at changes nothing: one stopped
        # early with more threads than the run before it must not spread that run's size over
        # them. One that held more raises each figure, so that the job is sized at no less than
        # any of its runs held with the processes it had.
        ran = max(1, min(job.run_threads, sched.processes))
        if job.run_peak > sched.need(ran)[0]:
            sched.held_each = max(sched.held_each, job.run_peak // ran)
            sched.held_processes = max(sched.held_processes, ran)
        if job.exhausted:
            # Stopped for want of memory, it starts over with half the threads: with as many it
            # takes the memory again, and is stopped again.
            sched.narrowed = max(sched.min_threads, job.run_threads // 2)
            logger.warning("Lean job %s starts over with at most %d of the %d threads it had: stopped for want of "
                           "memory, it held %.1f GiB", job.id, sched.narrowed, job.run_threads, job.run_peak / GIB)
        job.exhausted = False
        sched.state, sched.assigned, sched.started_at = "queued", 0, None
        sched.requeues += 1
        sched.observed_memory = sched.observed_commit = 0
        sched.waiting, sched.elastic = 0, None
        # Stopped while its build waited for a build slot, it waits in the queue as any job; and
        # a check whose session failed may be served by one when it runs again.
        sched.lent, sched.regains, sched.slot = 0, None, job.slot
        job.threaded.set()
        job.suspended_since = None
        job.runnable.set()
        # The next start of the service reads its size and its threads from its row.
        job.row.update(state="queued", requeues=job.row["requeues"] + 1, held_each=sched.held_each or None,
                       held_processes=sched.held_processes or None, thread_limit=sched.narrowed or None)
        await self._write(job, "state", "requeues", "suspended_seconds", "peak_private_memory", "held_each",
                          "held_processes", "thread_limit")
        self.wake()

    async def _finish(self, job: ServiceJob, result: dict | None, outcome: str) -> None:
        try:
            await carried_out(self._record(job, result, outcome))
        except Exception:
            logger.exception("Lean job %s: its end was not recorded", job.id)
        finally:
            # Waiting clients learn the end even when recording it failed.
            self.jobs.pop(job.id, None)
            self.finished[job.id] = job
            while len(self.finished) > 500:
                self.finished.pop(next(iter(self.finished)))
            job.done.set()
            self.wake()

    def _note_slot_io(self, io: Any) -> None:
        """Count a build in a shared slot, and why it was verified in full if it was
        (lake_slot.Changes.reason). A build whose watch held is verified from one inventory; any
        other pays a full inventory at each boundary and hashes the import closure of every
        replay group again. The reasons are few (an unconfined runner, a kernel limit, hard
        links, a directory created under the watch); a path or an event's number is cut off, so
        that they stay few. Each is logged when it first occurs: one that every build gives, a
        kernel limit above all, is the operator's to remove."""
        if not isinstance(io, dict):
            return
        self._slot_io["builds"] += 1
        reason = io.get("fallback")
        if not reason:
            return
        self._slot_io["verified_in_full"] += 1
        kind = " ".join(str(reason).split(" at ")[0].split()[:14])[:160]
        reasons = self._slot_io["reasons"]
        if kind not in reasons:
            if len(reasons) >= 24:
                kind = "other"
            logger.warning("A build slot was verified in full, without its directory watch: %s", reason)
        reasons[kind] = reasons.get(kind, 0) + 1

    async def _record(self, job: ServiceJob, result: dict | None, outcome: str) -> None:
        # A full Library receipt can contain tens of thousands of modules. Encode it once
        # off the service loop, before taking the database writer's lock.
        result, packed = await offload.call(prepare_result, result) if result is not None else (None, None)
        job.row.update(outcome=outcome, result=result)
        self._note_slot_io(((result or {}).get("compilation") or {}).get("slot_io"))
        now = self.clock()
        # The result stands when the cgroup lingers: the processes that gave it were confirmed
        # ended (ProcessRunner), and the cgroup keeps its threads until it is removed.
        await self._release(job)
        run_seconds = (max(0.0, now - job.sched.started_at - (job.idle_total(now) - job.run_paused_base))
                       if job.sched.started_at else None)
        definitive = bool(result and result.get("definitive")) and outcome == "completed"
        fields = {"state": "done", "outcome": outcome, "result_json": packed, "definitive": int(definitive),
                  "finished_at": now, "run_seconds": run_seconds, "cpu_seconds": job.cpu_seconds,
                  "threads": job.row["threads"],
                  "peak_private_memory": job.row.get("peak_private_memory"),
                  "peak_committed_memory": job.peak_committed or None,
                  "suspended_seconds": job.paused_total(now)}
        job.row.update(fields)
        await self._write(job, *fields)
        if job.id not in self._unwritten:
            job.row.pop("result_json", None)
        if self.warm is not None and result and result.get("library_imports"):
            roots = [Path(root["path"]) for root in job.spec.request.environment.get("library_roots", [])]
            if self.warm.note(roots, set(result["library_imports"])):
                self.warm_changed.set()
        # A run stopped for its memory or at its time limit sizes nothing: it did not end on its
        # own, and what it held is what a step that does not end grew to. A check that a session
        # served is sized with what its session held: nothing of it ran in its own cgroup.
        own = job.row.get("peak_private_memory") or 0
        if (outcome == "completed" and run_seconds is not None and (own or job.peak_borrowed)
                and job.memory_limited is None and not timed_out(result or {})
                and not (result or {}).get("previous_timeout")):
            compilation = (result or {}).get("compilation") or {}
            built = len(compilation.get("built_modules") or []) or 1
            # Its peak is what the processes it ran at once held together. `processes` is how many
            # it could run at once, the modules it had to build: kept as the threads it happened
            # to get, a validation that rebuilt many modules with few threads would get as few
            # again.
            ran = max(1, min(job.row["threads"] or 1, built))
            try:
                await asyncio.to_thread(
                    self.store.record_estimate, job.row["estimate_key"],
                    memory=(own + job.peak_borrowed) // ran,
                    committed=(max(job.peak_committed, own) + job.peak_borrowed_commit) // ran,
                    processes=max(1, min(self.threads, built)), seconds=run_seconds)
            except Exception as error:
                # An estimate only sizes later jobs; the next similar job measures again.
                logger.warning("Lean job %s: its measurements were not kept (%s: %s)", job.id,
                               type(error).__name__, error)

    # Records

    async def _write(self, job: ServiceJob, *names: str) -> None:
        """Record these fields of the job's row in the store. Each write takes the row's values as
        they are when it is made (Store.write_row). One that fails, as when the disk is full, is
        kept and made again every second, with the job's later fields (_flush), so the store never
        stays behind the job: a job whose end was not written would otherwise be shown running
        and run again at the next start."""
        held = self._unwritten.pop(job.id, None)
        await self._store(job.id, job.row, set(names) | (held[1] if held is not None else set()))

    async def _store(self, job_id: str, row: dict[str, Any], names: set[str]) -> bool:
        written = False
        try:
            # A cancelled caller waits for the write: one still running then is not taken as failed.
            await collected_thread_call(self.store.write_row, job_id, row, names)
            written = True
        except Exception as error:
            if self._unwritten_since is None:
                self._unwritten_since = self.clock()
                logger.warning("Lean job records cannot be written (%s: %s); they are written again every second",
                               type(error).__name__, error)
        finally:
            if not written:
                held = self._unwritten.get(job_id)
                self._unwritten[job_id] = (row, (held[1] | names) if held is not None else names)
        return written

    async def _flush(self) -> None:
        """Write again the job records whose write failed; once one fails again, the rest wait."""
        for job_id in list(self._unwritten):
            if job_id not in self._unwritten:
                continue  # Written meanwhile with the job's later fields.
            row, names = self._unwritten.pop(job_id)
            if not await self._store(job_id, row, names):
                return
        if self._unwritten_since is not None and not self._unwritten:
            logger.warning("Lean job records are written again, after %.0f s", self.clock() - self._unwritten_since)
            self._unwritten_since = None

    # Measurement

    @staticmethod
    async def _sample_job(job: ServiceJob) -> None:
        """Measure a running job (what it uses now, and its peaks), or freeze a process that was
        starting in a suspended one. A job that ends meanwhile was measured by its release."""
        group = job.group
        if group is None:
            return
        if job.sched.state == "suspended":
            job.cpu_samples.clear()  # Its CPU while frozen says nothing of what it uses.
            async with job.freezing:
                # Only while it is still suspended: a resume may have begun since, and a freeze
                # after its thaw is one that nothing undoes (ServiceJob.freezing).
                if job.sched.state == "suspended" and job.group is group:
                    await asyncio.to_thread(group.suspend)
            return
        if job.sched.state != "running":
            return
        try:
            usage = await asyncio.to_thread(group.usage)
        except OSError:
            if job.group is group:
                raise
            return  # It ended meanwhile, and its cgroup went with it.
        if job.group is not group:
            return
        job.sched.observed_memory, job.sched.observed_commit = usage.private_memory, usage.committed_memory
        held = held_commit = 0
        for session_group in list(job.borrowed):
            borrowed = await asyncio.to_thread(session_group.usage)
            held += borrowed.private_memory
            held_commit += borrowed.committed_memory
        job.sched.observed_memory += held
        job.sched.observed_commit += held_commit
        job.peak_borrowed = max(job.peak_borrowed, held)
        job.peak_borrowed_commit = max(job.peak_borrowed_commit, held_commit)
        job.peak_observed = max(job.peak_observed, job.sched.observed_memory)
        job.peak_committed = max(job.peak_committed, usage.committed_memory)  # Private memory, resident or swapped.
        job.row["peak_private_memory"] = max(job.row.get("peak_private_memory") or 0, group.peak_private_memory)
        samples, now = job.cpu_samples, time.monotonic()
        if samples and usage.cpu_seconds < samples[-1][1]:
            samples.clear()  # A new run, whose cgroup counts from zero.
        samples.append((now, usage.cpu_seconds))
        while len(samples) > 2 and now - samples[1][0] >= RELEASE_WINDOW_SECONDS:
            samples.popleft()  # The first stays the latest one at least a window old.

    def _release_idle_threads(self, job: ServiceJob) -> None:
        """A validation's or the Integrator's build keeps only the threads it uses. The
        Integrator can take free threads from that allocation back for its replay pool. A
        validation whose one new module compiles for long would otherwise hold nearly every
        thread while it uses one core. Its Lake may still start as many
        processes as the build was started with, so once it uses what it kept, it has back what
        it uses, up to that number: the threads counted for it follow its work both ways. With
        compile permits a job holds what its processes were given, and none of this applies; nor
        to a job whose build waits for a build slot, which holds no thread until it has one."""
        sched = job.sched
        if (self.permits is not None or sched.lane == "interactive" or sched.shape != "build"
                or sched.state != "running" or sched.lent):
            return
        cores = cores_used(job.cpu_samples, REGAIN_WINDOW_SECONDS)
        lately = 0 if cores is None else math.ceil(cores) + 1  # The threads its last seconds show it uses.
        keep = threads_in_use(job.cpu_samples, sched.assigned) if sched.assigned > 1 else None
        if keep is not None and max(keep, lately) < sched.assigned:
            keep = max(keep, lately)
            logger.info("Lean job %s keeps %d of its %d threads: its build used %d or fewer for %.0f s",
                        job.id, keep, sched.assigned, keep - 1, RELEASE_WINDOW_SECONDS)
            if sched.lane == "integrator" and sched.elastic is None:
                # Its threads go back to the queue; the memory its build may take with all the
                # processes it started with stays its own, as it was before it gave any back.
                sched.elastic = sched.need(max(job.run_threads, sched.assigned))
            sched.assigned = keep
            self.wake()
        elif min(job.run_threads, lately) > sched.assigned:
            logger.info("Lean job %s has %d of its %d threads back: its build used %.1f cores for %.0f s",
                        job.id, min(job.run_threads, lately), job.run_threads, cores, REGAIN_WINDOW_SECONDS)
            sched.assigned = min(job.run_threads, lately)
            self.wake()

    async def _keep_sizes(self) -> None:
        """With compile permits: what the compiles that ended since the last call held goes into
        the store, to size each module's next compile after a restart too."""
        measured = self.permits.finished() if self.permits is not None else []
        if not measured:
            return
        try:
            await asyncio.to_thread(self.store.record_modules, measured)
        except Exception as error:
            # They only size later compiles; the modules are measured again when they compile again.
            logger.warning("The sizes of %d compiled modules were not kept (%s: %s)", len(measured),
                           type(error).__name__, error)

    async def _limit_memory(self, job: ServiceJob) -> None:
        """Stop a running job one of whose Lean processes holds more than `process_memory_gib`: it
        ends unavailable (`_stopped`) instead of taking the machine's memory, which stops every
        other check and queues it again, itself included at the head. A resident session that
        holds such a process ends with it: its next check starts a new one."""
        limit = int(self.config.process_memory_gib * GIB)
        group, task = job.group, job.task
        if (not limit or group is None or task is None or task.done() or job.memory_limited is not None
                or job.sched.state != "running"):
            return
        held = {each: await asyncio.to_thread(each.largest_process) for each in (group, *job.borrowed)}
        largest = max(held.values())
        if largest <= limit or job.group is not group:
            return
        logger.warning("Lean job %s is stopped: one of its processes holds %.1f GiB, past the limit of %g GiB",
                       job.id, largest / GIB, self.config.process_memory_gib)
        job.memory_limited = largest
        for session_group in job.borrowed:
            if held.get(session_group, 0) > limit:
                await asyncio.to_thread(session_group.terminate)
        task.cancel()

    async def _evict_idle_sessions(self) -> None:
        """Close the sessions idle for `session_idle_minutes`, except those a check waits for: a
        check can wait to start for longer than that,
        and a session closed meanwhile is a cold start when the check runs. A
        paused check, or one of a paused lane, keeps nothing: it may wait without end."""
        keep = {job.session_key for job in self.jobs.values()
                if job.session_key and not job.sched.paused and (job.sched.state == "queued" or job.session_claim)}
        await self.sessions.evict(keep=keep if "interactive" not in self.paused_lanes else ())
        low = self._last.get("memory_available")
        if low is not None and low < self.config.low_watermark_gib * GIB:
            # Memory comes first: an idle session can start again, also one a check waits for.
            await self.sessions.evict(one=True)

    async def _sample_loop(self) -> None:
        last_sample = last_prune = 0.0
        while True:
            slept = time.monotonic()
            await asyncio.sleep(TICK_SECONDS)
            self.loop_lag += max(0.0, time.monotonic() - slept - TICK_SECONDS)
            try:
                now = self.clock()
                await self._flush()
                for job in list(self.jobs.values()):
                    try:
                        await self._sample_job(job)
                        self._release_idle_threads(job)
                        await self._limit_memory(job)
                    except Exception:
                        # One job's failed measurement costs neither the others' nor the rest of
                        # this tick.
                        logger.exception("Measuring Lean job %s failed; it is retried", job.id)
                    if (job.sched.lane == "interactive" and not job.abandoned and not job.done.is_set()
                            and now - (job.row.get("last_polled_at") or now) > CLIENT_SECONDS):
                        job.abandoned = True  # Its client has gone.
                        asyncio.create_task(self.cancel(job.id))
                await self._evict_idle_sessions()
                if now - last_sample >= SAMPLE_SECONDS:
                    last_sample = now
                    self._last["cpu_busy"] = self._cpu.busy()
                    jobs = list(self.jobs.values())
                    await asyncio.to_thread(
                        self.store.sample, at=now, cpu_busy=self._last["cpu_busy"],
                        memory_available=self._last["memory_available"],
                        commit_available=self._last["commit_available"],
                        threads_in_use=sum(job.sched.assigned for job in jobs if job.sched.state == "running"),
                        # As `status` counts them: not a job whose build waits for a build slot.
                        running=sum(self._state(job) == "running" for job in jobs),
                        queued=sum(job.sched.state == "queued" for job in jobs),
                        suspended=sum(job.sched.state == "suspended" for job in jobs))
                    await self._keep_sizes()
                if now - last_prune >= 3600:
                    last_prune = now
                    await asyncio.to_thread(self.store.prune, now)
                    if self.config.share_outputs_gib:
                        shared = await asyncio.to_thread(
                            self.deduper.run, int(self.config.share_outputs_gib * 1024**3))
                        if shared["shared"]:
                            logger.info("Shared %.1f GB of identical build outputs on disk", int(shared["shared"]) / 1e9)
            except Exception:
                logger.exception("Lean service measurement failed; it is retried")
