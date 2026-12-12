"""Compile permits: the gate that stands in for the compiler, and which process is granted when.

The gate (lean_gate.py) runs as Lake would start it; the compiler it becomes is a small script,
and no Lean runs.
"""
from __future__ import annotations

import asyncio
import errno
import importlib.util
import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

pytest.importorskip("fcntl")  # The gate holds a POSIX lock.

from formal_geyser.lean_service import permits as permits_module  # noqa: E402
from formal_geyser.lean_service.permits import (  # noqa: E402
    GATE,
    GRANTS,
    REQUESTS,
    Permits,
    compiled_module,
    stand_in,
)
from formal_geyser.lean_service.scheduler import GIB  # noqa: E402
from formal_geyser.registry import EnvironmentUnavailable, file_sha256  # noqa: E402

# Stands for the compiler. With a source file it says what it was started with, holds HOLD_BYTES
# of memory and runs until `<source>.end` is there; without one it answers and ends. It writes the
# compiled file it was asked for only if `<source>.write` is there: a compile that leaves none is
# what a module with an error leaves.
COMPILER = """
import json, os, sys, time
sources = [item for item in sys.argv[1:] if item.endswith(".lean")]
if not sources:
    print("compiler:" + " ".join(sys.argv[1:]) + ":" + os.environ.get("LEAN_NUM_THREADS", ""))
    sys.exit(0)
held = b"x" * int(os.environ.get("HOLD_BYTES", "0"))
with open(sources[0] + ".started", "w") as stream:
    json.dump({"threads": os.environ.get("LEAN_NUM_THREADS"), "arguments": sys.argv[1:], "pid": os.getpid()}, stream)
while not os.path.exists(sources[0] + ".end"):
    time.sleep(0.02)
if os.path.exists(sources[0] + ".write"):
    output = sys.argv[sys.argv.index("-o") + 1]
    os.makedirs(os.path.dirname(output), exist_ok=True)
    with open(output, "w") as stream:
        stream.write("compiled")
"""


def compiler(directory: Path) -> Path:
    path = directory / "lean"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"#!{sys.executable}\n{COMPILER}", encoding="utf-8")
    path.chmod(0o755)
    return path


class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class Build:
    """A job's Lake build, as far as the permits see it: compiles that start through the gate."""

    def __init__(self, root: Path, permits: Permits, job: str = "job", estimate: int = GIB,
                 end_after_error: float | None = None, **environment):
        self.root, self.permits, self.job = root / job, permits, job
        self.lean = compiler(self.root / "toolchain")
        self.processes: list[subprocess.Popen] = []
        permits.add(job, estimate=estimate, pids=lambda: [process.pid for process in self.processes])
        self.environment = {**os.environ, "LEAN_NUM_THREADS": "8", **environment,
                            **permits.build(job, self.root / "scratch" / "permits", root=self.root / "slot",
                                            lean=self.lean, end_after_error=end_after_error)}

    def compile(self, module: str, seen: bool = True) -> Path:
        """Start a compile of `module` through the gate and, with `seen`, step the permits until
        they have taken its request in."""
        relative = module.replace(".", "/")
        source = self.root / "slot" / "source" / (relative + ".lean")
        source.parent.mkdir(parents=True, exist_ok=True)
        source.write_text("", encoding="utf-8")
        self.processes.append(subprocess.Popen(
            [sys.executable, "-I", "-S", str(GATE), str(self.lean), "--json", str(source), "-o",
             str(self.root / "slot/.lake/build/lib/lean" / (relative + ".olean")), "--json"], env=self.environment))
        if seen:
            settle(self.permits, lambda: self.process(source) is not None or self.started(source) is not None)
        return source

    def process(self, source: Path):
        """The permits' record of the compile of `source`, while it waits or runs."""
        return next((process for process in self.permits._jobs[self.job].processes.values()
                     if process.source == str(source)), None)

    @staticmethod
    def started(source: Path) -> dict | None:
        try:
            return json.loads(Path(str(source) + ".started").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None

    @staticmethod
    def end(source: Path, wrote: bool = False) -> None:
        """Let the compile of `source` end; with `wrote`, having written its compiled file."""
        if wrote:
            Path(str(source) + ".write").write_text("", encoding="utf-8")
        Path(str(source) + ".end").write_text("", encoding="utf-8")

    def close(self) -> None:
        for process in self.processes:
            if process.poll() is None:
                process.kill()
            process.wait()


def settle(permits: Permits, condition, seconds: float = 30.0) -> None:
    """Step the permits until `condition` holds."""
    deadline = time.monotonic() + seconds
    while True:
        permits.step()
        if condition():
            return
        assert time.monotonic() < deadline, "the permits did not get there"
        time.sleep(0.02)


@pytest.fixture
def gate(tmp_path):
    clock = Clock()
    permits = Permits(tmp_path / "state" / "permits", compile_threads=4, clock=clock)
    builds: list[Build] = []

    def build(job: str = "job", **kwargs) -> Build:
        builds.append(Build(tmp_path, permits, job, **kwargs))
        return builds[-1]

    try:
        yield permits, clock, build
    finally:
        for each in builds:
            each.close()
        permits.stop()


def test_the_module_of_a_compile_is_read_from_where_lake_has_it_written():
    arguments = ["--json", "/slot/source/Library/Area/Name.lean", "-o", "/slot/.lake/build/lib/lean/Library/Area/Name.olean",
                 "-i", "/slot/.lake/build/lib/lean/Library/Area/Name.ilean", "-c", "/slot/.lake/build/ir/Library/Area/Name.c",
                 "--setup", "/slot/.lake/build/ir/Library/Area/Name.setup.json", "--json"]
    assert compiled_module(arguments) == ("Library.Area.Name", "/slot/source/Library/Area/Name.lean")
    assert compiled_module(["/elsewhere/Name.lean", "-o", "/elsewhere/Name.olean"]) == (None, "/elsewhere/Name.lean")
    assert compiled_module(["--version"]) == (None, None)
    # In a build, only what it writes below its own directory names a module.
    assert compiled_module(arguments, "/slot") == ("Library.Area.Name", "/slot/source/Library/Area/Name.lean")
    assert compiled_module(arguments, "/other") == (None, "/slot/source/Library/Area/Name.lean")
    assert compiled_module(["A.lean", "-o", ".lake/build/lib/lean/A/B.olean"], "/slot") == ("A.B", "A.lean")
    assert compiled_module(["A.lean", "-o", "../x/.lake/build/lib/lean/A/B.olean"], "/slot") == (None, "A.lean")
    # The compiled file itself is known only below the directory the build runs in.
    assert permits_module._compiled(arguments, "/slot")[2] == "/slot/.lake/build/lib/lean/Library/Area/Name.olean"
    assert permits_module._compiled(arguments)[2] is None and permits_module._compiled(arguments, "/other")[2] is None
    assert compiled_module(["A.lean", "-o", "/slotted/.lake/build/lib/lean/A.olean"], "/slot") == (None, "A.lean")


def test_a_compile_waits_for_its_permit_runs_with_the_threads_it_is_given_and_is_measured(gate):
    permits, clock, build = gate
    job = build(HOLD_BYTES=str(48 * 2**20))
    permits.allow({"job": 1}, blocked={"job"}, order=["job"])
    source = job.compile("Library.Area.Name")
    for _ in range(3):
        permits.step()
    held = permits.demand()["job"]
    assert (held.used, held.waiting, held.overdue) == (0, 1, 0) and job.started(source) is None
    # A job with no process running is granted one whatever memory there is, with the thread it
    # may always hold.
    permits.allow({"job": 1}, order=["job"])
    settle(permits, lambda: job.started(source) is not None)
    assert job.started(source)["threads"] == "1"
    job.end(source)
    settle(permits, lambda: permits.demand()["job"].used == 0)
    # The next one is given the threads its job has to spare, up to `compile_threads`.
    permits.allow({"job": 6}, order=["job"], memory=10 * GIB, commit=10 * GIB)
    second = job.compile("Library.Area.Other")
    settle(permits, lambda: job.started(second) is not None)
    started = job.started(second)
    assert started["threads"] == "4" and started["arguments"][1] == str(second)
    held = permits.demand()["job"]
    assert (held.used, held.waiting, held.expected, held.peak, held.processes) == (4, 0, GIB, 4, 1)
    # It is found among the job's processes by its source file, and measured each second.
    clock.now += 2.0
    permits.step()
    assert job.process(second).pid == started["pid"] and job.process(second).peak > 40 * 2**20
    assert permits.demand()["job"].measured == job.process(second).memory > 40 * 2**20
    clock.now += 3.0
    job.end(second)
    settle(permits, lambda: permits.demand()["job"].used == 0)
    [(module, peak, seconds)] = [item for item in permits.finished() if item[0] == "Library.Area.Other"]
    assert module == "Library.Area.Other" and 40 * 2**20 < peak < 200 * 2**20 and 3.0 <= seconds <= 6.0
    assert permits.sizes["Library.Area.Other"] == peak and permits.finished() == []
    # Its request and its grant are gone with it.
    requests, grants = Path(job.environment[REQUESTS]), Path(job.environment[GRANTS])
    assert list(requests.iterdir()) == [] and [path.name for path in grants.iterdir()] == ["alive"]


def test_anything_else_becomes_the_compiler_at_once(gate):
    permits, _, build = gate
    job = build()
    done = subprocess.run([sys.executable, "-I", "-S", str(GATE), str(job.lean), "--version"],
                          env=job.environment, capture_output=True, text=True, timeout=30)
    assert done.returncode == 0 and done.stdout.strip() == "compiler:--version:8"
    assert list(Path(job.environment[REQUESTS]).iterdir()) == []
    # So does a compile outside a build with permits.
    plain = {key: value for key, value in job.environment.items() if key not in (REQUESTS, GRANTS)}
    source = job.root / "Plain.lean"
    source.write_text("", encoding="utf-8")
    process = subprocess.Popen([sys.executable, "-I", "-S", str(GATE), str(job.lean), str(source), "-o", "x.olean"],
                               env=plain)
    job.processes.append(process)
    deadline = time.monotonic() + 30
    while job.started(source) is None and time.monotonic() < deadline:
        time.sleep(0.02)
    assert job.started(source)["threads"] == "8"
    job.end(source)
    assert process.wait(timeout=30) == 0


def test_grants_follow_the_jobs_threads_the_memory_and_the_order_they_asked_in(gate):
    permits, clock, build = gate
    permits.compile_threads = 1
    permits.sizes["Big"] = 8 * GIB  # What its last compile held.
    job = build()
    sources = {}
    permits.allow({"job": 1}, blocked={"job"}, order=["job"])  # Until all five have asked.
    for name in ("Small1", "Big", "Small2", "Small3", "Small4"):
        clock.now += 0.01
        sources[name] = job.compile(name)
    permits.allow({"job": 3}, order=["job"], memory=3 * GIB, commit=3 * GIB)

    def running():
        return sorted(name for name, source in sources.items() if job.started(source) is not None)

    # The first is granted whatever it takes; Big, sized at 9.2 GiB, does not fit and is passed
    # over; the job has three threads.
    settle(permits, lambda: len(running()) == 3)
    assert running() == ["Small1", "Small2", "Small3"]
    held = permits.demand()["job"]
    assert (held.used, held.waiting, held.expected) == (3, 2, 3 * GIB)
    # A thread comes free: the next that fits takes it, still not Big.
    job.end(sources["Small1"])
    settle(permits, lambda: permits.demand()["job"].used == 2)
    permits.allow({"job": 3}, order=["job"], memory=2 * GIB, commit=20 * GIB)
    settle(permits, lambda: len(running()) == 4)
    assert "Small4" in running() and "Big" not in running()
    # Once Big has waited long, nothing of its job goes before it.
    late = job.compile("Late")
    clock.now += permits_module.HEAD_SECONDS
    job.end(sources["Small2"])
    settle(permits, lambda: permits.demand()["job"].used == 2)
    permits.allow({"job": 3}, order=["job"], memory=2 * GIB, commit=20 * GIB)
    for _ in range(5):
        permits.step()
    assert job.started(late) is None and job.started(sources["Big"]) is None
    # It is granted when its memory is there,
    permits.allow({"job": 3}, order=["job"], memory=10 * GIB, commit=20 * GIB)
    settle(permits, lambda: job.started(sources["Big"]) is not None)
    assert job.started(late) is None and permits.demand()["job"].expected == 2 * GIB + int(8 * GIB * permits_module.SAFETY)
    # or, whatever memory there is, once nothing else of the job runs.
    for name in ("Small3", "Small4", "Big"):
        job.end(sources[name])
    permits.allow({"job": 3}, order=["job"], memory=0, commit=0)
    settle(permits, lambda: job.started(late) is not None)
    assert permits.demand()["job"].used == 1


def _head(gate, sizes: dict[str, tuple[int, float]], *, running_for: float = permits_module.HEAD_SECONDS):
    """A build with `Long` running and `Big`, which does not fit, at the head of what waits:
    it has waited `running_for` seconds, and so long `Long` has run. The modules' sizes (GiB) and
    the seconds their compiles run are `sizes`."""
    permits, clock, build = gate
    permits.compile_threads = 1
    for module, (size, seconds) in sizes.items():
        permits.sizes[module], permits.seconds[module] = size * GIB, seconds
    job = build()
    permits.allow({"job": 6}, order=["job"], memory=2 * GIB, commit=2 * GIB)
    long = job.compile("Long")
    settle(permits, lambda: job.started(long) is not None)  # Nothing of the job ran: whatever memory there is.
    big = job.compile("Big")
    clock.now += running_for
    return permits, clock, job, long, big


def _decide(permits: Permits, memory: int) -> None:
    """A decision made from what the permits hold now, with `memory` to let in."""
    permits.demand()
    permits.allow({"job": 6}, order=["job"], memory=memory, commit=memory)


def test_behind_a_head_that_waits_for_memory_only_what_cannot_delay_it_goes_first(gate):
    # Sized with the margin: Long 4.6 GiB, Big 9.2, Quick and Slow 1.15; New was never measured
    # and counts at what its job gives one process, 1 GiB, with nothing known of how long it runs.
    permits, clock, job, long, big = _head(gate, {"Long": (4, 300.0), "Big": (8, 300.0), "Quick": (1, 30.0),
                                                 "Slow": (1, 400.0)})
    quick, slow, new = job.compile("Quick"), job.compile("Slow"), job.compile("New")
    # Big cannot start before Long ends, 240 s from now, and does not fit even then (4 + 4.6 GiB):
    # it starts when nothing of the job runs. Quick ends before that and goes first. Slow would
    # still run then, and of New nothing says it would not: both fit now, and both wait.
    _decide(permits, 4 * GIB)
    settle(permits, lambda: job.started(quick) is not None)
    for _ in range(5):
        permits.step()
    assert [job.started(source) is not None for source in (big, slow, new)] == [False, False, False]
    assert permits.demand()["job"].used == 2
    # With 7 GiB to let in, Big fits once Quick and Long have ended, and 3.55 GiB are to spare
    # beside it then: Slow and New fit in that and may run on past Big's start.
    _decide(permits, 7 * GIB)
    settle(permits, lambda: job.started(slow) is not None and job.started(new) is not None)
    assert job.started(big) is None and permits.demand()["job"].used == 4
    # A further one that would still run then finds too little left to spare beside Big: of the
    # 3.55 GiB, Slow and New have 2.15 (New is not taken to have ended by then: nothing says how
    # long it runs), and it is sized at 2.3.
    permits.sizes["Slower"], permits.seconds["Slower"] = 2 * GIB, 500.0
    slower = job.compile("Slower")
    for _ in range(5):
        permits.step()
    assert job.started(slower) is None and job.started(big) is None
    # Long and Quick end. Until a decision lets more in, Big waits for Slow and New to end as
    # well, and Slower would still run then. With its memory there, Big starts before Slower.
    job.end(long)
    job.end(quick)
    settle(permits, lambda: permits.demand()["job"].used == 2)
    for _ in range(5):
        permits.step()
    assert job.started(slower) is None and job.started(big) is None
    _decide(permits, 10 * GIB)
    settle(permits, lambda: job.started(big) is not None)
    assert job.started(slower) is None


def test_a_head_waits_for_a_compile_past_its_time_half_as_long_again_as_it_has_run(gate):
    # Long's compile runs 100 s and has run 200: it is taken to run 100 more (scheduler.OVERDUE).
    permits, clock, job, long, big = _head(gate, {"Long": (4, 100.0), "Big": (8, 300.0), "Mid": (1, 90.0),
                                                 "Slow": (1, 150.0)}, running_for=200.0)
    mid, slow = job.compile("Mid"), job.compile("Slow")
    _decide(permits, 4 * GIB)
    settle(permits, lambda: job.started(mid) is not None)
    for _ in range(5):
        permits.step()
    assert job.started(slow) is None and job.started(big) is None


def test_a_module_never_measured_goes_before_a_head_by_the_time_modules_mostly_run(gate):
    permits, clock, _ = gate
    for index in range(100):  # Enough modules measured: 0.5 GiB and 10 s each, three of them 500 s.
        permits.sizes[f"Known{index}"], permits.seconds[f"Known{index}"] = GIB // 2, 500.0 if index < 3 else 10.0
    permits, clock, job, long, big = _head(gate, {"Long": (4, 300.0), "Big": (8, 300.0)})
    new = job.compile("New")
    _decide(permits, 4 * GIB)
    settle(permits, lambda: job.started(new) is not None)  # Taken to run 10 s: it ends before Long does.
    assert job.started(big) is None
    # Nothing says how long a compile runs that names no module of the build: it waits.
    outside = job.root / "Outside.lean"
    outside.write_text("", encoding="utf-8")
    job.processes.append(subprocess.Popen(
        [sys.executable, "-I", "-S", str(GATE), str(job.lean), str(outside), "-o", str(job.root / "Outside.olean")],
        env=job.environment))
    settle(permits, lambda: job.process(outside) is not None)
    _decide(permits, 4 * GIB)
    for _ in range(5):
        permits.step()
    assert job.started(outside) is None


def test_a_job_the_decision_blocks_or_does_not_name_is_given_nothing_and_its_wait_is_counted(gate):
    permits, clock, build = gate
    job = build()
    permits.allow({"job": 4}, blocked={"job"}, order=["job"], memory=10 * GIB, commit=10 * GIB)
    source = job.compile("A")
    for _ in range(3):
        clock.now += 2.0
        permits.step()
    held = permits.demand()["job"]
    assert job.started(source) is None and (held.used, held.waiting, held.overdue) == (0, 1, 1)
    assert 4.0 <= held.starved <= 6.0
    # A job the decision does not name is suspended: it is given nothing, and that time is its
    # suspension's, not counted a second time here.
    permits.allow({}, order=[], memory=10 * GIB, commit=10 * GIB)
    for _ in range(3):
        clock.now += 2.0
        permits.step()
    assert job.started(source) is None and permits.demand()["job"].starved == held.starved
    permits.allow({"job": 4}, order=["job"], memory=10 * GIB, commit=10 * GIB)
    settle(permits, lambda: job.started(source) is not None)
    starved = permits.demand()["job"].starved
    clock.now += 5.0
    permits.step()
    assert permits.demand()["job"].starved == starved  # It runs: the wait is over.


def test_memory_granted_since_the_demand_a_decision_was_made_from_is_not_let_in_again(gate):
    permits, clock, build = gate
    permits.compile_threads = 1
    job = build()
    permits.allow({"job": 3}, order=["job"], memory=2 * GIB, commit=2 * GIB)
    first = job.compile("R")
    settle(permits, lambda: job.started(first) is not None)
    assert permits.demand()["job"].used == 1  # What the scheduler reads: one compile, one GiB to spare.
    second = job.compile("A")
    settle(permits, lambda: job.started(second) is not None)
    third = job.compile("B")
    for _ in range(3):
        permits.step()
    assert job.started(third) is None  # The two GiB are let in.
    # Its decision arrives, made before the second was granted: it says one GiB is to spare.
    permits.allow({"job": 3}, order=["job"], memory=GIB, commit=GIB)
    for _ in range(5):
        permits.step()
    assert job.started(third) is None
    # One made from what the permits hold now lets the third in.
    assert permits.demand()["job"].used == 2
    permits.allow({"job": 3}, order=["job"], memory=GIB, commit=GIB)
    settle(permits, lambda: job.started(third) is not None)


def test_one_compile_moves_a_modules_size_up_at_once_and_down_slowly_if_it_ran_in_full(tmp_path):
    permits = Permits(tmp_path / "permits")
    permits._record("M", 4 * GIB, 100.0)
    assert (permits.sizes["M"], permits.seconds["M"]) == (4 * GIB, 100.0)
    # One that failed at its first lines, or that its build's end stopped, says nothing.
    permits._record("M", GIB // 4, 3.0)
    assert (permits.sizes["M"], permits.seconds["M"]) == (4 * GIB, 100.0)
    # One that ran about as long lowers it by a tenth,
    permits._record("M", GIB, 60.0)
    assert (permits.sizes["M"], permits.seconds["M"]) == (int(4 * GIB * 0.9), 60.0)
    # and a higher peak counts at once, however short the compile.
    permits._record("M", 6 * GIB, 2.0)
    assert (permits.sizes["M"], permits.seconds["M"]) == (6 * GIB, 60.0)
    assert permits.finished() == [("M", 4 * GIB, 100.0), ("M", 4 * GIB, 100.0), ("M", int(4 * GIB * 0.9), 60.0),
                                  ("M", 6 * GIB, 60.0)]
    assert permits.finished() == []


def test_a_short_compile_that_wrote_its_compiled_file_brings_the_modules_record_down(tmp_path):
    permits = Permits(tmp_path / "permits")
    permits._record("M", 21 * GIB, 1744.0)
    # Rewritten to compile in two minutes: no compile of it reaches half of the old time again.
    # One that left no compiled file says nothing, as before;
    permits._record("M", 2 * GIB, 110.0)
    assert (permits.sizes["M"], permits.seconds["M"]) == (21 * GIB, 1744.0)
    # one that wrote it was a full compile of the module as it is now.
    permits._record("M", 2 * GIB, 110.0, completed=True)
    assert (permits.sizes["M"], permits.seconds["M"]) == (2 * GIB, 110.0)
    # About as long as the last full one, a compile still lowers the size a tenth at a time,
    permits._record("M", GIB, 100.0, completed=True)
    assert (permits.sizes["M"], permits.seconds["M"]) == (int(2 * GIB * 0.9), 100.0)
    # and a higher peak counts at once, with the seconds of a compile that wrote its file.
    permits._record("M", 3 * GIB, 20.0, completed=True)
    assert (permits.sizes["M"], permits.seconds["M"]) == (3 * GIB, 20.0)
    assert [item[1:] for item in permits.finished()] == [
        (21 * GIB, 1744.0), (21 * GIB, 1744.0), (2 * GIB, 110.0), (int(2 * GIB * 0.9), 100.0), (3 * GIB, 20.0)]


def test_what_a_compile_left_says_whether_it_ran_in_full(gate):
    permits, clock, build = gate
    job = build(HOLD_BYTES=str(48 * 2**20))
    for module in ("A", "B"):
        permits.sizes[module], permits.seconds[module] = 4 * GIB, 1000.0
    permits.allow({"job": 8}, order=["job"], memory=64 * GIB, commit=64 * GIB)
    wrote, failed = job.compile("A"), job.compile("B")
    settle(permits, lambda: job.started(wrote) is not None and job.started(failed) is not None)
    clock.now += 2.0
    settle(permits, lambda: job.process(wrote).peak > 0 and job.process(failed).peak > 0)
    clock.now += 3.0
    job.end(wrote, wrote=True)
    job.end(failed)
    settle(permits, lambda: permits.demand()["job"].used == 0)
    # A: five seconds against a thousand on record, and its compiled file is there.
    assert 40 * 2**20 < permits.sizes["A"] < 200 * 2**20 and 3.0 <= permits.seconds["A"] <= 6.0
    # B left none: a compile that failed, which moves nothing down.
    assert (permits.sizes["B"], permits.seconds["B"]) == (4 * GIB, 1000.0)
    state = permits._jobs["job"]
    assert (state.failures, state.failed, state.ending, state.refusals) == (1, ["B"], False, 0)
    # A build that did not ask for it is never ended for an error.
    assert permits.built("job") is None


def test_a_build_is_ended_some_time_after_its_first_failed_compile(gate):
    permits, clock, build = gate
    permits.compile_threads = 1
    job = build(end_after_error=60.0)
    permits.allow({"job": 2}, order=["job"], memory=64 * GIB, commit=64 * GIB)
    sources = {name: job.compile(name) for name in ("A", "B", "C")}
    settle(permits, lambda: job.started(sources["A"]) is not None and job.started(sources["B"]) is not None)
    assert job.started(sources["C"]) is None
    job.end(sources["A"])  # A fails: it leaves no compiled file.
    # Until the time is up the build goes on as before: C takes the thread A gave back.
    settle(permits, lambda: job.started(sources["C"]) is not None)
    clock.now += 59.0
    sources["D"] = job.compile("D")
    for _ in range(3):
        permits.step()
    held = permits.demand()["job"]
    assert (held.used, held.waiting) == (2, 1) and job.process(sources["D"]).refused is False
    # Then every compile that waits is refused, and so is one that asks later: each ends as the
    # gate ends a refused compile, having started no compiler.
    spec = importlib.util.spec_from_file_location("lean_gate_for_test", GATE)
    lean_gate = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(lean_gate)
    assert lean_gate.REFUSED == permits_module.REFUSED
    clock.now += 2.0
    sources["E"] = job.compile("E")
    for process in job.processes[3:]:
        assert process.wait(timeout=30) == lean_gate.REFUSED_CODE
    settle(permits, lambda: len(permits._jobs["job"].processes) == 2)
    held = permits.demand()["job"]
    assert (held.used, held.waiting, held.overdue) == (2, 0, 0)
    assert job.started(sources["D"]) is None and job.started(sources["E"]) is None
    # Those that run end by themselves, and their records count as any compile's.
    job.end(sources["B"], wrote=True)
    job.end(sources["C"], wrote=True)
    settle(permits, lambda: permits.demand()["job"].used == 0)
    assert permits.built("job") == {"after_seconds": 60.0, "failed": 1, "failed_modules": ["A"], "refused": 2}
    # The job's next build starts anew.
    permits.build("job", job.root / "scratch" / "permits", root=job.root / "slot", lean=job.lean)
    state = permits._jobs["job"]
    assert (state.grace, state.failed_at, state.failed, state.ending, state.refusals) == (None, None, [], False, 0)


def test_a_compile_whose_output_is_not_known_never_counts_as_failed(gate):
    permits, clock, build = gate
    job = build(end_after_error=0.0)
    # As a build whose directory the service was not told: no compile names a file it can read.
    permits._jobs["job"].root = None
    permits.allow({"job": 2}, order=["job"], memory=64 * GIB, commit=64 * GIB)
    source = job.compile("A")
    settle(permits, lambda: job.started(source) is not None)
    job.end(source)
    settle(permits, lambda: permits.demand()["job"].used == 0)
    state = permits._jobs["job"]
    assert (state.failures, state.failed_at, state.ending) == (0, None, False)


def test_jobs_are_served_in_the_order_of_the_decision_from_one_budget(gate):
    permits, clock, build = gate
    permits.compile_threads = 1
    first, second = build("first"), build("second")
    running = {}
    for job in (first, second):
        running[job.job] = job.compile("Running")
        settle(permits, lambda: job.started(running[job.job]) is not None)
    waiting = {job.job: job.compile("Waiting") for job in (first, second)}
    assert {held.used for held in permits.demand().values()} == {1}  # The decision is made from this.
    permits.allow({"first": 2, "second": 2}, order=["second", "first"], memory=GIB, commit=GIB)
    settle(permits, lambda: second.started(waiting["second"]) is not None)
    for _ in range(3):
        permits.step()
    assert first.started(waiting["first"]) is None  # The one GiB went to the job served first.
    assert permits.demand()["first"].waiting == 1 and permits.demand()["second"].used == 2


async def test_a_process_the_service_starts_itself_asks_and_gives_back(gate):
    permits, clock, _ = gate
    permits.add("job", estimate=GIB)
    unknown = asyncio.create_task(permits.acquire("unknown"))
    first = asyncio.create_task(permits.acquire("job"))
    second = asyncio.create_task(permits.acquire("job"))
    third = asyncio.create_task(permits.acquire("job"))
    await asyncio.sleep(0.05)
    permits.allow({"job": 1}, order=["job"], memory=10 * GIB, commit=10 * GIB)
    permits.step()
    assert await asyncio.wait_for(unknown, 5) is None  # Its processes do not run by permit.
    await asyncio.wait_for(first, 5)
    await asyncio.sleep(0.05)
    held = permits.demand()["job"]
    assert not second.done() and (held.used, held.waiting, held.own, held.expected) == (1, 2, 1, GIB)
    # One that stops waiting does not keep its place.
    third.cancel()
    await asyncio.gather(third, return_exceptions=True)
    permits.step()
    assert permits.demand()["job"].waiting == 1
    permits.release("job", first.result())
    permits.step()
    permit = await asyncio.wait_for(second, 5)
    assert permits.demand()["job"].used == 1
    permits.release("job", permit)
    permits.step()
    assert permits.demand()["job"] == permits_module.Held(peak=1, processes=1)
    permits.remove("job")
    permits.step()
    assert permits.demand() == {}


def test_what_is_not_a_request_is_passed_over(gate, monkeypatch):
    permits, clock, build = gate
    job = build()
    requests = Path(job.environment[REQUESTS])
    one, two, three, four, five, six, seven = (f"{number}-{number:016x}" for number in range(1, 8))
    (requests / "junk.json").write_text(json.dumps({"id": "junk", "arguments": []}), encoding="utf-8")  # Not a request's name.
    (requests / (one + ".json")).write_text("not json", encoding="utf-8")
    (requests / (two + ".json")).write_text(json.dumps({"id": three, "arguments": []}), encoding="utf-8")
    (requests / (three + ".json")).write_text(json.dumps({"id": three, "arguments": "x.lean -o x.olean"}), encoding="utf-8")
    (requests / (four + ".tmp")).write_text("{", encoding="utf-8")
    (requests / (four + ".json")).symlink_to(requests / "junk.json")
    os.mkfifo(requests / (five + ".json"))  # Opening it for reading would wait for a writer.
    # More than a request holds, and brackets nested deeper than the reader follows.
    (requests / (six + ".json")).write_text(json.dumps({"id": six, "arguments": ["x" * permits_module.REQUEST_BYTES]}),
                                            encoding="utf-8")
    (requests / (seven + ".json")).write_text("[" * 50000, encoding="utf-8")
    opened = len(os.listdir("/proc/self/fd"))
    for _ in range(3):
        permits.step()
    assert permits.demand()["job"] == permits_module.Held()
    assert len(os.listdir("/proc/self/fd")) == opened  # None of them is left open,
    assert permits._jobs["job"].refused == {name + ".json" for name in (one, two, three, four, five, six, seven)}
    reads = []
    monkeypatch.setattr(permits_module.Permits, "_request", staticmethod(lambda path, name: reads.append(name)))
    permits.step()
    assert reads == []  # and none is read again.
    monkeypatch.undo()
    # A request that cannot be opened now, for want of descriptors say, is read at a later step.
    real, failed = os.open, []

    def short_of_descriptors(path, flags, *arguments, **options):
        if str(path).endswith(".json") and not failed:
            failed.append(str(path))
            raise OSError(errno.EMFILE, "Too many open files")
        return real(path, flags, *arguments, **options)
    monkeypatch.setattr(os, "open", short_of_descriptors)
    source = job.compile("Real")  # A real one is still served.
    settle(permits, lambda: job.started(source) is not None)
    assert failed and permits._jobs["job"].refused.isdisjoint({Path(path).name for path in failed})


def test_the_gate_writes_no_request_the_service_would_not_read(gate):
    permits, clock, build = gate
    job = build()
    spec = importlib.util.spec_from_file_location("lean_gate_for_test", GATE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module.REQUEST_BYTES == permits_module.REQUEST_BYTES
    # A compile whose arguments are longer than that runs at once, as in a build without permits.
    source = job.root / "Long.lean"
    source.write_text("", encoding="utf-8")
    job.end(source)
    process = subprocess.Popen([sys.executable, "-I", "-S", str(GATE), str(job.lean), str(source), "-o", "x.olean",
                                "-D" + "x" * permits_module.REQUEST_BYTES], env=job.environment)
    job.processes.append(process)
    assert process.wait(timeout=30) == 0 and job.started(source)["threads"] == "8"
    assert list(Path(job.environment[REQUESTS]).iterdir()) == []


def test_a_build_that_ended_takes_its_compiles_and_its_grants_with_it(gate):
    permits, clock, build = gate
    job = build()
    source = job.compile("A")
    waiting = job.compile("B")
    settle(permits, lambda: job.started(source) is not None)
    grants = Path(job.environment[GRANTS])
    assert permits.demand()["job"].waiting == 1 and grants.is_dir()
    permits.built("job")
    permits.step()
    assert permits.demand()["job"] == permits_module.Held(peak=1, processes=1) and not grants.exists()
    assert job.started(waiting) is None
    # The job goes on: its next build asks in a directory of its own again.
    again = permits.build("job", job.root / "scratch" / "permits")
    assert Path(again[GRANTS]).is_dir() and list(Path(again[REQUESTS]).iterdir()) == []


def test_its_own_thread_grants_without_being_asked(gate):
    permits, clock, build = gate
    job = build()
    permits.start()
    permits.start()  # Once.
    source = job.compile("A", seen=False)
    deadline = time.monotonic() + 30
    while job.started(source) is None and time.monotonic() < deadline:
        time.sleep(0.02)
    assert job.started(source)["threads"] == "1"
    permits.stop()
    assert permits._thread is None


def test_the_gate_goes_ahead_by_itself_when_nobody_serves_the_build(tmp_path):
    lean = compiler(tmp_path / "toolchain")
    requests, grants = tmp_path / "requests", tmp_path / "grants"
    requests.mkdir()
    grants.mkdir()
    # The gate as it is, with shorter waits.
    driver = ("import sys; sys.path.insert(0, sys.argv.pop(1)); import lean_gate; "
              "lean_gate.ALIVE_CHECK_SECONDS = 0.2; lean_gate.SILENT_SECONDS = 4.0; sys.exit(lean_gate.main(sys.argv))")
    environment = {**os.environ, REQUESTS: str(requests), GRANTS: str(grants), "LEAN_NUM_THREADS": "8"}

    def run(name: str) -> subprocess.Popen:
        source = tmp_path / (name + ".lean")
        source.write_text("", encoding="utf-8")
        Path(str(source) + ".end").write_text("", encoding="utf-8")
        return subprocess.Popen([sys.executable, "-I", "-S", "-c", driver, str(GATE.parent), str(lean), str(source), "-o",
                                 str(tmp_path / (name + ".olean"))], env=environment)

    # No `alive` file at all: nobody will answer.
    assert run("Missing").wait(timeout=30) == 0
    assert json.loads((tmp_path / "Missing.lean.started").read_text())["threads"] == "8"
    # One that is touched keeps the compile waiting; left alone for long enough, it does not.
    (grants / "alive").write_text("", encoding="utf-8")
    process = run("Served")
    for _ in range(15):
        time.sleep(0.1)
        os.utime(grants / "alive")
        assert process.poll() is None and not (tmp_path / "Served.lean.started").exists()
    assert process.wait(timeout=30) == 0
    # A request it cannot write does not hold it up either.
    environment[REQUESTS] = str(tmp_path / "missing")
    assert run("Unwritable").wait(timeout=30) == 0


def test_the_stand_in_toolchain_has_the_registered_lake_and_the_gate_for_its_compiler(tmp_path):
    toolchain = tmp_path / "toolchain"
    lean = compiler(toolchain / "bin")
    lake = toolchain / "bin" / "lake"
    lake.write_bytes(b"the registered Lake")
    (toolchain / "bin" / "leanc").write_text("leanc", encoding="utf-8")
    (toolchain / "lib" / "lean").mkdir(parents=True)
    (toolchain / "lib" / "lean" / "Init.olean").write_bytes(b"olean")
    root = tmp_path / "state" / "toolchains"
    made = stand_in(root, lean, lake, file_sha256(lake))
    home = made.parent.parent
    assert home.parent == root and made.name == "lake" and made.parent.name == "bin"
    assert made.read_bytes() == b"the registered Lake" and not made.is_symlink()
    assert (home / "lib").resolve() == toolchain / "lib" and (home / "bin" / "leanc").resolve() == toolchain / "bin" / "leanc"
    assert (home / "lib" / "lean" / "Init.olean").read_bytes() == b"olean"
    assert (home / "lean_gate.py").read_bytes() == GATE.read_bytes()
    # Its `lean` is the gate, which becomes the registered compiler.
    done = subprocess.run([str(home / "bin" / "lean"), "--version"], capture_output=True, text=True, timeout=30,
                          env={**os.environ, "LEAN_NUM_THREADS": "3"})
    assert done.returncode == 0 and done.stdout.strip() == "compiler:--version:3"
    # It is made once and checked each time: a changed file makes it anew,
    identity = made.stat().st_ino, (home / "bin" / "lean").stat().st_mtime_ns
    assert stand_in(root, lean, lake, file_sha256(lake)) == made
    assert (made.stat().st_ino, (home / "bin" / "lean").stat().st_mtime_ns) == identity
    (home / "bin" / "lean").write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")
    assert stand_in(root, lean, lake, file_sha256(lake)) == made
    assert subprocess.run([str(home / "bin" / "lean"), "--version"], capture_output=True, timeout=30).returncode == 0
    assert [path.name for path in root.iterdir()] == [home.name]  # Nothing half made stays.
    # and a Lake that is not the registered one is refused.
    with pytest.raises(EnvironmentUnavailable, match="changed"):
        stand_in(root, lean, lake, file_sha256(lean))
    other = tmp_path / "elsewhere" / "lake"
    other.parent.mkdir()
    other.write_bytes(b"the registered Lake")
    with pytest.raises(EnvironmentUnavailable, match="one directory"):
        stand_in(root, lean, other, file_sha256(other))


def test_builds_that_start_together_make_one_stand_in(tmp_path):
    toolchain = tmp_path / "toolchain"
    lean = compiler(toolchain / "bin")
    lake = toolchain / "bin" / "lake"
    lake.write_bytes(b"the registered Lake")
    (toolchain / "lib").mkdir()
    root, pin = tmp_path / "state" / "toolchains", file_sha256(lake)
    made, failed = [], []
    together = threading.Barrier(8)

    def make():
        together.wait()
        try:
            made.append(stand_in(root, lean, lake, pin))
        except Exception as error:
            failed.append(error)
    threads = [threading.Thread(target=make) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(30)
    assert not failed and len(set(made)) == 1 and len(made) == 8
    assert [path.name for path in root.iterdir()] == [made[0].parent.parent.name]
    assert subprocess.run([str(made[0].with_name("lean")), "--version"], capture_output=True, timeout=30).returncode == 0


def test_a_module_never_measured_is_sized_as_modules_are_not_as_its_whole_job(gate):
    """A module never measured counts at UNMEASURED, or as most measured modules do, not at its
    job's estimate."""
    permits, clock, build = gate
    permits.compile_threads = 1
    job = build(estimate=12 * GIB)
    sources = {}

    def ask(*names):
        permits.allow({"job": 1}, blocked={"job"}, order=["job"])  # Until they have all asked.
        for name in names:
            clock.now += 0.01
            sources[name] = job.compile(name)

    def running():
        return sorted(name for name, source in sources.items() if job.started(source) is not None)

    # Few modules are measured yet: a new one counts at UNMEASURED with the margin, 2.3 GiB. The
    # first is granted whatever it takes, the second fits in what is left of 5 GiB, the third does not.
    assert permits._unmeasured() == int(permits_module.UNMEASURED * permits_module.SAFETY)
    ask("A", "B", "C")
    permits.allow({"job": 8}, order=["job"], memory=5 * GIB, commit=5 * GIB)
    settle(permits, lambda: len(running()) == 2)
    for _ in range(5):
        permits.step()
    assert running() == ["A", "B"] and permits.demand()["job"].expected == 2 * permits._unmeasured()
    for name in ("A", "B"):
        job.end(sources[name])
    settle(permits, lambda: job.started(sources["C"]) is not None)  # Nothing else of the job runs.
    job.end(sources["C"])
    settle(permits, lambda: permits.demand()["job"].used == 0)
    # Enough are measured: most hold half a GiB, one is very large. A new one counts as most do.
    for index in range(60):
        permits.sizes[f"Known{index}"] = GIB // 2
    permits.sizes["Giant"] = 20 * GIB
    usual = int(GIB // 2 * permits_module.SAFETY)
    assert permits._unmeasured() == usual
    ask("D", "E", "F", "G", "Giant")
    permits.allow({"job": 8}, order=["job"], memory=3 * GIB, commit=3 * GIB)
    settle(permits, lambda: len(running()) == 7)
    for _ in range(5):
        permits.step()
    assert job.started(sources["Giant"]) is None  # What was measured still counts at what it held.
    assert permits.demand()["job"].expected == 4 * usual


def test_a_new_module_never_counts_above_what_its_job_gives_one_process(gate):
    permits, clock, build = gate
    permits.compile_threads = 1
    job = build(estimate=GIB)  # A development check: its own estimate is below UNMEASURED.
    permits.allow({"job": 4}, order=["job"], memory=3 * GIB, commit=3 * GIB)
    sources = [job.compile(name, seen=False) for name in ("A", "B", "C", "D")]
    settle(permits, lambda: sum(job.started(source) is not None for source in sources) == 3)
    for _ in range(5):
        permits.step()
    assert permits.demand()["job"].expected == 3 * GIB and permits.demand()["job"].waiting == 1
