"""The Lean service core: jobs, deduplication, persistence, preemption and measurement.

The checks are synthetic (FakeRunner): no Lean runs. One test runs a small Python process
inside a job to measure it, and one uses the real Codex sandbox when it is installed.
"""
from __future__ import annotations

import asyncio
import collections
import errno
import functools
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

from formal_geyser import cgroups
from formal_geyser.coordination.models import LeanServiceConfig
from formal_geyser.coordination.runtime.executable import native_candidates
from formal_geyser.lean_service import client, executor
from formal_geyser.lean_service import service as service_module
from formal_geyser.lean_service.osjobs import JobGroup, Usage
from formal_geyser.lean_service.sandbox import CodexSandbox, Unsandboxed
from formal_geyser.lean_service.scheduler import GIB
from formal_geyser.lean_service.service import LeanService
from formal_geyser.process import ProcessResult, ProcessRunner
from tests.conftest import FakeRunner
from tests.lean_service_helpers import LocalClient

# The audited Codex as scripts/setup-linux.sh installs it, if it is installed.
CODEX = next((path for path in native_candidates(
    Path(__file__).resolve().parents[1] / ".tools/codex-0.167.2/node_modules/@openai") if path.is_file()), None)


class Gated(FakeRunner):
    """Holds the processes a predicate selects until released."""

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.holds: list[tuple] = []

    def hold(self, predicate):
        entered, release = asyncio.Event(), asyncio.Event()
        self.holds.append((predicate, entered, release))
        return entered, release

    async def run(self, argv, **kwargs):
        for predicate, entered, release in self.holds:
            if predicate(argv):
                entered.set()
                await release.wait()
        return await super().run(argv, **kwargs)


def builds(module):
    return lambda argv: "build" in argv and f"+{module}:olean" in argv


def inspects(module):
    return lambda argv: "--output" in argv and len(argv) > 4 and argv[4] == module


def spec(hub, *, lane="official", owner="w1", snapshot=None, directory=None, modules=("Baseline", "Candidate"),
         replay=None, inspections=(), blocking=True, label="check"):
    return {"kind": "check", "lane": lane, "owner": owner, "label": label, "blocking": blocking,
            "request": {"environment": hub.artifacts["environment-1"]["data"], "blobs": str(hub.blobs.root),
                        "snapshot": snapshot, "directory": None if directory is None else str(directory),
                        "modules": list(modules), "kernel_replay": snapshot is not None if replay is None else replay,
                        "inspections": list(inspections)}}


async def started(hub, runner=None, config=None, **kwargs):
    service = LeanService(hub.root, config or LeanServiceConfig(), runner=runner or FakeRunner(),
                          measure=lambda: (64 * GIB, 128 * GIB), threads=8, **kwargs)
    await service.start()
    return service


def workspace(tmp_path, name="work", files=None):
    directory = tmp_path / name
    for relative, body in (files or {"Other.lean": "def Other.value : Nat := 1\n"}).items():
        path = directory / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(body, encoding="utf-8")
    return directory


async def test_official_checks_of_one_input_are_one_job_whose_definitive_result_is_reused(proof_case):
    hub, _, artifact = proof_case
    runner = Gated()
    entered, release = runner.hold(builds("Candidate"))
    service = await started(hub, runner)
    try:
        first = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
        await asyncio.wait_for(entered.wait(), 30)
        second = await service.submit(spec(hub, snapshot=artifact["snapshot"], owner="w2"))
        assert second["id"] == first["id"] and second["deduplicated"] and second["state"] == "running"
        release.set()
        done = await service.wait(first["id"], 30)
        assert done["state"] == "done" and done["result"]["compilation"]["ok"] and done["result"]["definitive"]
        assert done["result"]["compilation"]["kernel_replay"]["ok"]
        again = await service.submit(spec(hub, snapshot=artifact["snapshot"], owner="w3"))
        assert (again["id"], again["state"], again["deduplicated"]) == (first["id"], "done", True)
        assert again["result"] == done["result"]
        other = await service.submit(spec(hub, snapshot=artifact["snapshot"], inspections=[
            {"module": "Candidate", "declaration": "Candidate.target", "statement": "Baseline.target"}]))
        assert other["id"] != first["id"]
        inspected = await service.wait(other["id"], 30)
        assert inspected["result"]["inspections"][0]["ok"]
    finally:
        await service.close()


async def test_an_unavailable_result_is_not_reused(proof_case):
    hub, _, artifact = proof_case
    service = await started(hub, FakeRunner(exit_code=1))  # Exit 1 without a finding: unavailable.
    try:
        first = await service.wait((await service.submit(spec(hub, snapshot=artifact["snapshot"])))["id"], 30)
        assert not first["result"]["compilation"]["ok"] and not first["result"]["definitive"]
        again = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
        assert again["id"] != first["id"] and not again["deduplicated"]
    finally:
        await service.close()


async def test_a_development_check_reads_working_files_in_place_and_ends_with_its_caller(proof_case, tmp_path):
    hub, _, _ = proof_case
    work = workspace(tmp_path, files={"Other.lean": "def Other.value : Nat := 1\n", "Other.md": "Prose.",
                                      ".private/Secret.lean": "-- private\n", "drafts/Draft.lean": "-- shared\n"})
    blobs_before = sorted(path.name for path in Path(hub.blobs.root).rglob("*") if path.is_file())
    runner = Gated()
    service = await started(hub, runner)
    try:
        result = await client.run(LocalClient(service), spec(hub, lane="interactive", directory=work, modules=["Other"]))
        compilation = result["compilation"]
        assert compilation["ok"] and "kernel_replay" not in compilation
        # Where the check's time went, step by step.
        assert {"doctor", "sources", "digest", "heartbeats", "compilation", "release", "library_check",
                "event_loop_lag"} <= result["timings"].keys()
        assert {"library_check", "sources", "slot", "recover", "synchronize", "outputs", "build", "unchanged",
                "release_check"} <= compilation["timings"].keys()
        assert all(seconds >= 0 for seconds in [*result["timings"].values(), *compilation["timings"].values()])
        slot = Path(compilation["workspace"]) / "source"
        assert sorted(path.relative_to(slot).as_posix() for path in slot.rglob("*.lean")) == ["Other.lean"]
        assert not (work / ".lake").exists() and not list(work.rglob("*.olean"))
        assert sorted(path.name for path in Path(hub.blobs.root).rglob("*") if path.is_file()) == blobs_before
        entered, _ = runner.hold(builds("Other"))
        waiting = asyncio.create_task(client.run(LocalClient(service), spec(hub, lane="interactive", directory=work,
                                                                            modules=["Other"])))
        await asyncio.wait_for(entered.wait(), 30)
        [job_id] = list(service.jobs)
        waiting.cancel()
        await asyncio.gather(waiting, return_exceptions=True)
        assert (await service.wait(job_id, 30))["outcome"] == "cancelled"
    finally:
        await service.close()


def test_working_sources_skip_private_and_build_directories_and_refuse_links(tmp_path):
    from formal_geyser.registry import RegistryError

    work = workspace(tmp_path, files={"A.lean": "a", "Sub/B.lean": "b", "Sub/Notes.md": "prose",
                                      "lakefile.lean": "config", "Sub/lakefile.lean": "nested",
                                      ".private/C.lean": "private", "drafts/D.lean": "draft",
                                      "Sub/drafts/E.lean": "nested draft", "__pycache__/F.lean": "cache"})
    read = executor.working_sources(work, max_files=10, max_bytes=1000)
    # A draft directory is reserved only at the top; a lakefile only at the top is configuration.
    assert read == {"A.lean": b"a", "Sub/B.lean": b"b", "Sub/lakefile.lean": b"nested",
                    "Sub/drafts/E.lean": b"nested draft"}
    with pytest.raises(RegistryError, match="more Lean files"):
        executor.working_sources(work, max_files=3, max_bytes=1000)
    with pytest.raises(RegistryError, match="byte limit"):
        executor.working_sources(work, max_files=10, max_bytes=5)
    outside = workspace(tmp_path, "outside", {"G.lean": "outside"})
    os.mkfifo(work / "Sub" / "Pipe.lean")  # Refused without waiting for a writer.
    with pytest.raises(RegistryError, match="byte limit"):
        executor.working_sources(work, max_files=10, max_bytes=1000)
    (work / "Sub" / "Pipe.lean").unlink()
    os.symlink(outside / "G.lean", work / "Sub" / "G.lean")
    with pytest.raises(ValueError, match="Linked"):
        executor.working_sources(work, max_files=10, max_bytes=1000)
    (work / "Sub" / "G.lean").unlink()
    os.symlink(outside, work / "Linked", target_is_directory=True)
    with pytest.raises(RegistryError, match="Linked directories"):
        executor.working_sources(work, max_files=10, max_bytes=1000)


def test_a_development_check_reads_only_its_modules_and_what_they_import(tmp_path):
    from formal_geyser.registry import RegistryError

    work = workspace(tmp_path, files={
        "A.lean": "import Sub.B\nimport Library.Module\nimport Missing\nimport drafts.D\ndef a := 1\n",
        "Sub/B.lean": "import C\nimport A\n", "C.lean": "def c := 1\n", "Unrelated.lean": "import Elsewhere\n",
        ".private/Missing.lean": "-- private\n", "drafts/D.lean": "-- a shared draft\n", "lakefile.lean": "config"})
    limits = {"max_files": 10, "max_bytes": 1000}
    sources, outside = executor.closure_sources(work, None, ["A"], **limits)
    assert list(sources) == ["A.lean", "C.lean", "Sub/B.lean"]
    assert sources == {path: (work / path).read_bytes() for path in sources}
    # What the project does not have is the libraries', or missing: Lean says which.
    assert outside == {"Init", "Library.Module", "Missing", "drafts.D"}
    # The whole directory read gives the same for a module that imports all of it.
    whole = workspace(tmp_path, "whole", {"A.lean": "import B\nimport Library.X\n", "B.lean": "def b := 1\n"})
    arguments = ("unused", None, str(whole), None, 10, 1000, ["A"])
    assert executor.prepared_sources(*arguments, True)[:2] == executor.prepared_sources(*arguments)[:2]
    # A draft's files take the place of the directory's.
    draft = workspace(tmp_path, "draft", {"Sub/B.lean": "import E\n", "E.lean": "def e := 1\n"})
    drafted, _ = executor.closure_sources(work, draft, ["A"], **limits)
    assert list(drafted) == ["A.lean", "E.lean", "Sub/B.lean"] and drafted["Sub/B.lean"] == b"import E\n"
    with pytest.raises(RegistryError, match="Missing source module: Nowhere"):
        executor.closure_sources(work, None, ["Nowhere"], **limits)
    with pytest.raises(RegistryError, match="Missing source module: lakefile"):
        executor.closure_sources(work, None, ["lakefile"], **limits)  # Configuration, not source.
    with pytest.raises(RegistryError, match="more Lean files"):
        executor.closure_sources(work, None, ["A"], max_files=2, max_bytes=1000)
    with pytest.raises(RegistryError, match="byte limit"):
        executor.closure_sources(work, None, ["A"], max_files=10, max_bytes=80)
    # No link is followed, at the file or on the way to it; a pipe is refused without waiting.
    elsewhere = workspace(tmp_path, "elsewhere", {"G.lean": "outside"})
    (work / "A.lean").write_text("import G\n", encoding="utf-8")
    os.mkfifo(work / "G.lean")
    with pytest.raises(RegistryError, match="byte limit"):
        executor.closure_sources(work, None, ["A"], **limits)
    (work / "G.lean").unlink()
    os.symlink(elsewhere / "G.lean", work / "G.lean")
    with pytest.raises(ValueError, match="Linked"):
        executor.closure_sources(work, None, ["A"], **limits)
    (work / "A.lean").write_text("import Linked.G\n", encoding="utf-8")
    os.symlink(elsewhere, work / "Linked", target_is_directory=True)
    with pytest.raises(RegistryError, match="Linked directories"):
        executor.closure_sources(work, None, ["A"], **limits)
    linked = tmp_path / "linked"
    os.symlink(work, linked, target_is_directory=True)
    with pytest.raises(RegistryError, match="does not exist or is a link"):
        executor.closure_sources(linked, None, ["A"], **limits)


def test_the_heartbeat_scan_reads_only_files_that_name_the_option(monkeypatch):
    read = []
    blank = executor._without_comments
    monkeypatch.setattr(executor, "_without_comments", lambda text: read.append(text) or blank(text))
    sources = {"A.lean": b"import B\nimport C\ntheorem a : True := trivial\n",
               "B.lean": b"-- set_option maxHeartbeats 0\ndef b := 1\n", "C.lean": b"set_option maxHeartbeats 0\n"}
    found = executor.unlimited_heartbeats(sources, ["A"])
    assert [item["fileName"] for item in found] == ["C.lean"]
    assert len(read) == 2  # A names no heartbeat option, so its text is not gone through.


async def test_an_official_check_continues_when_its_caller_stops_waiting(proof_case):
    hub, _, artifact = proof_case
    runner = Gated()
    entered, release = runner.hold(builds("Candidate"))
    service = await started(hub, runner)
    try:
        with client.waiting(0.2), pytest.raises(client.LeanJobPending) as pending:
            await client.run(LocalClient(service), spec(hub, snapshot=artifact["snapshot"]), wait=0.2)
        job_id = pending.value.job["id"]
        assert service.jobs[job_id].sched.state == "running"
        release.set()
        result = await client.run(LocalClient(service), spec(hub, snapshot=artifact["snapshot"]))
        assert result["compilation"]["ok"] and (await service.wait(job_id, 1))["state"] == "done"
    finally:
        await service.close()


async def test_a_check_the_service_lost_is_asked_again_not_rejected(proof_case):
    hub, _, artifact = proof_case
    service = await started(hub)

    class Forgetful(LocalClient):
        forgot = False

        async def wait(self, job_id, timeout):
            if not self.forgot:
                self.forgot = True
                raise KeyError(job_id)
            return await super().wait(job_id, timeout)

    try:
        runner = Gated()
        entered, release = runner.hold(builds("Candidate"))
        service.process_runner = runner
        forgetful = Forgetful(service)
        waiting = asyncio.create_task(client.run(forgetful, spec(hub, snapshot=artifact["snapshot"])))
        await asyncio.wait_for(entered.wait(), 30)
        release.set()
        result = await asyncio.wait_for(waiting, 30)
        assert forgetful.forgot and result["compilation"]["ok"]
        assert len(service.finished) == 1  # Asking again attached to the same job.
    finally:
        await service.close()


async def test_a_development_check_asks_again_after_a_poll_times_out():
    import httpx

    class Slow:
        def __init__(self, timeouts):
            self.timeouts, self.polls, self.cancelled = timeouts, 0, []

        async def submit(self, spec):
            return {"id": "job-1", "state": "queued"}

        async def wait(self, job_id, timeout):
            self.polls += 1
            if self.polls <= self.timeouts:
                raise httpx.ReadTimeout("timed out")
            return {"id": job_id, "state": "done", "outcome": "completed", "result": {"compilation": {"ok": True}}}

        async def cancel(self, job_id):
            self.cancelled.append(job_id)

    # Two polls unanswered in time: the check keeps its place and its result arrives.
    service = Slow(2)
    result = await client.run(service, {"lane": "interactive", "label": "Check"})
    assert result == {"compilation": {"ok": True}} and service.polls == 3 and service.cancelled == []
    # It asks again for as long as the service keeps an unpolled check.
    from formal_geyser.lean_service.service import CLIENT_SECONDS
    assert client.UNANSWERED_SECONDS == CLIENT_SECONDS


async def test_an_official_check_whose_request_times_out_continues_in_the_service(monkeypatch):
    import httpx

    from formal_geyser.coordination.errors import ValidationContinues

    class Slow:
        def __init__(self, failing):
            self.failing = failing
            self.cancelled = []

        async def submit(self, spec):
            if self.failing == "submit":
                raise httpx.ReadTimeout("timed out")
            return {"id": "job-1", "state": "queued"}

        async def wait(self, job_id, timeout):
            raise httpx.ReadTimeout("timed out")

        async def cancel(self, job_id):
            self.cancelled.append(job_id)
            if self.failing == "cancel":
                raise httpx.ReadTimeout("timed out")

    official = {"lane": "official", "label": "Candidate c-1"}
    with pytest.raises(client.LeanServiceSlow) as slow:
        await client.run(Slow("submit"), official)
    assert isinstance(slow.value, ValidationContinues)
    assert slow.value.details == {"id": None, "state": "unknown", "lane": "official", "label": "Candidate c-1"}
    service = Slow("wait")
    with pytest.raises(client.LeanServiceSlow) as slow:
        await client.run(service, official)
    assert slow.value.details["id"] == "job-1" and slow.value.details["state"] == "queued"
    assert service.cancelled == []  # It goes on in the service.
    # A development check whose service has not answered for UNANSWERED_SECONDS (here at once)
    # reports its timeout, and is cancelled in the service without holding its caller: nobody
    # waits for it any more, and a cancellation that fails is not the caller's error either.
    monkeypatch.setattr(client, "UNANSWERED_SECONDS", 0.0)
    for failing in ("wait", "cancel"):
        service = Slow(failing)
        with pytest.raises(httpx.ReadTimeout):
            await client.run(service, {"lane": "interactive", "label": "Check"})
        await asyncio.sleep(0)
        assert service.cancelled == ["job-1"]
        await asyncio.sleep(0)
        assert not client._UNWAITED


async def test_jobs_survive_a_service_restart(proof_case):
    hub, _, artifact = proof_case
    runner = Gated()
    entered, _ = runner.hold(builds("Candidate"))
    service = await started(hub, runner)
    job = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
    await asyncio.wait_for(entered.wait(), 30)
    held = service.jobs[job["id"]]
    held.run_peak = 9 * GIB  # What its processes held when it was stopped.
    ran = min(held.run_threads, held.sched.processes)
    await service.close()  # Stops the running check; it is queued for the next start.
    restarted = await started(hub)
    try:
        assert restarted.jobs[job["id"]].row["requeues"] == 1
        # It starts over sized, for each process, at what one held, whatever jobs on its modules
        # were sized at. Stopped with the service, it keeps its threads.
        again = restarted.jobs[job["id"]].sched
        assert ran >= 1 and again.held_each == 9 * GIB // ran and again.need(ran)[0] == 9 * GIB // ran * ran
        # A process it takes beyond those it had counts at its ordinary size, not at what one held.
        assert again.held_processes == ran
        assert again.need(again.processes)[0] >= again.need(ran)[0]
        assert again.narrowed == 0
        done = await restarted.wait(job["id"], 30)
        assert done["state"] == "done" and done["result"]["compilation"]["ok"]
    finally:
        await restarted.close()


async def test_a_run_stopped_early_does_not_spread_an_earlier_runs_size_over_its_threads(proof_case):
    hub, _, artifact = proof_case
    runner = Gated()
    entered, _ = runner.hold(builds("Candidate"))
    service = await started(hub, runner)
    job = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
    await asyncio.wait_for(entered.wait(), 30)
    held = service.jobs[job["id"]]
    ran = min(held.run_threads, held.sched.processes)
    assert ran == 2
    # An earlier run had one process, which held 8 GiB; this one has two and is stopped with the
    # service while it holds little.
    held.sched.held_each, held.sched.held_processes = 8 * GIB, 1
    held.run_peak = GIB
    await service.close()
    restarted = await started(hub)
    try:
        again = restarted.jobs[job["id"]].sched
        assert (again.held_each, again.held_processes) == (8 * GIB, 1)
        assert again.need(2)[0] == 8 * GIB + again.memory  # Not 16 GiB.
        done = await restarted.wait(job["id"], 30)
        assert done["state"] == "done"
    finally:
        await restarted.close()


async def test_an_integrator_job_takes_at_most_a_few_threads(proof_case, tmp_path):
    hub, _, _ = proof_case
    service = await started(hub)
    try:
        batch = executor.JobSpec.model_validate(spec(hub, lane="integrator", owner="integrator", directory=workspace(tmp_path),
                                                     modules=[f"M{n}" for n in range(8)], replay=False))
        sized = service._sched("batch", batch, None, 0.0)
        assert (sized.threads, sized.min_threads) == (6, 2)  # Of the 8 threads; it mostly restores the cache.
    finally:
        await service.close()
    assert LeanServiceConfig().integrator_threads == 6
    for configured, expected in ((3, (3, 2)), (16, (8, 2))):  # Never more than the service's threads.
        wide = await started(hub, config=LeanServiceConfig(integrator_threads=configured))
        try:
            batch = executor.JobSpec.model_validate(spec(hub, lane="integrator", owner="integrator", directory=workspace(tmp_path),
                                                         modules=[f"M{n}" for n in range(8)], replay=False))
            sized = wide._sched("batch", batch, None, 0.0)
            assert (sized.threads, sized.min_threads) == expected
        finally:
            await wide.close()


async def test_the_large_size_and_a_lone_validations_threads_follow_the_settings(proof_case):
    hub, _, _ = proof_case
    assert (LeanServiceConfig().large_memory_gib, LeanServiceConfig().validation_idle_threads) == (None, None)
    for config, large, idle in (
            (LeanServiceConfig(service_memory_gib=120), 24 * GIB, 0),  # A fifth of what the service may hold.
            (LeanServiceConfig(service_memory_gib=30), 6 * GIB, 0),  # A fifth of 30 GiB.
            (LeanServiceConfig(service_memory_gib=120, large_memory_gib=10, validation_idle_threads=12), 10 * GIB, 12),
            (LeanServiceConfig(service_memory_gib=120, large_memory_gib=0), 0, 0)):  # No job is large.
        service = await started(hub, config=config)
        try:
            assert (service.policy.large_memory, service.policy.validation_idle_threads) == (large, idle)
        finally:
            await service.close()


async def test_a_validation_takes_at_most_a_few_threads(proof_case):
    # Lake restores nearly all of a validation's modules from its cache: its build gets
    # validation_threads, not a thread for each module, and may start with one.
    hub, _, artifact = proof_case
    service = await started(hub)
    try:
        official = executor.JobSpec.model_validate(spec(hub, snapshot=artifact["snapshot"],
                                                        modules=[f"M{n}" for n in range(8)]))
        sized = service._sched("validation", official, None, 0.0)
        assert (sized.threads, sized.min_threads) == (4, 1)
        estimated = service._sched("validation", official, {"processes": 8, "memory": GIB, "committed": GIB,
                                                            "seconds": 60.0}, 0.0)
        assert estimated.threads == 4
    finally:
        await service.close()
    narrow = await started(hub, config=LeanServiceConfig(validation_threads=2))
    try:
        official = executor.JobSpec.model_validate(spec(hub, snapshot=artifact["snapshot"],
                                                        modules=[f"M{n}" for n in range(8)]))
        assert narrow._sched("validation", official, None, 0.0).threads == 2
    finally:
        await narrow.close()


async def test_builds_past_the_build_slot_limit_wait_for_a_slot(proof_case):
    hub, _, artifact = proof_case
    assert LeanServiceConfig().build_slots == 8
    runner, started_builds = Gated(), []
    # Every build of Candidate is counted when it reaches Lake; the first is held there.
    entered, release = runner.hold(lambda argv: builds("Candidate")(argv) and not started_builds.append(argv))
    service = await started(hub, runner, config=LeanServiceConfig(build_slots=1))
    try:
        first = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
        await asyncio.wait_for(entered.wait(), 30)
        second = await service.submit(spec(hub, snapshot=artifact["snapshot"], owner="w2", inspections=[
            {"module": "Candidate", "declaration": "Candidate.target", "statement": "Baseline.target"}]))
        assert second["id"] != first["id"]
        await asyncio.sleep(0.5)
        assert service.jobs[second["id"]].sched.state == "running"  # Started, and waiting for the slot.
        assert len(started_builds) == 1
        release.set()
        results = [(await service.wait(job["id"], 30))["result"] for job in (first, second)]
        assert all(result["compilation"]["ok"] for result in results)
        assert [Path(result["compilation"]["workspace"]).name for result in results] == ["0", "0"]
        assert results[1]["compilation"]["timings"]["slot"] >= 0.4
    finally:
        await service.close()


def test_a_build_needs_the_cores_it_used_over_the_window_plus_one():
    window = service_module.RELEASE_WINDOW_SECONDS
    assert service_module.threads_in_use([(0.0, 0.0)], 4) is None
    assert service_module.threads_in_use([(0.0, 0.0), (window - 1, 50.0)], 4) is None  # Not a window yet.
    assert service_module.threads_in_use([(0.0, 0.0), (window, 1.2 * window)], 31) == 3
    assert service_module.threads_in_use([(0.0, 0.0), (window, 0.0)], 31) == 1
    assert service_module.threads_in_use([(0.0, 0.0), (window, 8.0 * window)], 4) == 4  # Never more than it holds.


async def test_a_validation_build_gives_back_the_threads_it_does_not_use(proof_case, monkeypatch):
    hub, _, artifact = proof_case
    service = await started(hub)
    try:
        official = executor.JobSpec.model_validate(spec(hub, snapshot=artifact["snapshot"]))
        clock, woken = [1000.0], []
        monkeypatch.setattr(service_module.time, "monotonic", lambda: clock[0])
        monkeypatch.setattr(service, "wake", lambda: woken.append(True))

        class Group:
            peak_private_memory = 0
            cpu = 0.0

            def usage(self):
                return Usage(self.cpu, 0, 0, 0, 1)

        def running(lane="official"):
            sched = service._sched("job", official, None, 0.0)
            sched.lane, sched.state, sched.shape, sched.assigned = lane, "running", "build", 4
            job = service_module.ServiceJob({"id": "job-" + lane}, official, sched)
            job.group = Group()
            return job

        job, check = running(), running("interactive")
        for _ in range(130):  # One core for 130 seconds, sampled every second.
            for each in (job, check):
                each.group.cpu += 1.0
                await LeanService._sample_job(each)
                service._release_idle_threads(each)
            clock[0] += 1.0
            if clock[0] < 1000.0 + service_module.RELEASE_WINDOW_SECONDS:
                assert job.sched.assigned == 4  # Not before a whole window.
        assert job.sched.assigned == 2 and woken
        assert check.sched.assigned == 4  # A development check keeps its own.
        assert len(job.cpu_samples) <= service_module.RELEASE_WINDOW_SECONDS + 2
        # A new run counts from zero; a frozen job's samples say nothing of what it uses.
        job.group.cpu = 0.0
        await LeanService._sample_job(job)
        assert len(job.cpu_samples) == 1
        job.sched.state = "suspended"
        job.group.suspend = lambda: None
        await LeanService._sample_job(job)
        assert not job.cpu_samples
    finally:
        await service.close()


async def test_an_integrator_job_runs_while_the_checks_already_running_go_on(proof_case, tmp_path):
    hub, _, artifact = proof_case
    runner = Gated()
    build_entered, build_release = runner.hold(builds("Candidate"))
    inspect_entered, inspect_release = runner.hold(inspects("Other"))
    seen = {}

    def integrator_build(argv):
        if "build" in argv and "+Integrated:olean" in argv:
            seen.update({job.row["label"]: job.sched.state for job in service.jobs.values()})
        return False

    runner.hold(integrator_build)
    service = await started(hub, runner)
    try:
        official = await service.submit(spec(hub, snapshot=artifact["snapshot"], label="official"))
        check = await service.submit(spec(hub, lane="interactive", directory=workspace(tmp_path), modules=["Other"],
                                          inspections=[{"module": "Other", "declaration": "Other.value"}],
                                          label="check"))
        await asyncio.wait_for(build_entered.wait(), 30)
        await asyncio.wait_for(inspect_entered.wait(), 30)
        batch = await service.submit(spec(hub, lane="integrator", owner="integrator", label="batch",
                                          directory=workspace(tmp_path, "batch", {"Integrated.lean": "-- all\n"}),
                                          modules=["Integrated"], replay=False))
        done = await service.wait(batch["id"], 30)
        assert done["result"]["compilation"]["ok"]
        assert seen == {"official": "running", "check": "running", "batch": "running"}
        build_release.set()
        inspect_release.set()
        assert (await service.wait(check["id"], 30))["result"]["inspections"][0]["ok"]
        assert (await service.wait(official["id"], 30))["result"]["compilation"]["ok"]
        rows = {row["label"]: row for row in [service.store.get(item["id"]) for item in (official, check)]}
        assert rows["official"]["requeues"] == 0 and rows["check"]["suspensions"] == 0
    finally:
        build_release.set()
        inspect_release.set()
        await service.close()


class Measured(FakeRunner):
    """Its build also runs a real process that holds 96 MiB, inside the job's cgroup."""

    async def run(self, argv, **kwargs):
        if "build" in argv:
            code = "import time; block = bytearray(96 * 2**20)\nfor i in range(0, len(block), 4096): block[i] = 1\ntime.sleep(2.5)"
            await ProcessRunner().run([sys.executable, "-c", code], cwd=kwargs["cwd"], group=kwargs.get("group"),
                                      register=False)
        return await super().run(argv, **kwargs)


async def test_each_job_is_measured_and_sizes_the_next_similar_one(proof_case):
    hub, _, artifact = proof_case
    service = await started(hub, Measured())
    try:
        job = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
        await service.wait(job["id"], 60)
        row = service.store.get(job["id"])
        assert row["peak_committed_memory"] >= 90 * 2**20 and row["peak_private_memory"] >= 90 * 2**20
        assert row["cpu_seconds"] > 0 and row["run_seconds"] >= 2 and row["queue_seconds"] is not None
        estimate = service.store.estimate(row["estimate_key"])
        # Kept per Lean process: the job ran up to two at once.
        assert estimate is not None and estimate["memory"] * estimate["processes"] >= 90 * 2**20
        # The lane's last job sizes nothing else: a job nothing like has run yet takes the defaults.
        assert service.store.estimate("lane:official") is None
        # A lower peak, as of a check Lake answered from its cache, lowers it a tenth at a time.
        service.store.record_estimate(row["estimate_key"], memory=2**20, committed=2**20,
                                      processes=estimate["processes"], seconds=estimate["seconds"])
        assert service.store.estimate(row["estimate_key"])["memory"] == int(estimate["memory"] * 0.9)
        tiny = service._sched("tiny", executor.JobSpec.model_validate(spec(hub, snapshot=artifact["snapshot"])),
                              {**estimate, "memory": 2**20, "committed": 2**20}, 0.0)
        assert (tiny.memory, tiny.commit) == (GIB, 5 * GIB // 4)  # The least a Lean process is assumed to take.
        telemetry = await service.telemetry(1)
        assert telemetry["lanes"]["official"]["jobs"] == 1
        sized = service._sched("next", executor.JobSpec.model_validate(spec(hub, snapshot=artifact["snapshot"])),
                               estimate, 0.0)
        assert sized.memory >= estimate["memory"] and sized.seconds == pytest.approx(estimate["seconds"])
    finally:
        await service.close()


async def test_suspended_work_holding_the_memory_is_stopped_and_queued_again_once_nothing_runs(proof_case):
    hub, _, artifact = proof_case
    runner, memory = Gated(), [64 * GIB]
    entered, release = runner.hold(builds("Candidate"))
    service = LeanService(hub.root, LeanServiceConfig(), runner=runner, threads=8,
                          measure=lambda: (memory[0], 2 * memory[0]))
    await service.start()
    try:
        submitted = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
        await asyncio.wait_for(entered.wait(), 30)
        job = service.jobs[submitted["id"]]
        await service._suspend(job, "memory_critical")
        job.run_peak, ran = 7 * GIB, job.run_threads
        memory[0] = 2 * GIB  # Below the low watermark, with nothing running.
        job.sched.suspended_at -= 60  # Past its cooldown.
        for _ in range(100):
            if job.sched.requeues:
                break
            await asyncio.sleep(0.1)
        assert (job.sched.state, job.sched.requeues, service.store.get(job.id)["state"]) == ("queued", 1, "queued")
        # Started over, it is sized for each process at what one held and takes at most half the
        # threads it had; its row keeps both.
        row = service.store.get(job.id)
        assert ran == 2 and job.sched.held_each == 7 * GIB // 2 == row["held_each"]
        assert job.sched.held_processes == 2 == row["held_processes"]
        assert job.sched.narrowed == 1 == row["thread_limit"]
        release.set()
        memory[0] = 64 * GIB
        result = await service.wait(job.id, 60)
        assert result["state"] == "done" and result["requeues"] == 1
        assert job.run_threads == 1  # It ran again with one.
    finally:
        await service.close()


async def test_a_job_stopped_for_want_of_memory_keeps_its_size_and_its_threads_over_a_restart(proof_case):
    hub, _, artifact = proof_case
    runner, memory = Gated(), [64 * GIB]
    entered, _ = runner.hold(builds("Candidate"))
    service = LeanService(hub.root, LeanServiceConfig(), runner=runner, threads=8,
                          measure=lambda: (memory[0], 2 * memory[0]))
    await service.start()
    try:
        submitted = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
        await asyncio.wait_for(entered.wait(), 30)
        job = service.jobs[submitted["id"]]
        await service._suspend(job, "memory_critical")
        job.run_peak = 7 * GIB
        memory[0] = 2 * GIB
        job.sched.suspended_at -= 60
        for _ in range(100):
            if job.sched.requeues:
                break
            await asyncio.sleep(0.1)
        assert job.sched.requeues == 1
    finally:
        await service.close()  # Queued, and nothing starts below the low watermark: it stays queued.
    restarted = await started(hub)
    try:
        again = restarted.jobs[submitted["id"]]
        assert (again.sched.held_each, again.sched.narrowed, again.row["requeues"]) == (7 * GIB // 2, 1, 1)
        assert again.sched.held_processes == 2
        done = await restarted.wait(again.id, 60)
        assert done["state"] == "done" and again.run_threads == 1
    finally:
        await restarted.close()


async def test_a_job_that_ends_while_it_is_measured_is_left_to_its_release():
    class Group:
        peak_private_memory = 7

        def __init__(self, job=None, error=None):
            self.job, self.error = job, error

        def usage(self):
            if self.job is not None:
                self.job.group = None  # The job ends meanwhile: its release takes the group.
            if self.error is not None:
                raise self.error
            return Usage(1.0, 10, 12, 12, 1)

    def running(group_of):
        job = SimpleNamespace(sched=SimpleNamespace(state="running", observed_memory=0, observed_commit=0),
                              borrowed=[], peak_committed=0, peak_observed=0, peak_borrowed=0,
                              peak_borrowed_commit=0, row={}, cpu_samples=collections.deque())
        job.group = group_of(job)
        return job

    for error in (None, FileNotFoundError(2, "No such cgroup")):
        ended = running(lambda job: Group(job, error))
        await LeanService._sample_job(ended)
        assert ended.row == {} and ended.sched.observed_memory == 0
    measured = running(lambda job: Group())
    await LeanService._sample_job(measured)
    assert (measured.sched.observed_memory, measured.sched.observed_commit, measured.peak_committed,
            measured.row["peak_private_memory"]) == (10, 12, 12, 7)


async def test_a_job_that_ends_before_or_while_the_plan_freezes_or_thaws_it_stays_as_it_ended():
    # A plan is carried out one action at a time, and a job can end in between.
    class Group:
        def __init__(self, job=None, error=None):
            self.job, self.error, self.calls = job, error, []

        def signal(self, action):
            self.calls.append(action)
            if self.job is not None:
                self.job.group = None  # The job ends meanwhile: its release takes the group.
            if self.error is not None:
                raise self.error

        def suspend(self):
            self.signal("suspend")

        def resume(self):
            self.signal("resume")

    updates = []

    async def write(job, *names):
        updates.append({name: job.row[name] for name in names})

    service = SimpleNamespace(_signal=LeanService._signal, clock=lambda: 100.0, _write=write)

    def job(state, group_of=lambda job: None):
        job = SimpleNamespace(id="job", sched=SimpleNamespace(state=state, suspended_at=None, suspended_for=None),
                              row={"state": state, "suspensions": 0}, borrowed=[], runnable=asyncio.Event(),
                              suspended_since=None, paused_total=lambda now: 5.0)
        job.group = group_of(job)
        return job

    for group_of in (lambda job: None, lambda job: Group(job), lambda job: Group(job, FileNotFoundError(2, "gone"))):
        running, suspended = job("running", group_of), job("suspended", group_of)
        await LeanService._suspend(service, running, "memory")
        await LeanService._resume(service, suspended)
        assert (running.sched.state, suspended.sched.state, running.row["state"]) == ("running", "suspended", "running")
    assert updates == []
    frozen = job("running", lambda job: Group())
    await LeanService._suspend(service, frozen, "memory")
    assert frozen.group.calls == ["suspend"] and frozen.sched.state == "suspended" and not frozen.runnable.is_set()
    await LeanService._resume(service, frozen)
    assert frozen.group.calls == ["suspend", "resume"] and frozen.sched.state == "running" and frozen.runnable.is_set()
    assert updates == [{"state": "suspended", "suspensions": 1}, {"state": "running", "suspended_seconds": 5.0}]


async def test_a_freeze_that_fails_is_undone_and_the_job_runs_on():
    # A freeze that raises must not leave the job running with `runnable` cleared: its next process
    # would wait for a resume that the plan, seeing it running, never gives.
    class Group:
        def __init__(self, fail=()):
            self.fail, self.calls, self.frozen = set(fail), [], False

        def suspend(self):
            self.calls.append("suspend")
            if "suspend" in self.fail:
                raise OSError(28, "No space left on device")
            self.frozen = True

        def resume(self):
            self.calls.append("resume")
            if "resume" in self.fail:
                raise OSError(28, "No space left on device")
            self.frozen = False

    updates, requeued = [], []

    async def write(job, *names):
        updates.append({name: job.row[name] for name in names})

    async def requeue(job, reason):
        requeued.append(job.id)

    service = SimpleNamespace(_signal=LeanService._signal, clock=lambda: 100.0, _write=write, _requeue=requeue)
    service._undo_freeze = functools.partial(LeanService._undo_freeze, service)

    def job(group, borrowed=()):
        return SimpleNamespace(id="job", group=group, borrowed=list(borrowed), runnable=asyncio.Event(),
                               sched=SimpleNamespace(state="running", suspended_at=None, suspended_for=None),
                               row={"state": "running", "suspensions": 0}, suspended_since=None)

    # The job's own cgroup cannot be frozen.
    failed = job(Group(fail={"suspend"}))
    with pytest.raises(OSError):
        await LeanService._suspend(service, failed, "memory")
    assert failed.group.calls == ["suspend", "resume"]
    # Part of the job froze: its cgroup did, a session it borrows did not. Both are thawed.
    session = Group(fail={"suspend"})
    partly = job(Group(), [session])
    with pytest.raises(OSError):
        await LeanService._suspend(service, partly, "memory")
    assert partly.group.calls == ["suspend", "resume"] and not partly.group.frozen
    assert session.calls == ["suspend", "resume"]
    for each in (failed, partly):
        assert each.sched.state == each.row["state"] == "running" and each.runnable.is_set()
        await asyncio.wait_for(each.runnable.wait(), 1)  # Its next process starts.
    assert updates == [] and requeued == []
    # What cannot be thawed either may stay frozen: the run is stopped and the job queued again.
    stuck = job(Group(fail={"suspend", "resume"}))
    with pytest.raises(OSError):
        await LeanService._suspend(service, stuck, "memory")
    assert stuck.runnable.is_set() and requeued == ["job"] and updates == []


async def test_a_job_without_its_cgroup_ends_unavailable_instead_of_waiting(proof_case, monkeypatch):
    hub, _, artifact = proof_case

    def unavailable(**limits):
        raise cgroups.Unavailable("The user's systemd manager is unreachable")

    monkeypatch.setattr(service_module, "JobGroup", unavailable)
    service = await started(hub)
    try:
        job = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
        done = await service.wait(job["id"], 30)
        assert done["state"] == "done" and done["outcome"] == "failed"
        assert "unreachable" in done["result"]["error"]["message"]
    finally:
        await service.close()


def stuck_groups():
    """Job cgroups whose removal fails while `state.stuck` holds, as when a process in one cannot be ended."""
    state = SimpleNamespace(stuck=True)

    class Group:
        peak_private_memory = 0

        def __init__(self, **limits):
            self.suspended = False

        def usage(self):
            return Usage(0.0, 0, 0, 0, 0)

        def oom_kills(self):
            return 0

        def largest_process(self):
            return 0

        def suspend(self):
            self.suspended = True

        def resume(self):
            self.suspended = False

        def terminate(self):
            pass

        def close(self):
            if state.stuck:
                raise OSError(errno.EBUSY, "Device or resource busy")

    return state, Group


async def test_a_job_whose_cgroup_cannot_be_removed_keeps_its_threads_and_does_not_run_twice(proof_case, monkeypatch):
    # Something of the stopped run may still run in its cgroup: the job, queued again, starts only
    # once the cgroup is gone, and meanwhile its threads go to no other work.
    hub, _, artifact = proof_case
    state, group = stuck_groups()
    monkeypatch.setattr(service_module, "JobGroup", group)
    monkeypatch.setattr(service_module, "CLEANUP_SECONDS", 0.05)
    runner = Gated()
    entered, release = runner.hold(builds("Candidate"))
    service = await started(hub, runner)
    try:
        submitted = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
        await asyncio.wait_for(entered.wait(), 30)
        job = service.jobs[submitted["id"]]
        threads = job.sched.assigned
        await service._requeue(job, "memory_exhausted")
        assert job.sched.state == "queued" and service.status()["cleanup"][0]["id"] == job.id
        assert service._machine().threads == 8 - threads
        release.set()
        await asyncio.sleep(0.5)  # Several decisions and removal attempts.
        assert job.sched.state == "queued" and job.sched.started_at is None
        state.stuck = False
        result = await service.wait(job.id, 60)
        assert result["state"] == "done" and result["requeues"] == 1
        assert not service.lingering and service._machine().threads == 8
    finally:
        await service.close()


async def test_a_finished_job_whose_cgroup_cannot_be_removed_keeps_its_result_and_its_threads(proof_case, monkeypatch):
    hub, _, artifact = proof_case
    state, group = stuck_groups()
    monkeypatch.setattr(service_module, "JobGroup", group)
    monkeypatch.setattr(service_module, "CLEANUP_SECONDS", 0.05)
    service = await started(hub)
    try:
        submitted = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
        result = await service.wait(submitted["id"], 60)
        assert result["state"] == "done" and result["outcome"] == "completed"
        item = service.lingering[submitted["id"]]
        assert service._machine().threads == 8 - item.threads and item.scratch.exists()
        state.stuck = False
        for _ in range(100):
            if not service.lingering:
                break
            await asyncio.sleep(0.05)
        assert not service.lingering and not item.scratch.exists() and service._machine().threads == 8
    finally:
        await service.close()


# A full disk fails a job's start at its scratch directory, fails its run, and may keep the
# service's records from being written. No job may stay running with no run or hold its threads,
# and jobs start again once space returns. The next tests fill the disk at each of those places and
# empty it again.


def no_space(path="") -> OSError:
    return OSError(errno.ENOSPC, "No space left on device", str(path))


def counted_groups():
    """Real job cgroups, and the paths of those that exist."""
    live: set[Path] = set()

    class Group(JobGroup):
        def __init__(self, **limits):
            super().__init__(**limits)
            live.add(self.path)

        def close(self):
            super().close()
            live.discard(self.path)

    return live, Group


class FullDisk:
    """A store connection whose writes, but for new jobs, fail while `full` holds, as SQLite's do
    when the disk is full."""

    def __init__(self, db):
        self.db, self.full = db, False

    def execute(self, sql, *args):
        if self.full and not sql.startswith(("SELECT", "INSERT INTO jobs")):
            raise sqlite3.OperationalError("database or disk is full")
        return self.db.execute(sql, *args)

    def __getattr__(self, name):
        return getattr(self.db, name)


class Spaceless(FakeRunner):
    """Its processes fail for want of disk space while `full` holds."""

    full = False

    async def run(self, argv, **kwargs):
        if self.full:
            raise no_space(kwargs.get("cwd", ""))
        return await super().run(argv, **kwargs)


class GatedSpaceless(Gated, Spaceless):
    """Held as Gated, then failing as Spaceless."""


async def until(condition, seconds=10.0):
    for _ in range(int(seconds / 0.05)):
        if condition():
            return
        await asyncio.sleep(0.05)
    assert condition()


async def test_a_job_whose_scratch_directory_cannot_be_made_stays_queued_holding_nothing(proof_case, monkeypatch):
    # It holds no threads and no cgroup, is tried again later while other jobs start, and starts
    # once its directory can be made.
    hub, _, artifact = proof_case
    live, group = counted_groups()
    monkeypatch.setattr(service_module, "JobGroup", group)
    monkeypatch.setattr(service_module, "START_RETRY_SECONDS", 0.05)
    monkeypatch.setattr(service_module, "START_RETRY_MAX_SECONDS", 0.2)
    failing = {"all"}
    mkdir = Path.mkdir

    def full(path, *args, **kwargs):
        if (path.parent.name, path.parent.parent.name) == ("scratch", "lean-service") and (
                "all" in failing or path.name in failing):
            raise no_space(path)
        return mkdir(path, *args, **kwargs)

    monkeypatch.setattr(Path, "mkdir", full)
    service = await started(hub)
    try:
        first = service.jobs[(await service.submit(spec(hub, snapshot=artifact["snapshot"])))["id"]]
        await until(lambda: first.start_failures >= 2)
        assert (first.sched.state, first.sched.assigned, first.task, first.group) == ("queued", 0, None, None)
        assert not live and service.status()["threads_in_use"] == 0
        assert service.store.get(first.id)["state"] == "queued"
        failing.clear()
        failing.add(first.id)  # Only its own directory now: other jobs start meanwhile.
        other = await service.submit(spec(hub, snapshot=artifact["snapshot"], inspections=[
            {"module": "Candidate", "declaration": "Candidate.target", "statement": "Baseline.target"}]))
        assert (await service.wait(other["id"], 30))["result"]["inspections"][0]["ok"]
        failures = first.start_failures
        await until(lambda: first.start_failures > failures)  # Still tried again.
        assert first.sched.state == "queued" and not live
        failing.clear()
        done = await service.wait(first.id, 30)
        assert done["state"] == "done" and done["result"]["compilation"]["ok"] and done["requeues"] == 0
        assert not live and service.store.get(first.id)["state"] == "done"
    finally:
        await service.close()


async def test_a_job_whose_records_cannot_be_written_runs_and_its_records_follow(proof_case):
    # Neither its start nor its end can be written: it runs and ends all the same, holds nothing
    # once it has ended, other jobs start, and its records are written once they can be.
    hub, _, artifact = proof_case
    service = await started(hub)
    disk = service.store._db = FullDisk(service.store._db)
    try:
        disk.full = True
        first = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
        done = await service.wait(first["id"], 30)
        assert done["state"] == "done" and done["result"]["compilation"]["ok"] and done["result"]["definitive"]
        assert service.store.get(first["id"])["state"] == "queued"  # As submitted: nothing since was written.
        assert service.status()["unwritten"] == 1 and service.status()["threads_in_use"] == 0
        second = await service.submit(spec(hub, snapshot=artifact["snapshot"], inspections=[
            {"module": "Candidate", "declaration": "Candidate.target", "statement": "Baseline.target"}]))
        assert (await service.wait(second["id"], 30))["result"]["inspections"][0]["ok"]
        assert service.status()["unwritten"] == 2
        disk.full = False
        await until(lambda: not service._unwritten)
        rows = [service.store.get(item["id"]) for item in (first, second)]
        assert [(row["state"], row["outcome"], row["definitive"]) for row in rows] == [("done", "completed", 1)] * 2
        assert all(row["started_at"] is not None and row["queue_seconds"] is not None for row in rows)
        again = await service.submit(spec(hub, snapshot=artifact["snapshot"], owner="w2"))
        assert again["id"] == first["id"] and again["deduplicated"]  # Its definitive result, as stored.
    finally:
        await service.close()


async def test_a_run_that_fails_for_want_of_disk_space_ends_holding_nothing_and_its_end_is_written_later(
        proof_case, monkeypatch):
    # A running check's processes fail when the disk fills, and its end cannot be written either.
    hub, _, artifact = proof_case
    live, group = counted_groups()
    monkeypatch.setattr(service_module, "JobGroup", group)
    runner = GatedSpaceless()
    entered, release = runner.hold(builds("Candidate"))
    service = await started(hub, runner)
    disk = service.store._db = FullDisk(service.store._db)
    try:
        submitted = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
        await asyncio.wait_for(entered.wait(), 30)
        assert service.store.get(submitted["id"])["state"] == "running"
        runner.full = disk.full = True
        release.set()
        done = await service.wait(submitted["id"], 30)
        assert done["state"] == "done" and not done["result"]["definitive"]
        assert "No space left on device" in json.dumps(done["result"])
        assert service.store.get(submitted["id"])["state"] == "running"  # Its end is not written yet.
        assert not service.jobs and not live and service.status()["threads_in_use"] == 0
        assert not (service.state_dir / "scratch" / submitted["id"]).exists()
        runner.full = disk.full = False
        await until(lambda: service.store.get(submitted["id"])["state"] == "done")
        again = await service.submit(spec(hub, snapshot=artifact["snapshot"]))  # Not reused: unavailable.
        assert again["id"] != submitted["id"]
        result = await service.wait(again["id"], 30)
        assert result["result"]["compilation"]["ok"] and result["result"]["definitive"]
    finally:
        release.set()
        await service.close()


@pytest.mark.parametrize("ending", [RuntimeError("lost"), asyncio.CancelledError()])
async def test_a_job_whose_run_ends_without_ending_it_is_queued_again_not_left_running(proof_case, ending):
    # A safeguard for whatever else ends a run without ending its job: a task cancelled before it
    # began, say, never runs the run's own handling.
    hub, _, artifact = proof_case
    service = await started(hub)
    run, lost = service._run, []

    async def losing(job, threads):
        if not lost:
            lost.append(job.id)
            raise ending
        await run(job, threads)

    service._run = losing
    try:
        submitted = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
        done = await service.wait(submitted["id"], 30)
        assert done["state"] == "done" and done["result"]["compilation"]["ok"] and done["requeues"] == 1
        assert lost == [submitted["id"]] and service.status()["threads_in_use"] == 0
    finally:
        await service.close()


async def test_a_job_whose_run_was_cancelled_twice_while_stopping_ends_cancelled(proof_case):
    # A client's cancel, and its retry, while the run is being stopped: the stop is carried out,
    # and the job ends instead of staying running with no run.
    hub, _, artifact = proof_case
    runner = Gated()
    entered, _ = runner.hold(builds("Candidate"))
    service = await started(hub, runner)
    try:
        submitted = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
        await asyncio.wait_for(entered.wait(), 30)
        job = service.jobs[submitted["id"]]
        release = job.group.close

        def slow_close():
            time.sleep(0.3)  # The release takes a while: the second cancel arrives meanwhile.
            release()

        job.group.close = slow_close
        first = asyncio.create_task(service.cancel(job.id))
        await asyncio.sleep(0.1)
        second = asyncio.create_task(service.cancel(job.id))
        views = await asyncio.wait_for(asyncio.gather(first, second), 30)
        assert [view["outcome"] for view in views] == ["cancelled", "cancelled"]
        assert not service.jobs and service.store.get(job.id)["state"] == "done"
        assert service.status()["threads_in_use"] == 0
    finally:
        await service.close()


async def test_ending_a_job_is_carried_out_even_when_its_caller_is_cancelled_meanwhile():
    steps = []

    async def ending():
        steps.append("began")
        await asyncio.sleep(0.2)
        steps.append("ended")

    async def caller():
        await service_module.carried_out(ending())
        steps.append("after")

    task = asyncio.create_task(caller())
    await asyncio.sleep(0.05)
    task.cancel()
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert steps == ["began", "ended"]


async def test_free_memory_that_cannot_be_measured_is_not_unlimited(proof_case):
    # A reading serves a while when the next ones fail; past that nothing starts until memory is
    # measured again.
    hub, _, artifact = proof_case
    readings, now = [None], [1000.0]
    service = LeanService(hub.root, LeanServiceConfig(), runner=FakeRunner(), threads=8,
                          measure=lambda: readings[0], clock=lambda: now[0])
    await service.start()
    try:
        submitted = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
        await service.schedule()
        assert service.jobs[submitted["id"]].sched.state == "queued"
        assert service.status()["memory_available"] is None
        readings[0] = (64 * GIB, 128 * GIB)
        assert service._machine().memory == 64 * GIB
        readings[0] = None
        now[0] += service_module.MEASUREMENT_SECONDS
        assert service._machine().memory == 64 * GIB
        now[0] += 1
        assert service._machine() is None
        readings[0] = (64 * GIB, 128 * GIB)
        result = await service.wait(submitted["id"], 60)
        assert result["state"] == "done"
    finally:
        await service.close()


async def test_a_development_check_nobody_waits_for_is_abandoned(proof_case, tmp_path, monkeypatch):
    hub, _, _ = proof_case
    monkeypatch.setattr(service_module, "CLIENT_SECONDS", 0.5)
    runner = Gated()
    runner.hold(builds("Other"))
    service = await started(hub, runner)
    try:
        job = await service.submit(spec(hub, lane="interactive", directory=workspace(tmp_path), modules=["Other"]))
        done = await service.wait(job["id"], 10)
        assert done["state"] == "done" and done["outcome"] == "cancelled"
    finally:
        await service.close()


async def test_a_development_check_outlasts_a_client_that_stands_still_for_two_minutes(proof_case, tmp_path):
    # A client's event loop may stop for minutes: a check is abandoned only once its client has
    # asked nothing for CLIENT_SECONDS.
    hub, _, _ = proof_case
    now = [1000.0]
    runner = Gated()
    entered, _ = runner.hold(builds("Other"))
    service = await started(hub, runner, clock=lambda: now[0])
    try:
        submitted = await service.submit(spec(hub, lane="interactive", directory=workspace(tmp_path), modules=["Other"]))
        job = service.jobs[submitted["id"]]
        await asyncio.wait_for(entered.wait(), 30)
        now[0] += 120.0
        await asyncio.sleep(1.5 * service_module.TICK_SECONDS)
        assert not job.abandoned and not job.done.is_set()
        now[0] += service_module.CLIENT_SECONDS  # Its client is gone.
        await asyncio.wait_for(job.done.wait(), 30)
        assert job.abandoned and (await service.wait(submitted["id"], 0))["outcome"] == "cancelled"
    finally:
        await service.close()


class Recording:
    name = "recording"

    def __init__(self):
        self.calls = []

    def wrap(self, argv, *, cwd, env, writable):
        self.calls.append({"argv": list(argv), "cwd": Path(cwd), "env": dict(env), "writable": list(writable)})
        return list(argv), dict(env)


async def test_processes_run_in_the_job_slot_or_scratch_with_their_own_temporary_directory(proof_case, monkeypatch,
                                                                                         tmp_path):
    hub, _, artifact = proof_case
    monkeypatch.setattr(executor, "_VERSIONS", {})
    sandbox = Recording()
    service = await started(hub, sandbox=sandbox)
    try:
        job = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
        await service.wait(job["id"], 30)
        version, build = sandbox.calls[0], next(call for call in sandbox.calls if "build" in call["argv"])
        scratch = service.state_dir / "scratch" / job["id"]
        # A version probe needs no working directory: it does not get the toolchain's to write.
        assert "--version" in version["argv"] and version["cwd"] == scratch
        assert version["env"]["TMPDIR"] == str(scratch / "tmp")
        assert build["cwd"].is_relative_to(Path(hub.blobs.root).parent / "lake" / "workspaces")
        # A development check's own build runs in its worker's directory beside the sessions'.
        work = workspace(tmp_path)
        await client.run(LocalClient(service), spec(hub, lane="interactive", directory=work, modules=["Other"],
                                                    inspections=[{"module": "Other", "declaration": "Other.value"}]))
        private = [call for call in sandbox.calls if "build" in call["argv"]][-1]
        assert private["cwd"].parent == Path(hub.blobs.root).parent / "lake" / "sessions"
        assert private["cwd"] in private["writable"] and Path(private["env"]["LAKE_CACHE_DIR"]) in private["writable"]
        assert Path(build["env"]["LAKE_CACHE_DIR"]) in build["writable"] and scratch in build["writable"]
        assert not scratch.exists()  # Removed with the job.
    finally:
        await service.close()


async def test_a_build_s_output_is_parsed_off_the_event_loop(proof_case, tmp_path, monkeypatch):
    from formal_geyser import tooling

    hub, _, artifact = proof_case
    threads, parse = [], tooling.parse_diagnostics

    def recorded(result):
        threads.append(threading.current_thread())
        return parse(result)

    monkeypatch.setattr(tooling, "parse_diagnostics", recorded)
    service = await started(hub)
    try:
        job = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
        assert (await service.wait(job["id"], 30))["outcome"] == "completed"
        await client.run(LocalClient(service), spec(hub, lane="interactive", directory=workspace(tmp_path), modules=["Other"],
                                                    inspections=[{"module": "Other", "declaration": "Other.value"}]))
        assert len(threads) >= 2 and threading.main_thread() not in threads
    finally:
        await service.close()


@pytest.mark.skipif(CODEX is None, reason="the audited Codex in .tools")
async def test_the_codex_sandbox_lets_a_process_write_only_its_roots():
    # Inside the checkout, like a project, rather than below /tmp, which the sandbox keeps read-only.
    base = Path(__file__).resolve().parents[1] / ".task-based-sandbox-test"
    shutil.rmtree(base, ignore_errors=True)
    work, extra, outside = base / "work", base / "cache", base / "outside"
    for directory in (work, extra, outside):
        directory.mkdir(parents=True)
    tmp = Path("/tmp") / f"lean-sandbox-test-{uuid.uuid4().hex}.txt"
    sandbox = CodexSandbox(str(CODEX), base / "codex-home")
    try:
        results = {}
        for name, target in (("work", work / "a.txt"), ("extra", extra / "b.txt"), ("outside", outside / "c.txt"),
                             ("tmp", tmp)):
            code = f"open(r'{target}', 'w').write('x')"
            command, env = sandbox.wrap([sys.executable, "-c", code], cwd=work,
                                        env={**os.environ, "TMPDIR": str(work)}, writable=[work, extra])
            results[name] = (await ProcessRunner().run(command, cwd=work, env=env, register=False)).returncode
        assert results["work"] == 0 and results["extra"] == 0 and results["outside"] != 0 and results["tmp"] != 0
        assert not (outside / "c.txt").exists() and not tmp.exists()
    finally:
        shutil.rmtree(base, ignore_errors=True)
        tmp.unlink(missing_ok=True)


def test_the_unsandboxed_runner_changes_nothing(tmp_path):
    assert Unsandboxed().wrap(["lean"], cwd=tmp_path, env={"A": "1"}, writable=[]) == (["lean"], {"A": "1"})


@pytest.mark.skipif(os.name != "posix", reason="a POSIX shell")
def test_a_long_command_reads_its_arguments_from_a_file(tmp_path):
    # More arguments than bwrap's 9,000.
    script = tmp_path / "arguments.py"
    script.write_text("import json, sys\nprint(json.dumps(sys.argv[1:]))\n", encoding="utf-8")
    targets = [f"+Library.Module{index}:olean" for index in range(9500)] + ["*", "$HOME"]
    argv = [sys.executable, str(script), "build", *targets]
    command, path = service_module.argument_file_command(argv, tmp_path)
    assert len(command) == 5 and command[3] == sys.executable
    result = subprocess.run(command, capture_output=True, text=True, check=True)
    # Exactly the original arguments, in order, with no pattern or variable expanded.
    assert json.loads(result.stdout) == ["build", *targets]
    path.unlink()
    with pytest.raises(ValueError):
        service_module.argument_file_command([sys.executable, "two words"], tmp_path)


@pytest.mark.skipif(CODEX is None, reason="the audited Codex in .tools")
async def test_the_codex_sandbox_runs_a_command_longer_than_bwrap_accepts():
    base = Path(__file__).resolve().parents[1] / ".task-based-sandbox-arguments"
    shutil.rmtree(base, ignore_errors=True)
    work = base / "work"
    work.mkdir(parents=True)
    sandbox = CodexSandbox(str(CODEX), base / "codex-home")
    try:
        script = work / "count.py"
        script.write_text("import sys\nprint(len(sys.argv) - 1, sys.argv[-1])\n", encoding="utf-8")
        argv = [sys.executable, str(script), *[f"+M{index}:olean" for index in range(9500)]]
        command, _ = service_module.argument_file_command(argv, work)
        wrapped, env = sandbox.wrap(command, cwd=work, env={**os.environ, "TMPDIR": str(work)}, writable=[work])
        result = await ProcessRunner().run(wrapped, cwd=work, env=env, register=False)
        assert result.returncode == 0 and result.stdout.split() == ["9500", "+M9499:olean"]
    finally:
        shutil.rmtree(base, ignore_errors=True)


async def test_the_job_runner_passes_a_long_build_through_an_argument_file(tmp_path):
    seen = {}

    class Capture:
        async def run(self, command, **kwargs):
            seen.update(command=command, arguments=Path(command[-1]).read_text().split(), shape=job.sched.shape)
            return SimpleNamespace(ok=True)

    targets = [f"+M{index}:olean" for index in range(service_module.ARGUMENT_FILE_LIMIT + 1)]
    sandbox = Recording()
    service = SimpleNamespace(sandbox=sandbox, process_runner=Capture(), clock=lambda: 0.0, wake=lambda: None)
    runnable = asyncio.Event()
    runnable.set()
    job = SimpleNamespace(runnable=runnable, sched=SimpleNamespace(shape="single", assigned=1), scratch=tmp_path / "scratch",
                          spec=SimpleNamespace(request=SimpleNamespace(blobs=str(tmp_path / "objects" / "blobs"))),
                          group=None, idle_total=lambda now: 0.0)
    slot = tmp_path / "objects" / "lake" / "workspaces" / "slot"
    await service_module.JobRunner(service, job).run(["/toolchain/bin/lake", "build", *targets], cwd=slot, env={})
    assert len(sandbox.calls[0]["argv"]) == 5 and seen["arguments"] == ["build", *targets]
    # Still scheduled as a build while it runs, and the file goes with the process.
    assert seen["shape"] == "build" and job.sched.shape == "single"
    assert not Path(seen["command"][-1]).exists()


def test_only_turning_the_heartbeat_limit_off_is_refused_where_lean_would_compile():
    sources = {"A.lean": b"import B\n-- set_option maxHeartbeats 0\n/- set_option maxHeartbeats 0 /- nested -/ -/\n"
                         b"set_option maxHeartbeats 800000 in\ntheorem a : True := trivial\n"
                         b"  set_option synthInstance.maxHeartbeats 0 in\ntheorem b : True := trivial\n",
               "B.lean": b"set_option maxHeartbeats 0\n", "C.lean": b"set_option maxHeartbeats 0\n"}
    found = executor.unlimited_heartbeats(sources, ["A"])
    # A finite raise and comments pass; B is compiled with A, C is not.
    assert [(item["fileName"], item["pos"]) for item in found] == [
        ("A.lean", {"line": 6, "column": 2}), ("B.lean", {"line": 1, "column": 0})]


async def test_a_check_that_turns_the_heartbeat_limit_off_is_refused_unrun(proof_case, tmp_path):
    hub, _, _ = proof_case
    runner = FakeRunner()
    service = await started(hub, runner)
    try:
        files = {"Other.lean": "def Other.value : Nat := 1\n",
                 "Slow.lean": "import Other\n\nset_option maxHeartbeats 0 in\ntheorem slow : True := trivial\n"}
        job = await service.submit(spec(hub, lane="interactive", directory=workspace(tmp_path, files=files),
                                        modules=["Slow"]))
        done = await service.wait(job["id"], 30)
        compilation = done["result"]["compilation"]
        assert not compilation["ok"] and compilation["reason"] == executor.UNLIMITED_HEARTBEATS
        [message] = compilation["diagnostics"]["messages"]
        assert (message["severity"], message["fileName"], message["pos"]) == ("error", "Slow.lean", {"line": 3, "column": 0})
        assert not any("build" in argv for argv, _ in runner.calls)  # Lean never ran on it.
        assert done["result"]["definitive"]  # The same input is refused again: a finding, not an outage.
    finally:
        await service.close()


async def test_checks_have_a_time_limit_by_lane_and_the_integrators_job_none(proof_case, tmp_path):
    hub, _, artifact = proof_case
    runner = FakeRunner()
    service = await started(hub, runner)

    async def timeouts(body):
        runner.calls.clear()
        job = await service.submit(body)
        assert (await service.wait(job["id"], 60))["state"] == "done"
        return [kwargs["timeout"] for argv, kwargs in runner.calls if "--version" not in argv]

    try:
        check = await timeouts(spec(hub, lane="interactive", directory=workspace(tmp_path), modules=["Other"],
                                    inspections=[{"module": "Other", "declaration": "Other.value"}]))
        validation = await timeouts(spec(hub, snapshot=artifact["snapshot"]))
        batch = await timeouts(spec(hub, lane="integrator", owner="integrator", label="batch",
                                    directory=workspace(tmp_path, "batch", {"Integrated.lean": "-- all\n"}),
                                    modules=["Integrated"], replay=False))
        # The build and the inspection share the check's 30 minutes, the build and the kernel
        # replay the validation's 60, each starting with what is left; the Integrator has none.
        assert len(check) == 2 and all(30 * 60 - 60 < value <= 30 * 60 for value in check)
        assert len(validation) == 2 and all(60 * 60 - 60 < value <= 60 * 60 for value in validation)
        assert batch and all(value is None for value in batch)
    finally:
        await service.close()


async def test_a_validation_whose_kernel_replay_does_not_end_is_stopped_unavailable(proof_case):
    hub, _, artifact = proof_case

    class EndlessReplay(FakeRunner):
        async def run(self, argv, **kwargs):
            if len(argv) > 2 and Path(argv[2]).name == "KernelReplay.lean":
                await asyncio.sleep(kwargs["timeout"])  # What the process runner does to a process that runs on.
                return ProcessResult(tuple(argv), None, "", "", kwargs["timeout"], timed_out=True)
            return await super().run(argv, **kwargs)

    service = LeanService(hub.root, LeanServiceConfig(validation_minutes=0.02), runner=EndlessReplay(),
                          measure=lambda: (64 * GIB, 128 * GIB), threads=8)
    await service.start()
    try:
        job = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
        done = await service.wait(job["id"], 60)
        compilation = done["result"]["compilation"]
        assert not compilation["ok"] and compilation["kernel_replay"]["process"]["timed_out"]
        assert compilation["reason"].startswith("The check did not end within 0.02 minutes")
        assert done["result"]["definitive"] is False  # Unavailable, not a finding, and not reused.
    finally:
        await service.close()


class Growing(FakeRunner):
    """Its build runs a real process that holds 256 MiB, inside the job's cgroup, until stopped."""

    async def run(self, argv, **kwargs):
        if "build" in argv:
            code = "import time; block = bytearray(256 * 2**20)\nfor i in range(0, len(block), 4096): block[i] = 1\ntime.sleep(60)"
            await ProcessRunner().run([sys.executable, "-c", code], cwd=kwargs["cwd"], group=kwargs.get("group"),
                                      register=False)
        return await super().run(argv, **kwargs)


async def test_a_check_whose_process_holds_more_than_its_memory_limit_ends_unavailable(proof_case):
    hub, _, artifact = proof_case
    service = LeanService(hub.root, LeanServiceConfig(process_memory_gib=0.125), runner=Growing(),
                          measure=lambda: (64 * GIB, 128 * GIB), threads=8)
    await service.start()
    try:
        job = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
        done = await service.wait(job["id"], 50)
        compilation = done["result"]["compilation"]
        assert done["state"] == "done" and done["requeues"] == 0
        assert compilation["process"]["memory_limited"] and compilation["process"]["memory"] > 0.125 * GIB
        assert compilation["reason"].startswith("The check was stopped: one of its Lean processes held")
        assert done["result"]["definitive"] is False  # Unavailable, as one past its time.
        # What every reader of a result takes for granted is there, as the check had found it.
        assert done["result"]["doctor"]["ok"] and isinstance(done["result"]["sources_sha256"], str)
        row = service.store.get(job["id"])
        assert row["outcome"] == "completed" and service.store.estimate(row["estimate_key"]) is None
    finally:
        await service.close()


async def test_a_resident_session_holding_the_large_process_ends_with_the_check(proof_case):
    hub, _, _ = proof_case

    class Group:
        def __init__(self, largest):
            self.largest, self.terminated = largest, False

        def largest_process(self):
            return self.largest

        def terminate(self):
            self.terminated = True

    service = LeanService(hub.root, LeanServiceConfig(process_memory_gib=1), runner=FakeRunner())
    own, session, other = Group(10), Group(2 * GIB), Group(GIB // 2)
    running = asyncio.create_task(asyncio.sleep(60))
    job = SimpleNamespace(id="check", group=own, task=running, memory_limited=None,
                          sched=SimpleNamespace(state="running"), borrowed=[session, other])
    await service._limit_memory(job)
    await asyncio.gather(running, return_exceptions=True)
    assert running.cancelled() and job.memory_limited == 2 * GIB
    assert session.terminated and not other.terminated and not own.terminated
    # Within the limit nothing happens.
    calm = SimpleNamespace(id="calm", group=Group(10), task=asyncio.create_task(asyncio.sleep(60)),
                           memory_limited=None, sched=SimpleNamespace(state="running"), borrowed=[])
    await service._limit_memory(calm)
    assert calm.memory_limited is None and not calm.task.cancelled()
    calm.task.cancel()


async def test_a_check_whose_process_the_kernel_ended_for_memory_ends_unavailable_saying_so(proof_case, monkeypatch):
    hub, _, artifact = proof_case

    class Ended(JobGroup):
        def oom_kills(self):
            return 1

    monkeypatch.setattr(service_module, "JobGroup", Ended)
    service = LeanService(hub.root, LeanServiceConfig(process_memory_gib=12), runner=FakeRunner(),
                          measure=lambda: (64 * GIB, 128 * GIB), threads=8)
    await service.start()
    try:
        job = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
        done = await service.wait(job["id"], 50)
        compilation = done["result"]["compilation"]
        assert done["state"] == "done" and done["requeues"] == 0
        assert compilation["process"]["memory_limited"] and compilation["process"]["ended_by_system"]
        assert compilation["reason"].startswith("The check was stopped: the machine's memory ran out")
        assert done["result"]["definitive"] is False and done["result"]["doctor"]["ok"]
        row = service.store.get(job["id"])
        assert row["outcome"] == "completed" and service.store.estimate(row["estimate_key"]) is None
    finally:
        await service.close()


def test_a_job_and_a_session_are_bounded_by_the_process_limit_for_each_thread():
    limits = service_module.job_memory_limits(LeanServiceConfig(process_memory_gib=12), 1)
    assert limits == {"memory_max": (12 + service_module.JOB_MEMORY_SLACK_GIB) * GIB, "swap_max": 12 * GIB}
    assert service_module.job_memory_limits(LeanServiceConfig(process_memory_gib=12), 4)["swap_max"] == 48 * GIB
    assert service_module.job_memory_limits(LeanServiceConfig(process_memory_gib=0), 4) == {}


async def test_resident_sessions_are_bounded_as_a_one_thread_job(proof_case):
    hub, _, _ = proof_case
    service = LeanService(hub.root, LeanServiceConfig(process_memory_gib=2), runner=FakeRunner())
    assert service.sessions.group_limits == {"memory_max": (2 + service_module.JOB_MEMORY_SLACK_GIB) * GIB,
                                             "swap_max": 2 * GIB}


def test_a_development_check_ended_by_the_system_says_what_to_do():
    request = executor.CheckRequest.model_validate({
        "environment": {}, "blobs": "/b", "directory": "/w", "modules": ["Draft"]})
    result = executor.memory_limited(request, "interactive", 12, 3 * GIB, by_system=True)
    reason = result["compilation"]["reason"]
    assert reason.startswith("The development check was stopped: the machine's memory ran out")
    assert "check again later" in reason and "3.0 GiB" in reason and result["definitive"] is False
    assert result["compilation"]["process"]["error"].startswith("Stopped: the system ended a Lean process")


def test_a_development_check_stopped_for_its_memory_says_what_to_do():
    request = executor.CheckRequest.model_validate({
        "environment": {}, "blobs": "/b", "directory": "/w", "modules": ["Draft"]})
    result = executor.memory_limited(request, "interactive", 12, 13 * GIB)
    reason = result["compilation"]["reason"]
    assert reason.startswith("The development check was stopped: one of its Lean processes held 13.0 GiB")
    assert "naming large intermediate objects" in reason and result["definitive"] is False


async def test_a_development_check_starts_with_what_fits_and_a_rebuild_is_not_kept_to_its_last_threads(proof_case, tmp_path):
    hub, _, artifact = proof_case
    service = await started(hub)
    try:
        # A check of five modules may start with one process; the Integrator's build waits for more.
        files = {f"M{n}.lean": f"def m{n} : Nat := {n}\n" for n in range(5)}
        work = workspace(tmp_path, files=files)
        many = executor.JobSpec.model_validate(spec(hub, lane="interactive", directory=work,
                                                    modules=[f"M{n}" for n in range(5)]))
        check = service._sched("check", many, None, 0.0)
        assert (check.threads, check.min_threads, check.processes) == (5, 1, 5)
        tree = executor.JobSpec.model_validate(spec(hub, lane="integrator", snapshot=artifact["snapshot"]))
        assert service._sched("tree", tree, None, 0.0).min_threads == 2  # A quarter of this service's eight threads.
        # A validation that had to rebuild many modules with the two threads it got is measured for
        # each of the two processes, and may run as many as it has modules to build the next time.
        job = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
        await service.wait(job["id"], 60)
        done = service.finished[job["id"]]
        done.row["peak_private_memory"], done.peak_committed, done.row["threads"] = 6 * GIB, 8 * GIB, 2
        result = {**done.row["result"], "compilation": {**done.row["result"]["compilation"],
                                                        "built_modules": [f"Rebuilt{n}" for n in range(369)]}}
        await service._record(done, result, "completed")
        estimate = service.store.estimate(done.row["estimate_key"])
        assert (estimate["memory"], estimate["committed"], estimate["processes"]) == (3 * GIB, 4 * GIB, 8)
        again = service._sched("again", executor.JobSpec.model_validate(spec(hub, snapshot=artifact["snapshot"])),
                               estimate, 0.0)
        assert again.threads == service.policy.validation_threads and again.min_threads == 1
        assert again.need(1) == (int(3 * GIB * 1.15), int(4 * GIB * 1.15))
        # A committed size recorded from the cgroup's peak, files and all, is taken at half again the memory.
        files_counted = service._sched("files", executor.JobSpec.model_validate(spec(hub, snapshot=artifact["snapshot"])),
                                       {**estimate, "memory": GIB, "committed": 12 * GIB}, 0.0)
        assert files_counted.need(1) == (int(GIB * 1.15), int(int(GIB * 1.15) * 1.5))
    finally:
        await service.close()


async def test_a_check_stopped_at_its_time_limit_sizes_no_later_one(proof_case):
    # A peak held while a session runs to the time limit would size the module's next checks at
    # more than is ever free while anything runs.
    hub, _, artifact = proof_case
    service = await started(hub)
    try:
        job = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
        await service.wait(job["id"], 60)
        done = service.finished[job["id"]]
        key, ended = done.row["estimate_key"], done.row["result"]
        before = service.store.estimate(key)
        done.row["peak_private_memory"], done.peak_committed, done.row["threads"] = 22 * GIB, 23 * GIB, 1
        for stopped in ({**ended, "compilation": {**ended["compilation"], "ok": False, "process": {"timed_out": True}}},
                        {**ended, "compilation": {**ended["compilation"], "ok": False,
                                                  "kernel_replay": {"process": {"timed_out": True}}}},
                        {**ended, "inspections": [{"process": {"timed_out": True}}]}):
            await service._record(done, stopped, "completed")
            assert service.store.estimate(key) == before
        # The same run, ended on its own, sizes the next one.
        await service._record(done, ended, "completed")
        assert service.store.estimate(key)["memory"] == 22 * GIB
    finally:
        await service.close()


def test_a_snapshots_history_is_its_own_and_working_files_share_theirs_by_module(proof_case, tmp_path):
    hub, _, artifact = proof_case
    def key(**kwargs):
        return service_module.estimate_key(executor.JobSpec.model_validate(spec(hub, **kwargs)))
    other = hub.blobs.put_json({"files": []})
    # The same candidate tried again is sized as it measured; another candidate with the same modules is not.
    assert key(snapshot=artifact["snapshot"]) == key(snapshot=artifact["snapshot"], owner="w2", label="again")
    assert key(snapshot=artifact["snapshot"]) != key(snapshot=other)
    assert key(snapshot=artifact["snapshot"]) != key(snapshot=artifact["snapshot"], lane="integrator", replay=False)
    # Development checks of the same modules share their history, whoever asks and wherever the files are.
    first, second = workspace(tmp_path, "first"), workspace(tmp_path, "second")
    assert (key(lane="interactive", directory=first, modules=["Other"])
            == key(lane="interactive", directory=second, modules=["Other"], owner="w2"))
    assert key(lane="interactive", directory=first, modules=["Other"]) != key(lane="interactive", directory=first,
                                                                              modules=["Other", "More"])


async def test_a_jobs_committed_memory_is_its_private_memory_not_the_files_it_read():
    class Group:
        peak_private_memory = 3 * GIB

        def usage(self):
            # Private 3 GiB, of which 1 GiB swapped out; the cgroup's peak, with the files it read, 14 GiB.
            return Usage(1.0, 2 * GIB, 3 * GIB, 14 * GIB, 1)

    job = SimpleNamespace(sched=SimpleNamespace(state="running", observed_memory=0, observed_commit=0),
                          borrowed=[], peak_committed=0, peak_observed=0, peak_borrowed=0,
                          peak_borrowed_commit=0, row={}, cpu_samples=collections.deque(), group=Group())
    await LeanService._sample_job(job)
    assert (job.sched.observed_memory, job.sched.observed_commit, job.peak_committed) == (2 * GIB, 3 * GIB, 3 * GIB)


async def test_the_operator_changes_settings_while_the_service_runs_and_they_outlast_a_restart(proof_case, tmp_path):
    hub, _, artifact = proof_case
    service = await started(hub, config=LeanServiceConfig(integrator_threads=4, validation_threads=2))
    try:
        before = service.settings()
        assert before["integrator_first"] == {"value": False, "configured": False, "source": "config"}
        assert before["compile_permits"] == {"value": False, "configured": False, "source": "config", "running": False}
        assert before["paused_lanes"] == {"value": [], "configured": [], "source": "config"}
        # A queued Integrator job is sized by the settings as they stand.
        await service.set_settings({"paused_lanes": ["integrator"]})
        batch = await service.submit(spec(hub, lane="integrator", owner="integrator", replay=False,
                                          modules=["A", "B", "C"], directory=workspace(tmp_path, "batch")))
        job = service.jobs[batch["id"]]
        assert (job.sched.threads, job.sched.min_threads, job.sched.state) == (4, 2, "queued")
        after = await service.set_settings({"integrator_first": True, "integrator_threads": 8, "integrator_min_threads": 6,
                                            "integrator_spare_threads": 2, "compile_permits": True})
        assert after["integrator_threads"] == {"value": 8, "configured": 4, "source": "operator"}
        # Compile permits wait for a restart: the service says what it runs with until then.
        assert after["compile_permits"] == {"value": True, "configured": False, "source": "operator", "running": False}
        assert service.permits is None and service.config.compile_permits is False
        assert (service.policy.integrator_first, service.policy.integrator_threads, service.policy.integrator_spare_threads,
                service.policy.paused_lanes) == (True, 8, 2, frozenset({"integrator"}))
        assert (job.sched.threads, job.sched.min_threads) == (8, 6)
        assert service.status()["settings"] == after
        # A wrong value changes nothing, and neither does a name that is not the operator's to set.
        for wrong in ({"integrator_threads": 0}, {"integrator_first": "yes"}, {"sessions": 3}, {"paused_lanes": ["nightly"]}):
            with pytest.raises(ValueError):
                await service.set_settings({"per_owner": 5, **wrong})
        with pytest.raises(ValueError):
            await service.set_settings({})
        assert service.policy.per_owner == 2 and service.settings() == after
        # None gives a setting back to project.toml.
        back = await service.set_settings({"integrator_threads": None, "paused_lanes": []})
        assert back["integrator_threads"] == {"value": 4, "configured": 4, "source": "config"}
        assert job.sched.threads == 4 and service.policy.paused_lanes == frozenset()
    finally:
        await service.close()
    again = await started(hub, config=LeanServiceConfig(integrator_threads=4, validation_threads=2))
    try:
        assert again.permits is not None and again.config.compile_permits is True
        assert again.settings()["compile_permits"]["running"] is True
        assert (again.policy.integrator_first, again.config.integrator_min_threads, again.policy.integrator_threads) == (True, 6, 4)
        await again.set_settings({"compile_permits": None})
        assert again.settings()["compile_permits"] == {"value": False, "configured": False, "source": "config", "running": True}
    finally:
        await again.close()


async def test_the_operator_pins_holds_sizes_and_starts_over_one_job(proof_case, tmp_path):
    hub, _, artifact = proof_case
    runner = Gated()
    entered, release = runner.hold(builds("Candidate"))
    service = await started(hub, runner, config=LeanServiceConfig(validation_slots=1, per_owner=1))
    try:
        first = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
        await asyncio.wait_for(entered.wait(), 30)
        waiting = [await service.submit(spec(hub, owner="w1", replay=False, modules=[name], label=name,
                                             directory=workspace(tmp_path, name, {name + ".lean": "-- " + name + "\n"})))
                   for name in ("One", "Two", "Three")]
        ids = [item["id"] for item in waiting]
        order = lambda: [item["id"] for item in service.status()["jobs"] if item["state"] == "queued"]  # noqa: E731
        assert order() == ids
        # Pinned, the third is first of the waiting ones; a second pin goes behind it.
        pinned = await service.pin(ids[2], True)
        assert pinned["pinned"] and pinned["position"] == 1
        await service.pin(ids[1], True)
        assert order() == [ids[2], ids[1], ids[0]]
        await service.pin(ids[2], False)
        assert order() == [ids[1], ids[0], ids[2]]
        # A held job does not start when its turn comes; a job's own thread limit stands in for its class's.
        held = await service.pause(ids[1], True)
        assert held["paused"] and service.jobs[ids[1]].sched.paused
        usual = service.jobs[ids[0]].sched.threads
        sized = await service.set_threads(ids[0], 3)
        assert (sized["most"], sized["thread_cap"], service.jobs[ids[0]].sched.threads) == (3, 3, 3)
        for wrong in (0, "4", True):
            with pytest.raises(ValueError):
                await service.set_threads(ids[0], wrong)
        back = await service.set_threads(ids[0], None)
        assert back["most"] == usual != 3 and "thread_cap" not in back
        with pytest.raises(KeyError):
            await service.pin("0" * 32, True)
        # The running one is frozen, and started over when the operator says so.
        frozen = await service.pause(first["id"], True)
        assert frozen["state"] == "suspended" and service.jobs[first["id"]].sched.suspended_for == "operator"
        await service.schedule()
        assert service.jobs[first["id"]].sched.state == "suspended"  # The scheduler does not resume it.
        await service.pause(first["id"], False)
        await until(lambda: service.jobs[first["id"]].sched.state == "running")
        over = await service.requeue(first["id"])
        assert over["state"] == "queued" and over["requeues"] == 1
        release.set()
        assert (await service.wait(ids[0], 60))["state"] == "done"
        assert (await service.wait(first["id"], 60))["result"]["compilation"]["ok"]
        assert service.jobs[ids[1]].sched.state == "queued"  # Still held.
        await service.pause(ids[1], False)
        assert (await service.wait(ids[1], 60))["state"] == "done"
    finally:
        release.set()
        await service.close()
    # What the operator set for a job that still waits is there after a restart.
    again = await started(hub, runner)
    try:
        assert all(not job.sched.paused for job in again.jobs.values())
    finally:
        await again.close()


async def test_the_services_routes_carry_the_operators_controls(proof_case, tmp_path):
    from fastapi.testclient import TestClient

    from formal_geyser.coordination.local_operator import bearer
    from formal_geyser.lean_service import server

    hub, _, artifact = proof_case
    service = LeanService(hub.root, LeanServiceConfig(), runner=Gated(), measure=lambda: (64 * GIB, 128 * GIB), threads=8)
    with TestClient(server.create_app(service), base_url="http://127.0.0.1:8900") as client:
        headers = bearer(hub.root, "lean-service")
        assert headers
        assert client.get("/v1/settings").status_code == 403
        assert client.get("/v1/settings", headers=headers).json()["integrator_first"]["value"] is False
        changed = client.post("/v1/settings", headers=headers, json={"integrator_first": True, "paused_lanes": ["official"]})
        assert changed.status_code == 200 and changed.json()["integrator_first"]["source"] == "operator"
        refused = client.post("/v1/settings", headers=headers, json={"integrator_threads": 0})
        assert refused.status_code == 422 and "integrator_threads" in refused.json()["error"]
        assert client.post("/v1/settings", headers=headers, json={"sessions": 2}).status_code == 422
        job = client.post("/v1/jobs", headers=headers, json=spec(hub, snapshot=artifact["snapshot"])).json()
        assert job["state"] == "queued"  # Validations are paused.
        assert client.post(f"/v1/jobs/{job['id']}/pin", headers=headers, json={"pinned": True}).json()["pinned"] is True
        assert client.post(f"/v1/jobs/{job['id']}/pause", headers=headers, json={}).json()["paused"] is True
        assert client.post(f"/v1/jobs/{job['id']}/threads", headers=headers, json={"threads": 2}).json()["most"] == 2
        assert client.post(f"/v1/jobs/{job['id']}/pin", headers=headers, json={"pinned": "yes"}).status_code == 422
        assert client.post(f"/v1/jobs/{job['id']}/requeue", headers=headers).json()["state"] == "queued"
        assert client.post("/v1/jobs/" + "0" * 32 + "/pin", headers=headers, json={}).status_code == 404
        listed = [item for item in client.get("/v1/status", headers=headers).json()["jobs"] if item["id"] == job["id"]]
        assert [(item["pinned"], item["paused"], item["most"], item["thread_cap"]) for item in listed] == [(True, True, 2, 2)]
