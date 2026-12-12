"""Resident incremental sessions for development checks, with a stand-in Lean server."""
from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path
from types import SimpleNamespace

from formal_geyser.coordination.models import LeanServiceConfig
from formal_geyser.lean_service import client, executor
from formal_geyser.lean_service.executor import stopped_at
from formal_geyser.lean_service.osjobs import JobGroup
from formal_geyser.lean_service.scheduler import GIB
from formal_geyser.lean_service.service import JobRunner, LeanService
from formal_geyser.lean_service.sessions import SessionPool
from tests.conftest import FakeRunner
from tests.lean_service_helpers import LocalClient
from tests.test_lean_service import spec, workspace

SERVER = Path(__file__).with_name("fake_lean_server.py")


async def started(hub, log: Path, command=None, **config):
    service = LeanService(hub.root, LeanServiceConfig(**config), runner=FakeRunner(),
                          measure=lambda: (64 * GIB, 128 * GIB), threads=8,
                          session_command=command or (lambda lean: [sys.executable, str(SERVER), str(log)]))
    await service.start()
    return service


def events(log: Path) -> list[str]:
    return [json.loads(line)["event"] for line in log.read_text(encoding="utf-8").splitlines()]


async def check(service, hub, work, module="Probe", **kwargs):
    return await client.run(LocalClient(service), spec(hub, lane="interactive", directory=work, modules=[module],
                                                       **kwargs))


async def test_a_session_stays_resident_and_receives_only_changes(proof_case, tmp_path):
    hub, _, _ = proof_case
    log = tmp_path / "server.jsonl"
    work = workspace(tmp_path, files={"Probe.lean": "def probe : Nat := 1\n", "Other.lean": "def other : Nat := 2\n"})
    service = await started(hub, log)
    try:
        first = (await check(service, hub, work))["compilation"]
        assert first["validation_method"] == "lean-server" and first["ok"]
        assert first["session"]["reopened"] == "opened" and not first["session"]["incremental"]
        (work / "Probe.lean").write_text("def probe : Nat := 3\n", encoding="utf-8")
        second = (await check(service, hub, work))["compilation"]
        assert second["session"]["incremental"] and second["ok"]
        (work / "Probe.lean").write_text("def probe : Nat := 3\n-- error: unknown identifier 'x'\n", encoding="utf-8")
        third = (await check(service, hub, work))["compilation"]
        assert not third["ok"] and third["diagnostics"]["errors"] == 1
        [message] = third["diagnostics"]["messages"]
        assert (message["severity"], message["pos"], message["data"]) == ("error", {"line": 2, "column": 0},
                                                                          "unknown identifier 'x'")
        (work / "Probe.lean").write_text("def probe : Nat := 4\n", encoding="utf-8")
        fourth = (await check(service, hub, work))["compilation"]  # Nothing published: the old error is gone.
        assert fourth["ok"] and fourth["diagnostics"]["messages"] == []
        (work / "Probe.lean").write_text("import Other\ndef probe : Nat := other\n", encoding="utf-8")
        assert (await check(service, hub, work))["compilation"]["session"]["reopened"] == "imports changed"
        (work / "Other.lean").write_text("def other : Nat := 5\n", encoding="utf-8")
        assert (await check(service, hub, work))["compilation"]["session"]["reopened"] == "a project dependency changed"
        (work / "Probe.lean").write_text("import Other\ntheorem t : 1 = 2 := sorry\n", encoding="utf-8")
        holed = (await check(service, hub, work))["compilation"]
        assert not holed["ok"] and holed["reason"] == "Lean reported a declaration using sorry"
        assert events(log) == ["initialize", "open", "change", "change", "change", "close", "open", "close", "open",
                               "change"]
        [state] = service.status()["sessions"]
        assert state["checks"] == 7 and not state["busy"]
        assert not (work / ".lake").exists()  # Outputs stay in the session's own directory.
    finally:
        await service.close()
    assert events(log)[-1] == "shutdown"


def sources_of(compilation) -> list[str]:
    root = Path(compilation["workspace"]) / "source"
    return sorted(path.relative_to(root).as_posix() for path in root.rglob("*.lean"))


async def test_checks_no_server_answers_build_in_the_workers_own_directory(proof_case, tmp_path):
    hub, _, _ = proof_case
    log = tmp_path / "server.jsonl"
    work = workspace(tmp_path, files={"Probe.lean": "import Other\ndef probe : Nat := 1\n",
                                      "Other.lean": "def other : Nat := 2\n", "Third.lean": "def third : Nat := 3\n",
                                      "Unrelated.lean": "def unrelated : Nat := 4\n"})
    service = await started(hub, log)
    try:
        sessions = Path(hub.blobs.root).parent / "lake" / "sessions"
        inspected = await check(service, hub, work, inspections=[{"module": "Probe", "declaration": "probe"}])
        compilation = inspected["compilation"]
        assert compilation["validation_method"] == "lake-build" and compilation["private"] and compilation["ok"]
        assert inspected["inspections"][0]["ok"] and "kernel_replay" not in compilation
        # Its own directory, not a build slot, with the module and what it imports and nothing else.
        root = Path(compilation["workspace"])
        assert root.parent == sessions and sources_of(compilation) == ["Other.lean", "Probe.lean"]
        assert {"synchronize", "outputs", "build", "setup_files", "unchanged",
                "release_check"} <= compilation["timings"].keys()
        assert "slot" not in compilation["timings"] and "recover" not in compilation["timings"]
        assert list(root.rglob("*.olean")) and not list(root.rglob("*.setup.json"))
        build, inspect = [(argv, kwargs) for argv, kwargs in service.process_runner.calls
                          if "build" in argv or "--output" in argv]
        assert build[1]["cwd"] == root and inspect[1]["cwd"] == root / ".lake/build/lib/lean"
        assert compilation["built_modules"] == ["Probe"]
        both = await client.run(LocalClient(service), spec(hub, lane="interactive", directory=work,
                                                            modules=["Third", "Probe"]))
        assert both["compilation"]["private"] and Path(both["compilation"]["workspace"]) == root
        assert sources_of(both["compilation"]) == ["Other.lean", "Probe.lean", "Third.lean"]
        assert not log.exists()  # No server was started for them.
        assert not (Path(hub.blobs.root).parent / "lake" / "workspaces").exists()  # And no build slot taken.
        # The directory is kept as a closed session's is, and the worker's session then uses it.
        assert list(service.sessions._kept) == [root.name]
        served = (await check(service, hub, work))["compilation"]
        assert served["validation_method"] == "lean-server" and Path(served["workspace"]) == root
        assert not service.sessions._kept
        # A build beside the worker's live session waits for no new server and leaves the session alive.
        again = await check(service, hub, work, inspections=[{"module": "Probe", "declaration": "probe"}])
        assert again["compilation"]["private"] and Path(again["compilation"]["workspace"]) == root
        assert not service.sessions._kept and [item.key for item in service.sessions.sessions.values()] == [root.name]
        assert (await check(service, hub, work))["compilation"]["session"]["incremental"]
    finally:
        await service.close()
    assert list(sessions.iterdir()) == []


async def test_a_build_that_did_not_end_as_a_build_ends_leaves_no_directory(proof_case, tmp_path):
    hub, _, _ = proof_case
    work = workspace(tmp_path, files={"Probe.lean": "def probe : Nat := 1\n"})
    service = await started(hub, tmp_path / "server.jsonl")
    sessions = Path(hub.blobs.root).parent / "lake" / "sessions"
    try:
        service.process_runner.exit_code = 2  # Neither built nor a source error: Lake itself failed.
        crashed = await check(service, hub, work, inspections=[{"module": "Probe", "declaration": "probe"}])
        assert crashed["compilation"]["private"] and not crashed["compilation"]["ok"]
        assert not service.sessions._kept and list(sessions.iterdir()) == []
        service.process_runner.exit_code = 0
        built = await check(service, hub, work, inspections=[{"module": "Probe", "declaration": "probe"}])
        assert built["compilation"]["ok"] and list(service.sessions._kept) == [Path(built["compilation"]["workspace"]).name]
    finally:
        await service.close()


async def test_a_check_with_replay_or_without_sessions_builds_in_a_slot(proof_case, tmp_path):
    hub, _, _ = proof_case
    work = workspace(tmp_path, files={"Probe.lean": "def probe : Nat := 1\n", "Unrelated.lean": "def u : Nat := 4\n"})
    service = await started(hub, tmp_path / "server.jsonl")
    try:
        replayed = await client.run(LocalClient(service), spec(hub, lane="interactive", directory=work,
                                                                modules=["Probe"], replay=True))
        assert "private" not in replayed["compilation"]
        assert sources_of(replayed["compilation"]) == ["Probe.lean", "Unrelated.lean"]  # The whole directory.
    finally:
        await service.close()
    service = await started(hub, tmp_path / "server.jsonl", sessions=0)
    try:
        inspected = await check(service, hub, work, inspections=[{"module": "Probe", "declaration": "probe"}])
        assert "private" not in inspected["compilation"]
        assert sources_of(inspected["compilation"]) == ["Probe.lean", "Unrelated.lean"]
    finally:
        await service.close()


async def test_a_session_holds_only_the_module_and_what_it_imports(proof_case, tmp_path):
    hub, _, _ = proof_case
    work = workspace(tmp_path, files={"Probe.lean": "import Other\nimport Library.Module\ndef probe : Nat := 1\n",
                                      "Other.lean": "def other : Nat := 2\n",
                                      "Unrelated.lean": "import Library.Other\ndef unrelated : Nat := 3\n"})
    service = await started(hub, tmp_path / "server.jsonl")
    try:
        first = await check(service, hub, work)
        assert sources_of(first["compilation"]) == ["Other.lean", "Probe.lean"]
        # The digest and the library imports are those of what was read.
        closure = executor.prepared_sources(str(hub.blobs.root), None, str(work), None, 100, 10**6, ["Probe"], True)
        assert first["sources_sha256"] == closure[1]["sources_sha256"] and list(closure[0]) == ["Other.lean", "Probe.lean"]
        assert first["library_imports"] == ["Init", "Library.Module"]
        # Another module of the same worker: the directory then holds that one, and the first
        # module's document is still open when it is checked again.
        other = await check(service, hub, work, module="Unrelated")
        assert sources_of(other["compilation"]) == ["Unrelated.lean"]
        assert other["library_imports"] == ["Init", "Library.Other"]
        again = await check(service, hub, work)
        assert again["compilation"]["ok"] and again["compilation"]["session"]["incremental"]
        assert sources_of(again["compilation"]) == ["Other.lean", "Probe.lean"]
    finally:
        await service.close()


async def test_a_check_its_session_cannot_serve_reads_the_whole_directory_for_the_build(proof_case, tmp_path):
    hub, _, _ = proof_case
    work = workspace(tmp_path, files={"Probe.lean": "def probe : Nat := 1\n", "Unrelated.lean": "def u : Nat := 4\n",
                                      "Unlimited.lean": "set_option maxHeartbeats 0\n"})
    service = await started(hub, tmp_path / "unused.jsonl", command=lambda lean: [sys.executable, "-c", "pass"])
    try:
        result = await check(service, hub, work)
        assert result["session_fallback"] and result["compilation"]["ok"] and "private" not in result["compilation"]
        assert sources_of(result["compilation"]) == ["Probe.lean", "Unlimited.lean", "Unrelated.lean"]
        whole = executor.prepared_sources(str(hub.blobs.root), None, str(work), None, 100, 10**6, ["Probe"])
        assert result["sources_sha256"] == whole[1]["sources_sha256"]
        assert not any(job.session_claim for job in service.finished.values())  # It took no place in the pool.
    finally:
        await service.close()


async def test_a_failing_session_is_replaced_by_the_build(proof_case, tmp_path):
    hub, _, _ = proof_case
    work = workspace(tmp_path, files={"Probe.lean": "def probe : Nat := 1\n"})
    service = await started(hub, tmp_path / "unused.jsonl", command=lambda lean: [sys.executable, "-c", "pass"])
    try:
        result = await check(service, hub, work)
        assert result["compilation"]["validation_method"] == "lake-build" and result["compilation"]["ok"]
        assert result["session_fallback"] and service.status()["sessions"] == []
    finally:
        await service.close()


async def test_a_server_that_cannot_start_is_replaced_by_the_build(proof_case, tmp_path):
    hub, _, _ = proof_case
    work = workspace(tmp_path, files={"Probe.lean": "def probe : Nat := 1\n"})
    not_a_program = tmp_path / "lean-server"
    not_a_program.write_text("not a program", encoding="utf-8")
    for command in ([str(tmp_path / "missing-lean")], [str(not_a_program)]):
        service = await started(hub, tmp_path / "unused.jsonl", command=lambda lean, command=command: command)
        try:
            result = await check(service, hub, work)
            assert result["compilation"]["validation_method"] == "lake-build" and result["compilation"]["ok"]
            assert result["session_fallback"].startswith("The Lean server did not start")
            assert service.status()["sessions"] == []
        finally:
            await service.close()


async def test_sessions_can_be_turned_off(proof_case, tmp_path):
    hub, _, _ = proof_case
    log = tmp_path / "server.jsonl"
    service = await started(hub, log, sessions=0)
    try:
        result = await check(service, hub, workspace(tmp_path, files={"Probe.lean": "def probe : Nat := 1\n"}))
        assert result["compilation"]["validation_method"] == "lake-build" and not log.exists()
    finally:
        await service.close()


async def test_idle_sessions_are_closed(proof_case, tmp_path):
    hub, _, _ = proof_case
    log = tmp_path / "server.jsonl"
    service = await started(hub, log)
    try:
        work = workspace(tmp_path, files={"Probe.lean": "def probe : Nat := 1\n"})
        await check(service, hub, work)
        [session] = service.sessions.sessions.values()
        assert session.root.is_dir()
        assert await service.sessions.evict(idle_seconds=0) == 1
        assert service.status()["sessions"] == []  # At once; its server ends in the background.
        await service.sessions.settled()
        assert session.group.pids() == [] and events(log)[-1] == "shutdown"
        # Its directory is kept for its worker's next session, which starts in it.
        assert session.root.is_dir() and list(service.sessions._kept) == [session.key]
        (session.root / "marker").write_text("kept", encoding="utf-8")
        again = (await check(service, hub, work))["compilation"]
        assert Path(again["workspace"]) == session.root and (session.root / "marker").exists()
        assert again["session"]["reopened"] == "opened" and not service.sessions._kept
    finally:
        await service.close()
    assert list(session.root.parent.iterdir()) == []  # Nothing outlives the service.


async def test_kept_directories_are_bounded_by_number_and_time(proof_case, tmp_path):
    hub, _, _ = proof_case
    work = workspace(tmp_path, files={"Probe.lean": "def probe : Nat := 1\n"})
    service = await started(hub, tmp_path / "server.jsonl", sessions=1)
    try:
        roots = [Path((await check(service, hub, work, owner=owner))["compilation"]["workspace"])
                 for owner in ("w1", "w2", "w3")]
        await service.sessions.settled()
        # One session at a time: each new one closed the last, and one closed directory is kept.
        assert [root.is_dir() for root in roots] == [False, True, True]
        assert list(service.sessions._kept) == [roots[1].name] and list(service.sessions.sessions) == [roots[2].name]
        service.sessions.idle_seconds = 0  # Kept past its time.
        await service.sessions._prune()
        assert not service.sessions._kept and sorted(path.name for path in roots[0].parent.iterdir()) == [roots[2].name]
    finally:
        await service.close()


async def test_settled_yields_to_an_already_finished_sessions_cleanup(monkeypatch):
    pool = SessionPool(sandbox=None)
    done = asyncio.get_running_loop().create_future()
    pool._closing["finished"] = done
    done.set_result(None)
    done.add_done_callback(lambda _: pool._closing.pop("finished"))
    gather, calls = asyncio.gather, []

    def bounded_gather(*tasks, **options):
        calls.append(True)
        assert len(calls) <= 2, "settled is spinning before the done callback can run"
        return gather(*tasks, **options)

    monkeypatch.setattr(asyncio, "gather", bounded_gather)
    await pool.settled()
    assert not pool.closing


async def test_what_an_earlier_service_left_is_removed_when_the_first_session_starts(proof_case, tmp_path):
    hub, _, _ = proof_case
    sessions = Path(hub.blobs.root).parent / "lake" / "sessions"
    for name in ("0123456789abcdef0123", ".discarded-0123-abcd"):
        (sessions / name / "source").mkdir(parents=True)
        (sessions / name / "source" / "Old.lean").write_text("def old := 1\n", encoding="utf-8")
    service = await started(hub, tmp_path / "server.jsonl")
    try:
        result = await check(service, hub, workspace(tmp_path, files={"Probe.lean": "def probe : Nat := 1\n"}))
        await service.sessions.settled()
        assert [path.name for path in sessions.iterdir()] == [Path(result["compilation"]["workspace"]).name]
    finally:
        await service.close()


async def test_a_new_session_closes_one_nobody_waits_for_and_the_longest_idle_first(proof_case, tmp_path):
    hub, _, _ = proof_case
    work = workspace(tmp_path, files={"Probe.lean": "def probe : Nat := 1\n"})
    service = await started(hub, tmp_path / "server.jsonl", sessions=3)
    pool = service.sessions
    try:
        names = {owner: Path((await check(service, hub, work, owner=owner))["compilation"]["workspace"]).name
                 for owner in ("w1", "w2", "w3")}
        assert pool.places() == (3, 0)  # Each can be closed for a new one.
        now = pool.sessions[names["w1"]].last_used
        # w1 answered long ago, w2 before w3 and both within the grace; w1's worker has a check waiting.
        pool.sessions[names["w1"]].last_used = now - 10 * pool.grace_seconds
        pool.sessions[names["w2"]].last_used = now - 2
        pool.expected = {("w1", str(work))}
        assert pool.places() == (2, 1)
        assert [item.key for item in pool._closable()[0]] == [names["w2"], names["w3"]]
        pool.expected = set()
        assert [item.key for item in pool._closable()[0]] == [names["w1"], names["w2"], names["w3"]]
        # A check of a fourth worker closes the one that rested; the service names whose are expected.
        await check(service, hub, work, owner="w4")
        assert names["w1"] not in pool.sessions and {names["w2"], names["w3"]} <= set(pool.sessions)
        assert pool.warm("w2", str(work)) and not pool.warm("w1", str(work)) and not pool.warm("w2", "elsewhere")
    finally:
        await service.close()


async def test_the_idle_session_that_holds_the_most_is_closed_for_memory_and_none_that_is_kept(proof_case, tmp_path):
    hub, _, _ = proof_case
    work = workspace(tmp_path, files={"Probe.lean": "def probe : Nat := 1\n"})
    service = await started(hub, tmp_path / "server.jsonl", sessions=3)
    pool = service.sessions
    try:
        names = {owner: Path((await check(service, hub, work, owner=owner))["compilation"]["workspace"]).name
                 for owner in ("w1", "w2", "w3")}
        for owner, held in (("w1", 2), ("w2", 9), ("w3", 5)):
            usage = SimpleNamespace(private_memory=held * GIB)
            pool.sessions[names[owner]].group.usage = lambda usage=usage: usage
        assert not pool.closing
        # Not the least recently used (w1) but the one that holds the most, of those not kept.
        assert await pool.evict(one=True, largest=True, keep={("w2", str(work))}) == 1
        assert sorted(pool.sessions) == sorted([names["w1"], names["w2"]])
        await pool.settled()
        assert not pool.closing
        assert await pool.evict(one=True, largest=True) == 1 and list(pool.sessions) == [names["w1"]]
        # One that serves a check is not idle.
        async with pool.sessions[names["w1"]].lock:
            assert await pool.evict(one=True, largest=True) == 0
    finally:
        await service.close()


async def test_a_session_check_is_charged_one_thread_and_its_sessions_memory(proof_case, tmp_path):
    hub, _, _ = proof_case
    work = workspace(tmp_path, files={"Probe.lean": "def probe : Nat := 1\n"})
    service = await started(hub, tmp_path / "server.jsonl")
    try:
        body = executor.JobSpec.model_validate(spec(hub, lane="interactive", directory=work, modules=["Probe"]))
        new = service._sched("new", body, None, 0.0)
        assert new.session and (new.threads, new.processes, new.memory, new.commit) == (1, 1, GIB, 5 * GIB // 4)
        measured = service._sched("measured", body, {"processes": 1, "memory": 300 * 2**20, "committed": 400 * 2**20,
                                                     "seconds": 12.0}, 0.0)
        assert (measured.threads, measured.memory, measured.commit) == (1, GIB // 2, 3 * GIB // 4)
        large = service._sched("large", body, {"processes": 1, "memory": 2 * GIB, "committed": 3 * GIB,
                                               "seconds": 12.0}, 0.0)
        assert large.memory > 2 * GIB and large.commit > 3 * GIB
        # A check with an inspection is a build of its own processes, sized as before.
        inspected = executor.JobSpec.model_validate(spec(hub, lane="interactive", directory=work, modules=["Probe"],
                                                         inspections=[{"module": "Probe", "declaration": "probe"}]))
        build = service._sched("build", inspected, None, 0.0)
        assert not build.session and build.threads == service.policy.single_threads
        assert service.sessions.threads == service.policy.single_threads  # The server keeps a single process's threads.
        # What its session held sizes the next check of the same modules.
        result = await check(service, hub, work)
        [done] = service.finished.values()
        assert done.session_key == ("w1", str(work)) and not done.session_claim
        done.peak_borrowed, done.peak_borrowed_commit = 700 * 2**20, 900 * 2**20
        await service._record(done, result, "completed")
        estimate = service.store.estimate(done.row["estimate_key"])
        assert (estimate["memory"], estimate["committed"]) == (700 * 2**20, 900 * 2**20)
    finally:
        await service.close()


async def test_a_waiting_check_is_marked_warm_and_its_session_expected(proof_case, tmp_path):
    hub, _, _ = proof_case
    work = workspace(tmp_path, files={"Probe.lean": "def probe : Nat := 1\n"})
    service = await started(hub, tmp_path / "server.jsonl", sessions=2)
    try:
        assert service._session_places() == (2, 0)
        await check(service, hub, work)
        assert service._session_places() == (2, 0)  # One free place, and one idle session to close.
        service._closing = True  # Nothing starts from here on: the jobs below stay queued.
        warm = await service.submit(spec(hub, lane="interactive", directory=work, modules=["Probe"], label="again"))
        cold = await service.submit(spec(hub, lane="interactive", directory=work, modules=["Probe"], owner="w2"))
        assert service._session_places() == (1, 1)  # The live session is kept for its worker's check.
        assert service.jobs[warm["id"]].sched.warm and not service.jobs[cold["id"]].sched.warm
        assert service.sessions.expected == {("w1", str(work))}
        [session] = service.sessions.sessions.values()
        session.last_used -= service.sessions.idle_seconds + 1
        await service._evict_idle_sessions()
        assert service.sessions.warm("w1", str(work))
        # A check that started and has not reached its session takes a place until it does.
        starting = service.jobs[cold["id"]]
        starting.sched.state, starting.session_claim = "running", True
        assert service._session_places() == (0, 1)
        starting.session_claim = False
        assert service._session_places() == (1, 1)
        service._last["memory_available"] = 0
        await service._evict_idle_sessions()
        assert not service.sessions.warm("w1", str(work))  # Pressure takes precedence.
        starting.sched.state = "queued"
        service._closing = False
        for job in (warm, cold):
            await service.cancel(job["id"])
    finally:
        await service.close()


def test_a_suspended_job_suspends_the_session_it_borrows():
    class Job:
        def __init__(self):
            self.borrowed = []
            self.sched = type("Sched", (), {"state": "suspended"})()

    job = Job()
    runner = JobRunner(None, job)  # It needs no service to borrow and give back.
    group = JobGroup()
    try:
        runner.borrow(group)
        assert job.borrowed == [group] and group.suspended
        runner.give_back(group)
        assert job.borrowed == [] and not group.suspended
    finally:
        group.close()


async def test_a_session_check_that_does_not_end_is_stopped_and_not_built_again(proof_case, tmp_path):
    hub, _, _ = proof_case
    work = workspace(tmp_path, files={"Probe.lean": "theorem probe : True := by\n  exact trivial -- never ends\n"})
    log = tmp_path / "server.jsonl"
    service = await started(hub, log, check_minutes=0.02)  # 1.2 seconds.
    try:
        result = await check(service, hub, work)
        compilation = result["compilation"]
        assert not compilation["ok"] and compilation["process"] == {"timed_out": True}
        assert compilation["reason"].startswith("The development check did not end within")
        assert compilation["reason"].endswith(
            "When it was stopped, Lean was still working on line 2 of Probe.lean: `exact trivial -- never ends`.")
        assert compilation["diagnostics"]["messages"] == []
        assert not result["definitive"] and "session_fallback" not in result
        # The session that went on elaborating is closed, and no build repeats the check.
        assert service.status()["sessions"] == [] and "shutdown" in events(log)
        assert not any("build" in argv for argv, _ in service.process_runner.calls)
        (work / "Probe.lean").write_text("def probe : Nat := 1\n", encoding="utf-8")
        assert (await check(service, hub, work))["compilation"]["ok"]  # In a new session.
    finally:
        await service.close()


def test_where_a_stopped_check_was_names_every_range_and_quotes_the_first():
    text = "import A\n\ntheorem one : True := by\n  trivial\ntheorem two : True := by\n  simp\n  trivial\n"
    assert stopped_at("B.lean", text, ((3, 3), (5, 7)), {}) == (
        "When it was stopped, Lean was still working on lines 3, 5–7 of B.lean: `theorem one : True := by`.")
    assert stopped_at("B.lean", text, (), {"errors": 0, "warnings": 2}) == (
        "By then it had reported 0 errors and 2 warnings, which are in the diagnostics.")
    assert stopped_at("B.lean", text, (), {}) == ""


async def test_a_stopped_session_check_reports_what_lean_had_found(proof_case, tmp_path):
    hub, _, _ = proof_case
    work = workspace(tmp_path, files={"Probe.lean": (
        "theorem first : True := by\n  exact trivial -- error: rewrite failed: motive is not type correct\n\n"
        "theorem slow : True := by -- never ends\n  trivial\n")})
    service = await started(hub, tmp_path / "server.jsonl", check_minutes=0.02)
    try:
        result = await check(service, hub, work)
        compilation = result["compilation"]
        assert compilation["process"] == {"timed_out": True} and not result["definitive"]
        [message] = compilation["diagnostics"]["messages"]
        assert (message["severity"], message["pos"]["line"], message["data"]) == (
            "error", 2, "rewrite failed: motive is not type correct")
        assert (compilation["diagnostics"]["errors"], compilation["diagnostics"]["warnings"]) == (1, 0)
        assert compilation["reason"].endswith(
            "When it was stopped, Lean was still working on line 4 of Probe.lean: "
            "`theorem slow : True := by -- never ends`. By then it had reported 1 error and 0 warnings, "
            "which are in the diagnostics.")
    finally:
        await service.close()
