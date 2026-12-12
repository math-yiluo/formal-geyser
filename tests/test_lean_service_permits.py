"""The Lean service with compile permits, and the Integrator's place ahead of other work.

The checks are synthetic (FakeRunner). A build's compiles are real processes that start through
the gate (lean_gate.py) in the job's cgroup, as Lake's would; the compiler they become is a small
script, and no Lean runs.
"""
from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

import pytest

pytest.importorskip("fcntl")  # The gate holds a POSIX lock.

from formal_geyser.coordination.models import LeanServiceConfig  # noqa: E402
from formal_geyser.lean_service import executor  # noqa: E402
from formal_geyser.lean_service import service as service_module  # noqa: E402
from formal_geyser.lean_service.osjobs import Usage  # noqa: E402
from formal_geyser.lean_service.permits import GRANTS, REQUESTS, Held  # noqa: E402
from formal_geyser.lean_service.service import LeanService  # noqa: E402
from formal_geyser.process import ProcessRunner  # noqa: E402
from formal_geyser.registry import file_sha256  # noqa: E402
from tests.conftest import FakeRunner  # noqa: E402
from tests.test_lean_permits import COMPILER  # noqa: E402
from tests.test_lean_service import (  # noqa: E402
    development,
    inspected,
    slot_of,
    spec,
    started,
    until,
    workspace,
)


class Compiling(FakeRunner):
    """Its builds start compiles through the gate, each a process in the job's cgroup that runs
    until the test ends it: `plans` names the modules a build of each target compiles."""

    def __init__(self, root: Path, plans: dict[str, list[str]]):
        super().__init__()
        self.root, self.plans = root / "compiles", plans
        self.root.mkdir()
        self.builds: dict[str, tuple[list[str], dict[str, str]]] = {}

    async def run(self, argv, **kwargs):
        target = next((name for name in self.plans if f"+{name}:olean" in argv), None) if "build" in argv else None
        if target is not None:
            self.builds[target] = (list(argv), dict(kwargs["env"]))
            lean = str(Path(argv[0]).with_name("lean"))  # The stand-in toolchain's.
            await asyncio.gather(*(ProcessRunner().run(
                [lean, "--json", str(self.source(module)), "-o",
                 str(Path(kwargs["cwd"]) / ".lake/build/lib/lean" / (module + ".olean"))],
                cwd=kwargs["cwd"], env=kwargs["env"], group=kwargs.get("group"), register=False)
                for module in self.plans[target]))
        return await super().run(argv, **kwargs)

    def source(self, module: str) -> Path:
        path = self.root / (module + ".lean")
        path.touch()
        return path

    def started(self, module: str) -> dict | None:
        try:
            return json.loads((self.root / (module + ".lean.started")).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None

    def running(self) -> list[str]:
        return sorted(path.name[:-len(".lean.started")] for path in self.root.glob("*.started")
                      if not (self.root / (path.name[:-len(".started")] + ".end")).exists())

    def end(self, *modules: str) -> None:
        for module in modules:
            (self.root / (module + ".lean.end")).write_text("", encoding="utf-8")

    def end_all(self) -> None:
        self.end(*(module for modules in self.plans.values() for module in modules))


@pytest.fixture
def compiling(proof_case, tmp_path):
    """A project whose registered compiler is the script that stands for it, and a runner whose
    builds compile through the gate."""
    hub, _, artifact = proof_case
    lean = Path(hub.artifacts["environment-1"]["data"]["lean_executable"])
    lean.write_text(f"#!{sys.executable}\n{COMPILER}", encoding="utf-8")
    lean.chmod(0o755)
    hub.artifacts["environment-1"]["data"]["lean_executable_sha256"] = file_sha256(lean)

    def runner(**plans) -> Compiling:
        return Compiling(tmp_path, plans)

    return hub, artifact, runner


async def test_a_build_takes_threads_as_its_compiles_ask_and_gives_them_back_as_they_end(compiling):
    hub, artifact, make = compiling
    runner = make(Candidate=[f"M{n}" for n in range(5)])
    service = await started(hub, runner, config=LeanServiceConfig(
        compile_permits=True, compile_threads=1, validation_threads=2, validation_idle_threads=6))
    try:
        submitted = await service.submit(spec(hub, snapshot=artifact["snapshot"]))
        job = service.jobs[submitted["id"]]
        # Its two threads, and the idle ones nothing else waits for: all five compile at once.
        await until(lambda: len(runner.running()) == 5, 30)
        await until(lambda: [(item["threads"], item.get("held"), item.get("waiting"))
                             for item in service.status()["jobs"]] == [(5, 5, 0)])
        assert all(runner.started(f"M{n}")["threads"] == "1" for n in range(5)) and job.sched.assigned == 5
        status = service.status()
        assert status["compile_permits"] and not status["integrator_has_machine"]
        # Lake was started from the stand-in toolchain, as wide as the job may ever get, and told
        # where its compiles ask: in the job's scratch, and where only the service writes.
        argv, environment = runner.builds["Candidate"]
        registered = Path(hub.artifacts["environment-1"]["data"]["lean_executable"]).with_name("lake")
        assert Path(argv[0]).is_relative_to(service.state_dir / "permits" / "toolchains")
        assert Path(argv[0]).read_bytes() == registered.read_bytes() and Path(argv[0]) != registered
        assert environment["LEAN_NUM_THREADS"] == "6"
        assert Path(environment[REQUESTS]) == job.scratch / "permits"
        assert Path(environment[GRANTS]) == service.state_dir / "permits" / "jobs" / job.id
        # What ends is given back at the next decision.
        runner.end("M0", "M1", "M2")
        await until(lambda: job.sched.assigned == 2)
        await asyncio.sleep(2.5)  # Long enough for the two that run to be measured.
        runner.end("M3", "M4")
        done = await service.wait(submitted["id"], 60)
        assert done["result"]["compilation"]["ok"] and done["result"]["compilation"]["kernel_replay"]["ok"]
        # The most it held, and what its modules' compiles held, are kept.
        assert service.store.get(submitted["id"])["threads"] == 5
        await service._keep_sizes()
        sizes = service.store.module_sizes()
        assert {"M3", "M4"} <= set(sizes) <= {f"M{n}" for n in range(5)}
        assert all(size > 2**20 and seconds > 0 for size, seconds in sizes.values())
    finally:
        runner.end_all()
        await service.close()
    # A service that starts again sizes each compile by them.
    again = await started(hub, config=LeanServiceConfig(compile_permits=True))
    try:
        assert again.permits.sizes == {module: size for module, (size, _) in sizes.items()}
        assert again.permits.seconds == {module: seconds for module, (_, seconds) in sizes.items()}
    finally:
        await again.close()


async def test_with_integrator_first_other_work_waits_while_the_integrators_compiles_do(compiling, tmp_path):
    hub, artifact, make = compiling
    runner = make(Candidate=["V0", "V1", "V2"], Holder=["H0"], Integrated=[f"I{n}" for n in range(10)])
    service = await started(hub, runner, config=LeanServiceConfig(
        compile_permits=True, compile_threads=1, validation_threads=2, integrator_threads=8, integrator_first=True))

    def integrated():
        return [module for module in runner.running() if module.startswith("I")]
    try:
        official = await service.submit(spec(hub, snapshot=artifact["snapshot"], label="official"))
        # Another validation holds one thread to the end, so the Integrator stays short of its eight.
        holder = await service.submit(spec(hub, owner="w2", replay=False, modules=["Holder"], label="holder",
                                           directory=workspace(tmp_path, "holder", {"Holder.lean": "-- held\n"})))
        # A validation has two threads: the last of its three compiles to ask waits for one.
        await until(lambda: len(runner.running()) == 3 and service.permits.demand()[official["id"]].waiting == 1, 30)
        one, other = [module for module in runner.running() if module.startswith("V")]
        [third] = {"V0", "V1", "V2"} - {one, other}
        batch = await service.submit(spec(
            hub, lane="integrator", owner="integrator", label="batch", replay=False, modules=["Integrated", "More"],
            directory=workspace(tmp_path, "batch", {"Integrated.lean": "-- all\n", "More.lean": "-- more\n"})))
        # The Integrator's build starts at once and takes the five threads that are free.
        await until(lambda: len(runner.running()) == 8, 30)
        assert service.jobs[batch["id"]].sched.assigned == 5
        # Five of its compiles wait: it has the machine, and nothing else starts,
        await until(lambda: service.status()["integrator_has_machine"], 30)
        check = await service.submit(spec(hub, lane="interactive", directory=workspace(tmp_path), modules=["Other"],
                                          inspections=[{"module": "Other", "declaration": "Other.value"}],
                                          label="check"))
        # and a thread the validation gives back goes to it, not to the validation's third compile.
        runner.end(one)
        await until(lambda: len(integrated()) == 6, 30)
        runner.end(other)
        await until(lambda: len(integrated()) == 7, 30)
        await asyncio.sleep(2.5)
        assert runner.started(third) is None and service.jobs[check["id"]].sched.state == "queued"
        assert service.jobs[batch["id"]].sched.assigned == 7 and service.status()["integrator_has_machine"]
        # Once all its compiles have their permits, other work goes on.
        runner.end(*integrated()[:5])
        await until(lambda: runner.started(third) is not None, 30)
        await until(lambda: check["id"] not in service.jobs or service.jobs[check["id"]].sched.state == "running", 30)
        assert not service.status()["integrator_has_machine"]
        runner.end_all()
        assert (await service.wait(batch["id"], 60))["result"]["compilation"]["ok"]
        assert (await service.wait(check["id"], 60))["result"]["inspections"][0]["ok"]
        assert (await service.wait(official["id"], 60))["result"]["compilation"]["ok"]
        assert (await service.wait(holder["id"], 60))["result"]["compilation"]["ok"]
        # The time the validation could run nothing does not count as its own.
        validation = service.finished[official["id"]]
        row = service.store.get(official["id"])
        assert validation.starved > 1.0 and row["requeues"] == 0 and row["suspensions"] == 0
        assert 0 <= row["run_seconds"] <= row["finished_at"] - row["started_at"] - validation.starved + 0.5
    finally:
        runner.end_all()
        await service.close()


async def test_an_integrator_build_at_its_most_threads_holds_nothing_back(compiling, tmp_path):
    hub, artifact, make = compiling
    runner = make(Candidate=["V0"], Integrated=[f"I{n}" for n in range(8)])
    service = await started(hub, runner, config=LeanServiceConfig(
        compile_permits=True, compile_threads=1, integrator_threads=4, integrator_first=True))
    try:
        batch = await service.submit(spec(
            hub, lane="integrator", owner="integrator", label="batch", replay=False, modules=["Integrated", "More"],
            directory=workspace(tmp_path, "batch", {"Integrated.lean": "-- all\n", "More.lean": "-- more\n"})))
        # Four of its eight compiles run, the most it may: the other four wait for those.
        await until(lambda: len(runner.running()) == 4, 30)
        await asyncio.sleep(2.5)  # Long enough for them to have waited.
        assert service.permits.demand()[batch["id"]].overdue == 4 and not service.status()["integrator_has_machine"]
        # Four of the machine's eight threads are free, and a validation starts on them.
        official = await service.submit(spec(hub, snapshot=artifact["snapshot"], label="official"))
        await until(lambda: runner.started("V0") is not None, 30)
        runner.end_all()
        assert (await service.wait(official["id"], 60))["result"]["compilation"]["ok"]
        assert (await service.wait(batch["id"], 60))["result"]["compilation"]["ok"]
    finally:
        runner.end_all()
        await service.close()


async def test_with_spare_threads_a_development_check_runs_while_the_integrator_has_the_machine(compiling, tmp_path):
    hub, artifact, make = compiling
    runner = make(Candidate=["V0", "V1"], Integrated=[f"I{n}" for n in range(12)])
    service = await started(hub, runner, config=LeanServiceConfig(
        compile_permits=True, compile_threads=1, validation_threads=2, integrator_threads=8, integrator_first=True,
        integrator_spare_threads=3))
    try:
        official = await service.submit(spec(hub, snapshot=artifact["snapshot"], label="official"))
        await until(lambda: len(runner.running()) == 2, 30)
        batch = await service.submit(spec(
            hub, lane="integrator", owner="integrator", label="batch", replay=False, modules=["Integrated", "More"],
            directory=workspace(tmp_path, "batch", {"Integrated.lean": "-- all\n", "More.lean": "-- more\n"})))
        # The Integrator's build takes the six threads that are free and has the machine.
        await until(lambda: len(runner.running()) == 8 and service.status()["integrator_has_machine"], 30)
        # Other work holds two of the three spare threads: the thread one of its compiles gives
        # back stays free, although six more of its compiles wait.
        runner.end(next(module for module in runner.running() if module.startswith("I")))
        await until(lambda: service.jobs[batch["id"]].sched.assigned == 5, 30)
        await asyncio.sleep(1.5)
        assert len([module for module in runner.running() if module.startswith("I")]) == 5
        # A development check starts on it, and the Lean process it starts is given its permit.
        check = await service.submit(spec(hub, lane="interactive", directory=workspace(tmp_path), modules=["Other"],
                                          inspections=[{"module": "Other", "declaration": "Other.value"}],
                                          label="check"))
        assert (await service.wait(check["id"], 60))["result"]["inspections"][0]["ok"]
        assert service.status()["integrator_has_machine"]
        assert len([module for module in runner.running() if module.startswith("I")]) == 5
        runner.end_all()
        assert (await service.wait(batch["id"], 60))["result"]["compilation"]["ok"]
        assert (await service.wait(official["id"], 60))["result"]["compilation"]["ok"]
    finally:
        runner.end_all()
        await service.close()


async def test_with_permits_a_job_that_waits_for_a_slot_leaves_its_thread_to_a_build_that_runs(compiling, tmp_path):
    hub, artifact, make = compiling
    runner = make(Candidate=["V0"], Other=["O0", "O1"])
    runner.end("V0")  # A validation's one compile ends as it starts.
    gib = service_module.GIB
    service = LeanService(hub.root, LeanServiceConfig(compile_permits=True, compile_threads=1, build_slots=1),
                          runner=runner, measure=lambda: (64 * gib, 128 * gib), threads=2)
    await service.start()
    slot = await slot_of(service, hub, artifact)
    try:
        slot.take()
        waiting = await service.submit(inspected(hub, artifact, owner="w2"))
        job = service.jobs[waiting["id"]]
        await until(lambda: job.sched.lent, 30)
        # A development check builds two modules in its worker's own directory. Both compile at
        # once on the machine's two threads: as a running job with its one thread, the
        # validation that waits for the slot left the build one.
        check = await service.submit(development(hub, tmp_path, owner="w3"))
        build = service.jobs[check["id"]]
        await until(lambda: runner.running() == ["O0", "O1"] and build.sched.assigned == 2, 30)
        status = service.status()
        entry = next(item for item in status["jobs"] if item["id"] == job.id)
        assert (entry["state"], entry["waits_for"], entry["threads"], entry["held"]) == ("slot", "slot", 0, 0)
        assert status["threads_in_use"] == 2 and job.sched.assigned == 0
        assert service.permits.demand()[job.id].used == 0
        # With the slot it asks for its thread again, and waits while the build's compiles hold both.
        slot.free()
        await until(lambda: job.sched.regains is not None)
        await asyncio.sleep(1.5)  # A decision and more.
        assert (job.sched.lent, job.sched.assigned, build.sched.assigned) == (1, 0, 2)
        # The thread a compile gives back is the validation's: it builds, replays and inspects.
        runner.end("O0")
        done = (await service.wait(job.id, 60))["result"]
        assert done["compilation"]["ok"] and done["compilation"]["kernel_replay"]["ok"] and done["inspections"][0]["ok"]
        assert done["compilation"]["timings"]["slot_threads"] >= 1.0 and runner.running() == ["O1"]
        runner.end("O1")
        assert (await service.wait(check["id"], 60))["result"]["inspections"][0]["ok"]
        # What each held at its most is kept as before.
        assert (service.store.get(check["id"])["threads"], service.store.get(job.id)["threads"]) == (2, 1)
        assert service.store.get(job.id)["requeues"] == 0 and service.store.get(job.id)["suspensions"] == 0
    finally:
        slot.free()
        runner.end_all()
        await service.close()


async def test_what_the_permits_saw_sizes_a_job_and_its_runs(proof_case):
    hub, _, artifact = proof_case
    service = await started(hub)
    try:
        official = executor.JobSpec.model_validate(spec(hub, snapshot=artifact["snapshot"]))
        sched = service._sched("job", official, None, 0.0)
        sched.state, sched.shape, sched.threads, sched.assigned = "running", "build", 8, 8
        job = service_module.ServiceJob({"id": "job", "threads": None}, official, sched)
        gib = service_module.GIB
        # Eight threads held by four compiles of two threads: it ran four processes at once,
        # which is what sizes one of them. At its most threads, the compiles that wait are its own.
        service._held = {"job": Held(used=8, waiting=3, overdue=3, expected=8 * gib, measured=7 * gib, peak=8, processes=4)}
        sched.observed_memory, sched.observed_commit = 17 * gib // 2, 9 * gib
        service._account(job, 8)
        assert (job.run_threads, job.row["threads"], sched.waiting, sched.assigned) == (4, 4, 0, 8)
        # Its compiles hold 7 GiB of the 8 they are sized at, and Lake and the gates the rest of
        # what the job holds: one more GiB is expected, not a quarter of what it holds.
        assert sched.elastic == (8 * gib + 3 * gib // 2, 8 * gib + 2 * gib) and sched.growth() == (gib, gib)
        # Below its most, they wait for threads that other work holds.
        service._held = {"job": Held(used=6, waiting=3, overdue=3, expected=6 * gib, measured=6 * gib, peak=8, processes=4)}
        service._account(job, 8)
        assert sched.waiting == 3
        # Processes the service started itself are not measured one by one.
        service._held = {"job": Held(used=1, expected=2 * gib, own=1, peak=8, processes=4)}
        service._account(job, 1)
        assert sched.elastic == (2 * gib, 2 * gib)
        # Suspended, it holds what its frozen processes were given: a resume needs no more free.
        sched.state, sched.assigned = "suspended", 8
        service._held = {"job": Held(used=2, waiting=5, overdue=5, expected=2 * gib, peak=8, processes=4)}
        service._account(job, None)
        assert sched.assigned == 2
        service._held = {"job": Held(waiting=5, peak=8, processes=4)}
        service._account(job, None)
        assert sched.assigned == 1 and sched.elastic is None
        # Running with none of its processes granted (it waits for a build slot, or for its first
        # permit), it holds what is seen of it and keeps nothing more from other jobs' compiles.
        sched.state = "running"
        service._account(job, 1)
        assert sched.elastic == (17 * gib // 2, 9 * gib) and sched.growth() == (0, 0)
        # While it waits for a build slot it holds no thread either, whatever the decision gave it.
        sched.lent = 1
        service._account(job, 1)
        assert sched.assigned == 0 and sched.growth() == (0, 0)
        sched.lent = 0
        service._account(job, 1)
        assert sched.assigned == 1
        # A check in a resident session runs without permits: it stays sized as a whole.
        sched.session = True
        service._account(job, 1)
        assert sched.elastic is None and sched.growth() != (0, 0)
        sched.session = False
    finally:
        await service.close()


async def test_the_integrators_floor_follows_the_setting_and_permits_need_none(proof_case, tmp_path):
    hub, _, _ = proof_case
    assert (LeanServiceConfig().integrator_min_threads, LeanServiceConfig().integrator_first,
            LeanServiceConfig().integrator_spare_threads, LeanServiceConfig().compile_permits) == (None, False, 0, False)
    batch = executor.JobSpec.model_validate(spec(hub, lane="integrator", owner="integrator", directory=workspace(tmp_path),
                                                 modules=[f"M{n}" for n in range(8)], replay=False))
    for config, expected in (
            (LeanServiceConfig(integrator_threads=8), (8, 2)),  # A quarter of the 8 threads.
            (LeanServiceConfig(integrator_threads=8, integrator_min_threads=6), (8, 6)),
            (LeanServiceConfig(integrator_threads=4, integrator_min_threads=6), (4, 4)),  # No more than it takes.
            (LeanServiceConfig(integrator_threads=8, integrator_min_threads=1), (8, 1)),
            # With permits it starts at once and takes threads as they come free.
            (LeanServiceConfig(integrator_threads=8, integrator_min_threads=6, compile_permits=True), (8, 1))):
        service = await started(hub, config=config)
        try:
            sized = service._sched("batch", batch, None, 0.0)
            assert (sized.threads, sized.min_threads) == expected
            assert (service.policy.integrator_first, service.policy.compile_threads) == (False, 2)
        finally:
            await service.close()
    first = await started(hub, config=LeanServiceConfig(integrator_first=True, integrator_spare_threads=3,
                                                         compile_threads=5))
    try:
        assert (first.policy.integrator_first, first.policy.integrator_spare_threads, first.policy.compile_threads,
                first.permits) == (True, 3, 5, None)
    finally:
        await first.close()


async def test_the_integrators_build_gives_back_the_threads_it_does_not_use_and_has_them_back(proof_case, monkeypatch):
    hub, _, artifact = proof_case
    service = await started(hub)
    try:
        official = executor.JobSpec.model_validate(spec(hub, snapshot=artifact["snapshot"]))
        clock = [1000.0]
        monkeypatch.setattr(service_module.time, "monotonic", lambda: clock[0])
        monkeypatch.setattr(service, "wake", lambda: None)

        class Group:
            peak_private_memory = 0
            cpu = 0.0

            def usage(self):
                return Usage(self.cpu, 0, 0, 0, 1)

        sched = service._sched("job", official, None, 0.0)
        sched.lane, sched.state, sched.shape, sched.assigned, sched.processes = "integrator", "running", "build", 8, 8
        job = service_module.ServiceJob({"id": "batch"}, official, sched)
        job.group, job.run_threads = Group(), 8  # Its Lake may start eight processes.

        async def seconds(count, cores):
            held = []
            for _ in range(count):
                job.group.cpu += cores
                await LeanService._sample_job(job)
                service._release_idle_threads(job)
                clock[0] += 1.0
                held.append(sched.assigned)
            return held

        # One core for two minutes, as while Lake finds out what it has to build: it keeps two
        # threads, and the memory of the eight processes it may still start.
        assert sched.growth() == sched.need(8)
        assert (await seconds(130, 1.0))[-1] == 2
        assert sched.elastic == sched.need(8) and sched.growth() == sched.need(8) != sched.need(2)
        # Then it compiles six modules at once: within the window it has seven threads back, and
        # keeps them while it uses them.
        widening = await seconds(25, 6.0)
        assert widening[0] == 3 and widening == sorted(widening) and widening[-1] == 7
        assert set(await seconds(60, 6.0)) == {7}
        # Never more than it was started with,
        assert set(await seconds(30, 12.0)) <= {7, 8} and sched.assigned == 8
        # and when it narrows again it gives them back once more.
        assert (await seconds(130, 0.5))[-1] == 2
        # A build that runs by permit holds what its processes were given: none of this applies.
        sched.assigned = 8
        service.permits = object()
        assert set(await seconds(130, 0.5)) == {8}
        service.permits = None
    finally:
        await service.close()
