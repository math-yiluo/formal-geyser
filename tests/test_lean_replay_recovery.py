"""Replay choices through native staging, service restarts and lost submit replies: a check
that has not started follows its setting, and one that started or ended keeps its choice."""
from __future__ import annotations

import asyncio
import json
from copy import deepcopy
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest

from formal_geyser import maintenance
from formal_geyser.coordination.config import initialize
from formal_geyser.coordination.hub import Hub
from formal_geyser.coordination.models import LeanServiceConfig, ProjectConfig, RepositoryConfig
from formal_geyser.coordination.runtime import WorkerRunner
from formal_geyser.lean_service import client
from formal_geyser.lean_service.executor import JobSpec
from formal_geyser.lean_service.service import LeanService
from tests.bootstrap_helpers import synthetic_execution
from tests.conftest import FakeRunner
from tests.coordination.test_native_runtime import call
from tests.native_publication_helpers import claim, command, setup_statement
from tests.test_lean_service import spec
from tests.test_lean_service_process import never_start, serving


class LostReply(client.HttpClient):
    def __init__(self, root, loss):
        super().__init__(root, start=never_start)
        self.loss = loss

    async def submit(self, body):
        if body.get("validation_attempt") and self.loss:
            loss, self.loss = self.loss, None
            if loss == "after":
                await super().submit(body)
            raise httpx.ReadTimeout("The initial submit was not acknowledged")
        return await super().submit(body)


async def proof_stage(hub, fixture):
    environment, statement, run = await setup_statement(hub, fixture)
    task = await command(hub, "task.publish", {"contract": {
        "title": "Check the frozen statement", "objective": "Exercise the native validation protocol.",
        "domain": "lean", "acceptance_policy": "lean.proof@1", "inputs": [environment["id"]],
        "payload": {"environment_artifact": environment["id"]}}})
    author = await claim(hub, task, run)
    workspace = hub.workspace(author["worker_id"])
    (workspace / "Candidate.lean").write_text("-- Synthetic proof fixture.\n", encoding="utf-8")
    (workspace / "Candidate.md").write_text("Synthetic paired explanation.\n", encoding="utf-8")
    (workspace / "submission.json").write_text(json.dumps({
        "kind": "lean.proof", "data": {"name": "Synthetic proof", "entry_module": "Candidate",
        "declaration": "Candidate.target", "statement_declaration": statement["data"]["declaration"]},
        "introduction": "Check the synthetic pair."}), encoding="utf-8")
    return author, run


@pytest.mark.parametrize("replay", [False, True])
@pytest.mark.parametrize("loss", [None, "before", "after"])
async def test_a_recovered_native_proof_takes_the_replay_setting_changed_while_it_waited(
        tmp_path, proof_case, loss, replay):
    """The proof is staged under one choice and waits; both services restart and the operator
    sets the other choice. However its first submission ended, its one check runs as set."""
    fixture, _, _ = proof_case
    root = tmp_path / "project"
    config = LeanServiceConfig(validation_wait_seconds=0, bookkeeping_processes=0)
    initialize(root, ProjectConfig(domain="lean", repository=RepositoryConfig(enabled=True), lean_service=config))
    hub = Hub(root)
    kernel = FakeRunner(kernel_replay=(1, {"module": "Candidate", "finding": "(kernel) type mismatch"}))
    service = LeanService(root, config, runner=kernel, threads=4)
    server, serving_task = await serving(service, root)
    prior = None
    try:
        author, run = await proof_stage(hub, fixture)
        connection = LostReply(root, loss)
        prior = client.install(lambda _: connection)
        await service.set_settings({"paused_lanes": ["official"], "replay_proofs": not replay})
        staged = await call(WorkerRunner(hub), author, "author", "stage",
                            {"manifest_path": "submission.json"}, "proof-call")
        assert staged["validation"]["state"] == "queued", staged
        candidate = staged["artifact_id"]
        submitted = list(service.jobs)
        assert len(submitted) == (0 if loss == "before" else 1)
        assert all(service.jobs[job].spec.request.kernel_replay is not replay for job in submitted)
        await hub.ordinary_turn_completed(author["worker_id"], author["id"])
        server.should_exit = True
        await serving_task
        await hub.close()

        hub = synthetic_execution(Hub(root))
        service = LeanService(root, config, runner=kernel, threads=4)
        server, serving_task = await serving(service, root)
        assert list(service.jobs) == submitted
        await service.set_settings({"paused_lanes": [], "replay_proofs": replay})
        [pending] = await hub.pending_native_validations(run["id"])
        assert pending["validation_generation"] == 0
        recovered = await WorkerRunner(hub)._recover_submission(pending, background=True)
        assert "evidence" in recovered, recovered
        assert recovered["evidence"][-1]["verdict"] == ("rejected" if replay else "accepted"), recovered
        [original] = service.finished.values()
        if submitted:
            assert original.id == submitted[0]
        compilation = original.row["result"]["compilation"]
        assert compilation["kernel_replay_requested"] is replay
        if replay:
            assert not compilation["kernel_replay"]["ok"]
        else:
            assert compilation["ok"] and "kernel_replay" not in compilation
        assert len(kernel.replays) == int(replay)
        assert (await hub.native_validation(candidate))["validation_state"] == "completed"
    finally:
        if prior is not None:
            client.install(prior)
        server.should_exit = True
        await serving_task
        await hub.close()


async def test_new_validation_generation_and_manual_revalidation_take_the_current_setting(tmp_path, proof_case):
    fixture, _, _ = proof_case
    root = tmp_path / "project"
    config = LeanServiceConfig(validation_wait_seconds=30, bookkeeping_processes=0)
    initialize(root, ProjectConfig(domain="lean", repository=RepositoryConfig(enabled=True), lean_service=config))
    hub = Hub(root)
    kernel = FakeRunner(kernel_replay=(3, None))
    service = LeanService(root, config, runner=kernel, threads=4)
    server, serving_task = await serving(service, root)
    prior = None
    try:
        author, run = await proof_stage(hub, fixture)
        remote = client.HttpClient(root, start=never_start)
        prior = client.install(lambda _: remote)
        runner = WorkerRunner(hub)
        staged = await call(runner, author, "author", "stage", {"manifest_path": "submission.json"}, "proof-call")
        candidate = staged["artifact_id"]
        assert (await hub.artifact(candidate))["evidence"][-1]["verdict"] == "unavailable"
        await service.set_settings({"replay_proofs": False})
        manual = await maintenance.revalidate(hub, candidate, record=False)
        assert manual["report"]["verdict"] == "accepted"
        assert manual["report"]["details"]["compilation"]["kernel_replay_requested"] is False
        await hub.ordinary_turn_completed(author["worker_id"], author["id"])
        await command(hub, "validation.retry", {"artifact_id": candidate, "reason": "Try again after the fault."})
        [pending] = await hub.pending_native_validations(run["id"])
        assert pending["validation_generation"] == 1
        retried = await runner._recover_submission(pending, background=True)
        assert retried["evidence"][-1]["verdict"] == "accepted", retried
        assert [job.spec.request.kernel_replay for job in service.finished.values()] == [True, False]
    finally:
        if prior is not None:
            client.install(prior)
        server.should_exit = True
        await serving_task
        await hub.close()


async def test_integrator_rounds_of_one_waiting_check_follow_the_setting_together(proof_case, monkeypatch):
    from formal_geyser.lean_service import executor
    from tests.test_lean_service import started

    hub, _, artifact = proof_case
    service = await started(hub)
    try:
        await service.set_settings({"paused_lanes": ["integrator"]})
        body = {**spec(hub, snapshot=artifact["snapshot"], lane="integrator"),
                "replay_setting": "replay_integrations", "validation_attempt": "1" * 64}
        first, duplicate = await asyncio.gather(service.submit(body), service.submit(body))
        assert first["id"] == duplicate["id"]
        await service.set_settings({"replay_integrations": False})
        assert (await service.submit(body))["id"] == first["id"]
        changed = deepcopy(body)
        changed["request"]["modules"] = ["Baseline"]
        with pytest.raises(ValueError, match="different frozen inputs"):
            await service.submit(changed)
        # The check waits, so it is the check the setting now asks for: another round joins it.
        second = await service.submit({**body, "validation_attempt": "2" * 64})
        assert second["id"] == first["id"] and len(service.jobs) == 1
        assert not service.jobs[first["id"]].spec.request.kernel_replay
        assert not any(service.store.validation_attempt(round * 64)["kernel_replay"] for round in "12")
        await service.set_settings({"paused_lanes": []})
        unchecked = (await service.wait(first["id"], 30))["result"]["compilation"]
        assert unchecked["ok"] and unchecked["kernel_replay_requested"] is False and "kernel_replay" not in unchecked
        # Ended, it answers its rounds as it ran, whatever the setting becomes.
        await service.set_settings({"replay_integrations": True})
        assert (await service.submit(body))["id"] == first["id"]
        assert not service.store.validation_attempt("1" * 64)["kernel_replay"]
        # A new checker recipe rebuilds this round: a check admitted now, with the setting as it is.
        monkeypatch.setattr(executor, "EXECUTOR_VERSION", executor.EXECUTOR_VERSION + 1)
        rebuilt = await service.submit(body)
        assert rebuilt["id"] != first["id"]
        assert (await service.wait(rebuilt["id"], 30))["result"]["compilation"]["kernel_replay_requested"]
        service.store.update(rebuilt["id"], result=None, spec_json="")
        expired = await service.submit(body)
        assert expired["id"] != rebuilt["id"]
        assert (await service.wait(expired["id"], 30))["result"]["compilation"]["kernel_replay_requested"]
    finally:
        await service.close()


async def test_reconnecting_to_a_cancelled_validation_does_not_start_another(proof_case):
    from tests.test_lean_service import started

    hub, _, artifact = proof_case
    service = await started(hub)
    try:
        await service.set_settings({"paused_lanes": ["official"]})
        body = {**spec(hub, snapshot=artifact["snapshot"]), "validation_attempt": "4" * 64}
        job = await service.submit(body)
        await service.cancel(job["id"])
        again = await service.submit(body)
        assert again["id"] == job["id"] and again["outcome"] == "cancelled" and not service.jobs
    finally:
        await service.close()


async def test_upgraded_service_uses_only_a_matching_previous_job(proof_case):
    from tests.test_lean_service import started

    hub, _, artifact = proof_case
    service = await started(hub)
    try:
        old = spec(hub, snapshot=artifact["snapshot"], replay=False)
        job = await service.submit(old)
        assert (await service.wait(job["id"], 30))["result"]["compilation"]["ok"]
        recovering = {**old, "replay_setting": "replay_proofs", "recovering": True,
                      "validation_attempt": "3" * 64, "previous_job": job["id"]}
        different = deepcopy(recovering)
        different["request"]["modules"] = ["Baseline"]
        with pytest.raises(ValueError, match="different validation inputs"):
            await service.submit(different)
        assert (await service.submit(recovering))["id"] == job["id"]
        assert not service.store.validation_attempt("3" * 64)["kernel_replay"]
    finally:
        await service.close()


async def test_attempt_metadata_uses_one_submission_with_a_legacy_compatible_body(proof_case):
    hub, _, artifact = proof_case
    calls = []

    class LegacyEndpoint(client.HttpClient):
        async def _request(self, method, path, body, **options):
            parsed = JobSpec.model_validate(body)
            assert parsed.request.kernel_replay
            calls.append((method, urlsplit(path)))
            return {"id": "job", "state": "done", "outcome": "completed", "result": {}}

    request = {**spec(hub, snapshot=artifact["snapshot"]), "replay_setting": "replay_proofs",
               "validation_attempt": "5" * 64, "recovering": True, "previous_job": "original"}
    await client.run(LegacyEndpoint(hub.root), request)
    [(method, url)] = calls
    assert method == "POST" and url.path == "/v1/jobs"
    assert parse_qs(url.query) == {"replay_setting": ["replay_proofs"], "validation_attempt": ["5" * 64],
                                   "recovering": ["True"], "previous_job": ["original"]}
