"""Large integrity checks run in a child process, never on the service's threads.

Hashing a multi-gigabyte library on service threads held the GIL against the
coordination database thread and event loop, stalling every request.
"""
from pathlib import Path

import pytest

from formal_geyser.build_verification import BuildVerifier
from formal_geyser.coordination.models import Actor, Role
from formal_geyser.lean_service.executor import CheckRequest, run_check
from formal_geyser.registry import EnvironmentUnavailable, ObjectRegistry, RegistryError
from formal_geyser.schemas import EnvironmentRecord, LibraryRoot
from formal_geyser.tooling import LeanTooling
from formal_geyser.verification import ProofVerifier
from tests.conftest import FakeRunner
from tests.test_build_verification import BuildRunner


def record_library(hub, tmp_path):
    hub.artifacts["environment-1"]["data"]["library_roots"] = [
        {"path": str(tmp_path), "manifest_sha256": hub.blobs.put_json({"files": []})}
    ]


def isolated_checks(monkeypatch, tmp_path):
    """Each check a child process would have made: the locations of an environment's libraries,
    all in one check, or the one location of a check of a single library."""
    observed = []

    async def validate(_blobs, location, _manifest, *, reuse_unchanged=False):
        observed.append((location, reuse_unchanged))
        return Path(tmp_path)

    async def validate_all(_blobs, libraries, *, reuse_unchanged=False):
        observed.append(([location for location, _ in libraries], reuse_unchanged))
        return [Path(tmp_path) for _ in libraries]
    monkeypatch.setattr("formal_geyser.tooling.validate_library_isolated", validate)
    monkeypatch.setattr("formal_geyser.tooling.validate_libraries_isolated", validate_all)
    return observed


async def test_tooling_library_hashes_run_in_a_child_process(proof_case, tmp_path, monkeypatch):
    hub, _, _ = proof_case
    record_library(hub, tmp_path)
    environment = EnvironmentRecord.model_validate(hub.artifacts["environment-1"]["data"])
    observed = isolated_checks(monkeypatch, tmp_path)
    assert await LeanTooling(environment, hub.blobs).library_paths() == [tmp_path]
    # Every LeanTooling check may reuse a verified library while its files are unchanged.
    assert observed == [([str(tmp_path)], True)]


async def test_registry_environment_hashes_run_in_a_child_process(proof_case, tmp_path, monkeypatch):
    hub, _, _ = proof_case
    environment = EnvironmentRecord.model_validate(hub.artifacts["environment-1"]["data"]).model_copy(update={
        "library_roots": [LibraryRoot(path=str(tmp_path), manifest_sha256="0" * 64)]})
    observed = isolated_checks(monkeypatch, tmp_path)
    result = await ObjectRegistry(hub).stage(environment, Actor(role=Role.OPERATOR))
    assert result["kind"] == "lean.environment"
    assert observed == [(str(tmp_path), False)]


async def test_proof_keeps_every_integrity_check(proof_case, tmp_path, monkeypatch):
    hub, task, artifact = proof_case
    record_library(hub, tmp_path)
    observed = isolated_checks(monkeypatch, tmp_path)
    report = await ProofVerifier().validate(hub, task, artifact)
    assert report.verdict == "accepted"
    # The Lean service checks the library before the build and after its last process; each
    # check may reuse a verified library whose files are unchanged. The inspection between the
    # two reads the paths the first returned.
    assert observed == [([str(tmp_path)], True)] * 2


async def test_a_job_checks_its_libraries_before_its_build_and_after_it_and_not_in_between(
        proof_case, tmp_path, monkeypatch):
    hub, _, artifact = proof_case
    record_library(hub, tmp_path)
    events = []

    async def validate(_blobs, libraries, *, reuse_unchanged=False):
        events.append("library check")
        return [Path(tmp_path) for _ in libraries]
    monkeypatch.setattr("formal_geyser.tooling.validate_libraries_isolated", validate)

    class Recording(FakeRunner):
        async def run(self, argv, **kwargs):
            helper = Path(argv[2]).name if len(argv) > 2 else ""
            events.append("build" if "build" in argv else "names" if helper == "ModuleNames.lean"
                          else "inspection" if helper == "Inspect.lean" else "other")
            return await super().run(argv, **kwargs)

    request = CheckRequest(
        environment=hub.artifacts["environment-1"]["data"], blobs=str(hub.blobs.root),
        snapshot=artifact["snapshot"], modules=["Baseline", "Candidate"], names=True, inspections=[
            {"module": "Candidate", "declaration": "Candidate.target", "statement": "Baseline.target"},
            {"module": "Baseline", "declaration": "Baseline.target"}])
    job = ["library check", "build", "inspection", "inspection", "names", "library check"]
    for jobs in (1, 2):
        # Each job has its own tooling: the second one's build starts with a check of its own.
        result = await run_check(request, runner=Recording(), threads=1)
        assert result["definitive"] and [item["ok"] for item in result["inspections"]] == [True, True]
        assert result["names"]["ok"]
        assert [event for event in events if event != "other"] == job * jobs


async def test_an_inspection_alone_checks_the_libraries_and_a_failed_check_leaves_no_paths(
        proof_case, tmp_path, monkeypatch):
    hub, _, _ = proof_case
    record_library(hub, tmp_path)
    environment = EnvironmentRecord.model_validate(hub.artifacts["environment-1"]["data"])
    observed = isolated_checks(monkeypatch, tmp_path)
    tooling = LeanTooling(environment, hub.blobs, FakeRunner())
    assert (await tooling.inspect(tmp_path, "Baseline", "Baseline.target"))["ok"]
    assert len(observed) == 1  # No check had been made through this tooling.
    assert (await tooling.inspect(tmp_path, "Baseline", "Baseline.target"))["ok"]
    assert len(observed) == 1 and await tooling.checked_library_paths() == [tmp_path]
    assert await tooling.library_paths() == [tmp_path] and len(observed) == 2  # Asked for, a check is made.

    async def changed(_blobs, _libraries, *, reuse_unchanged=False):
        raise RegistryError("Registered library file has changed")
    monkeypatch.setattr("formal_geyser.tooling.validate_libraries_isolated", changed)
    with pytest.raises(EnvironmentUnavailable, match="has changed"):
        await tooling.library_paths()
    # What an earlier check returned is not read after a check that failed.
    with pytest.raises(EnvironmentUnavailable, match="has changed"):
        await tooling.inspect(tmp_path, "Baseline", "Baseline.target")


async def test_build_keeps_every_integrity_check(build_case, tmp_path, monkeypatch, lean_service):
    hub, task, artifact = build_case
    record_library(hub, tmp_path)
    observed = isolated_checks(monkeypatch, tmp_path)
    lean_service.runner = BuildRunner()
    report = await BuildVerifier().validate(hub, task, artifact)
    assert report.verdict == "accepted"
    # Compilation and post-execution integrity, each reusing an unchanged verified library.
    assert observed == [([str(tmp_path)], True)] * 2
