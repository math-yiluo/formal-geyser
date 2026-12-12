"""Initialization uses synthetic source fixtures and no network or model calls."""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from typer.testing import CliRunner

from formal_geyser import bootstrap
from formal_geyser.bootstrap_pins import (
    BASELINES,
    DEFAULT_BASELINE,
    LEAN_TOOLCHAIN,
    PackagePin,
    closure_sha256,
    lock_bytes,
    lock_document,
    pinned_versions,
)
from formal_geyser.coordination.cli import app
from formal_geyser.coordination.config import initialize, load_config
from formal_geyser.coordination.hub import Hub
from formal_geyser.coordination.models import (
    Actor,
    Command,
    ProjectConfig,
    RepositoryConfig,
    Role,
)
from formal_geyser.coordination.storage import BlobStore, atomic_json, digest
from formal_geyser.registry import (
    EnvironmentUnavailable,
    ObjectRegistry,
    file_sha256,
    library_manifest,
)
from formal_geyser.schemas import EnvironmentRecord, LibraryRoot
from tests.conftest import FakeRunner


def write(root, relative, text):
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def source_tree(root):
    write(root, "Example/Base.lean", "def exampleValue : Nat := 1\n")
    write(root, "Example/Base.md", "Synthetic language fixture: a natural-number constant.\n")
    return root


def test_import_in_place_keeps_pairs_and_excludes_runtime_and_build_configuration(tmp_path):
    source_tree(tmp_path)
    for name in (".git", ".lake", ".dependencies", ".task-based", ".private"):
        write(tmp_path, name + "/hidden.lean", "sorry\n")
    write(tmp_path, "lakefile.lean", "import Lake\n")
    write(tmp_path, "lean-toolchain", LEAN_TOOLCHAIN + "\n")
    write(tmp_path, "wiki/lesson.md", "A retained public note.\n")
    original = (tmp_path / "Example/Base.lean").read_bytes()
    hub = SimpleNamespace(root=tmp_path, blobs=BlobStore(tmp_path / ".task-based/blobs"))
    sha = bootstrap.capture_library(hub, tmp_path)
    files = {item["path"] for item in hub.blobs.get_json(sha)["files"]}
    assert files == {"Example/Base.lean", "Example/Base.md", "wiki/lesson.md",
                     "lean-toolchain", "lean-environment.lock.json", "wiki/README.md", "wiki/library.md", "wiki/literature.md"}
    assert (tmp_path / "Example/Base.lean").read_bytes() == original


def test_import_keeps_the_license_and_notice_files_of_ported_code(tmp_path):
    source = source_tree(tmp_path / "source")
    legal = ["licenses/NYLL/LICENSE", "licenses/NYLL/NOTICE", "Example/FML/LICENSE", "third_party/COPYING",
             "licenses/Other/LICENSE-APACHE", "licenses/Other/NOTICE.txt", "licenses/Other/LICENCE.md"]
    for path in legal:
        write(source, path, "Licensed under the Apache License, Version 2.0.\n")
    for path in ("data/results.json", "Example/notes.txt", "licenses/NYLL/logo.png", ".git/LICENSE"):
        write(source, path, "not part of a Library\n")
    hub = SimpleNamespace(root=tmp_path / "project", blobs=BlobStore(tmp_path / "state/blobs"))
    files = {item["path"] for item in hub.blobs.get_json(bootstrap.capture_library(hub, source))["files"]}
    assert set(legal) <= files
    assert not files & {"data/results.json", "Example/notes.txt", "licenses/NYLL/logo.png", ".git/LICENSE"}
    # Core transfer checks a new instance's Library against its bundle by the same rule.
    from formal_geyser.coordination.core_transfer import _source
    assert all(_source(path) for path in legal) and not any(
        _source(path) for path in ("data/results.json", ".git/LICENSE", "lakefile.lean"))


@pytest.mark.parametrize("failure", ["pair", "hole", "toolchain", "mathlib"])
def test_import_rejects_incomplete_or_incompatible_sources(tmp_path, failure):
    source = source_tree(tmp_path / "source")
    if failure == "pair":
        (source / "Example/Base.md").unlink()
    elif failure == "hole":
        write(source, "Example/Base.lean", "theorem bad : False := by sorry\n")
    elif failure == "toolchain":
        write(source, "lean-toolchain", "leanprover/lean4:v0.0.0\n")
    else:
        write(source, "lake-manifest.json", json.dumps({"packages": [{"name": "mathlib", "rev": "0" * 40}]}))
    hub = SimpleNamespace(root=tmp_path / "project", blobs=BlobStore(tmp_path / "state/blobs"))
    with pytest.raises(ValueError):
        bootstrap.capture_library(hub, source)


@pytest.fixture
async def prepared_case(tmp_path, monkeypatch):
    root = tmp_path / "project"
    initialize(root, ProjectConfig(domain="lean", repository=RepositoryConfig(enabled=True)))
    hub = Hub(root, config=load_config(root))
    cache = {"pins": pinned_versions(), "cache_directory": str(root / ".dependencies/cache"),
             "receipt_path": str(root / ".dependencies/cache/ready.json"),
             "lean_executable": str(Path(sys.executable).resolve()), "library_roots": [], "source_roots": []}
    calls = {"cache": 0, "seed": 0}
    async def prepare_cache(path, *, baseline=DEFAULT_BASELINE, packages=(), progress=None, kept=None):
        assert path == root / ".dependencies"
        calls["cache"] += 1
        calls["baseline"], calls["packages"] = baseline, tuple(packages)
        # As the real preparation does when it compiles a vendored package: read what is kept of it.
        calls["kept"] = {pin.name: kept(pin) for pin in packages if pin.vendored}
        cache["pins"] = baseline.pins()
        return cache
    async def environment(hub, cache, previous, progress):
        if previous.get("environment_artifact"):
            return previous["environment_artifact"]
        executable = Path(sys.executable).resolve()
        record = EnvironmentRecord(name="Synthetic initialization environment",
            lean_executable=str(executable), lean_executable_sha256=file_sha256(executable), lean_version="synthetic")
        actor = Actor(role=Role.OPERATOR)
        candidate = await ObjectRegistry(hub).stage(record, actor)
        await hub.execute(Command(name="artifact.accept", key="synthetic-approval", payload={
            "artifact_id": candidate["id"], "policy": "lean.environment@1", "verdict": "accepted",
            "details": {"synthetic_fixture": True}}), actor)
        return candidate["id"]
    async def check_seed(hub, snapshot, environment_id):
        calls["seed"] += 1
        return {"ok": True, "checked_modules": ["Example.Base"], "proof_accepted": False}
    monkeypatch.setattr("formal_geyser.bootstrap_cache.prepare_cache", prepare_cache)
    monkeypatch.setattr(bootstrap, "_environment", environment)
    monkeypatch.setattr(bootstrap, "_check_seed", check_seed)
    try:
        yield SimpleNamespace(hub=hub, root=root, cache=cache, calls=calls, check_seed=check_seed)
    finally:
        await hub.close()


async def test_prepare_imports_existing_sources_without_creating_math_approvals(prepared_case, tmp_path):
    case = prepared_case
    source = source_tree(tmp_path / "existing")
    ready = await bootstrap.prepare_project(case.hub, from_library=source)
    assert ready["state"] == "ready" and ready["pins"] == pinned_versions()
    assert ready["cache"]["cache_directory"].startswith(str(case.root / ".dependencies"))
    assert (await case.hub.repository_status())["head"] == ready["initial_commit"]
    assert await case.hub.list_workers() == []
    assert await case.hub.db.call(lambda c: c.execute("SELECT COUNT(*) FROM artifacts WHERE kind<>'lean.environment'").fetchone()[0]) == 0
    assert await case.hub.db.call(lambda c: c.execute("SELECT COUNT(*) FROM runs").fetchone()[0]) == 0
    before = ready["initial_commit"]
    repeated = await bootstrap.prepare_project(case.hub)
    assert repeated["initial_commit"] == before
    assert repeated["environment_artifact"] == ready["environment_artifact"]
    assert case.calls["seed"] == 1


async def test_failed_seed_check_can_resume_using_frozen_sources(prepared_case, tmp_path, monkeypatch):
    case = prepared_case
    source = source_tree(tmp_path / "existing")
    async def fail(*args):
        raise ValueError("Synthetic compiler unavailable")
    monkeypatch.setattr(bootstrap, "_check_seed", fail)
    with pytest.raises(ValueError, match="unavailable"):
        await bootstrap.prepare_project(case.hub, from_library=source)
    failed = bootstrap.read_initialization(case.root)
    assert failed["state"] == "failed" and failed["environment_artifact"]
    assert not (await case.hub.repository_status())["initialized"]
    write(source, "Example/Base.lean", "def replaced : Nat := 2\n")
    monkeypatch.setattr(bootstrap, "_check_seed", case.check_seed)
    ready = await bootstrap.prepare_project(case.hub)
    assert ready["initial_snapshot"] == failed["initial_snapshot"]
    assert ready["environment_artifact"] == failed["environment_artifact"]
    assert ready["state"] == "ready"


async def test_preparation_refuses_replacing_a_frozen_baseline(prepared_case, tmp_path):
    case = prepared_case
    ready = await bootstrap.prepare_project(case.hub, from_library=source_tree(tmp_path / "one"))
    with pytest.raises(ValueError, match="already frozen"):
        await bootstrap.prepare_project(case.hub, from_library=source_tree(tmp_path / "two"))
    assert bootstrap.read_initialization(case.root)["state"] == "ready"
    assert (await case.hub.repository_status())["head"] == ready["initial_commit"]


async def test_retry_recovers_its_exact_initial_git_commit_before_sql_receipt(prepared_case, tmp_path):
    case = prepared_case
    snapshot = bootstrap.capture_library(case.hub, source_tree(tmp_path / "seed"))
    initial = case.hub._repository().initialize(case.hub.blobs, snapshot)
    atomic_json(bootstrap.initialization_path(case.root), {
        "format": 1, "state": "preparing", "pins": pinned_versions(), "initial_snapshot": snapshot})
    assert (await case.hub.repository_status())["reconciliation_required"]
    ready = await bootstrap.prepare_project(case.hub)
    assert ready["initial_commit"] == initial["head"]
    assert not (await case.hub.repository_status())["reconciliation_required"]


async def test_reusing_environment_rechecks_compiled_dependency_bytes(tmp_path, monkeypatch):
    library = tmp_path / "library"
    write(library, "Fixture.olean", "Original synthetic compiled bytes")
    blobs = BlobStore(tmp_path / "blobs")
    manifest = blobs.put_json(library_manifest(library))
    executable = Path(sys.executable).resolve()
    record = EnvironmentRecord(name="Synthetic content guard", lean_executable=str(executable),
        lean_executable_sha256=file_sha256(executable), lean_version="synthetic",
        local_execution="trusted-code-only", library_roots=[LibraryRoot(path=str(library), manifest_sha256=manifest)])
    asked = []
    # The registered compiler reports the recorded version; only the compiled library changed.
    monkeypatch.setattr(bootstrap, "lean_version", lambda path: asked.append(path) or "synthetic")
    write(library, "Fixture.olean", "Modified synthetic compiled bytes")
    with pytest.raises(ValueError, match="changed"):
        await bootstrap._validate_registered_environment(SimpleNamespace(blobs=blobs), record)
    assert asked == [executable]


@pytest.mark.parametrize("reported", ["another version", None])
async def test_reusing_environment_requires_the_recorded_compiler_version(tmp_path, monkeypatch, reported):
    executable = Path(sys.executable).resolve()
    record = EnvironmentRecord(name="Synthetic version guard", lean_executable=str(executable),
        lean_executable_sha256=file_sha256(executable), lean_version="synthetic", local_execution="trusted-code-only")

    def version(path):
        if reported is None:
            raise EnvironmentUnavailable("The Lean compiler could not report its version")
        return reported
    monkeypatch.setattr(bootstrap, "lean_version", version)
    with pytest.raises(ValueError, match="cannot execute the pinned compiler"):
        await bootstrap._validate_registered_environment(SimpleNamespace(blobs=BlobStore(tmp_path / "blobs")), record)


@pytest.mark.parametrize("compiles", [True, False])
async def test_registration_asks_the_compiler_and_the_seed_check_runs_in_the_lean_service(
        tmp_path, monkeypatch, lean_service, compiles):
    root = tmp_path / "project"
    initialize(root, ProjectConfig(domain="lean", repository=RepositoryConfig(enabled=True)))
    hub = Hub(root, config=load_config(root))
    try:
        lean = tmp_path / "toolchain" / "lean"  # Synthetic: the tests' Lean service answers for it.
        lean.parent.mkdir()
        lean.write_bytes(b"synthetic Lean executable")
        lean.with_name("lake").write_bytes(b"synthetic Lake executable")
        asked = []
        monkeypatch.setattr(bootstrap, "lean_version", lambda path: asked.append(path) or "synthetic-version")
        cache = {"pins": pinned_versions(), "lean_executable": str(lean), "library_roots": [],
                 "receipt_path": str(root / ".dependencies/cache/ready.json")}
        environment_id = await bootstrap._environment(hub, cache, {}, None)
        record, _ = await ObjectRegistry(hub).get(environment_id, "environment", approved=True)
        assert asked == [lean] and record.lean_version == "synthetic-version"
        snapshot = bootstrap.capture_library(hub, source_tree(tmp_path / "seed"))
        if not compiles:
            lean_service.runner = FakeRunner(exit_code=1)
            with pytest.raises(ValueError, match="does not compile"):
                await bootstrap._check_seed(hub, snapshot, environment_id)
            assert json.loads((hub.state_dir / "initialization-check.json").read_text(encoding="utf-8"))["ok"] is False
        else:
            checked = await bootstrap._check_seed(hub, snapshot, environment_id)
            # The receipt, which every admission reads, only counts the modules; the report beside it
            # names them all, however large the Library.
            assert checked["ok"] and "checked_modules" not in checked and checked["checked_module_count"] == 1
            assert checked["checked_modules_sha256"] == digest(["Example.Base"])
            report = json.loads((hub.state_dir / "initialization-check.json").read_text(encoding="utf-8"))
            assert report["ok"] and [item["module"] for item in report["modules"]] == ["Example.Base"]
            assert lean_service.runner.replays == [["Example.Base"]]  # An official check: replayed.
        [spec] = lean_service.specs
        assert (spec.lane, spec.owner, spec.label) == ("official", "operator", "Initial Library")
        assert spec.request.snapshot == snapshot and spec.request.modules == ["Example.Base"]
    finally:
        await hub.close()


@pytest.mark.parametrize(("adopt", "replay"), [(True, False), (False, False), (True, True)])
async def test_initial_builds_record_and_can_catch_up_the_selected_replay(
        tmp_path, monkeypatch, lean_service, adopt, replay):
    lean_service.config.replay_adopted = replay if adopt else not replay
    lean_service.config.replay_initial = not replay if adopt else replay
    root = tmp_path / "project"
    initialize(root, ProjectConfig(domain="lean", repository=RepositoryConfig(enabled=True)))
    hub = Hub(root, config=load_config(root))
    try:
        lean = tmp_path / "toolchain" / "lean"
        lean.parent.mkdir()
        lean.write_bytes(b"synthetic Lean executable")
        lean.with_name("lake").write_bytes(b"synthetic Lake executable")
        monkeypatch.setattr(bootstrap, "lean_version", lambda path: "synthetic-version")
        cache = {"pins": pinned_versions(), "lean_executable": str(lean), "library_roots": [],
                 "receipt_path": str(root / ".dependencies/cache/ready.json")}
        environment_id = await bootstrap._environment(hub, cache, {}, None)
        snapshot = bootstrap.capture_library(hub, source_tree(tmp_path / "seed"))
        earlier = tmp_path / "earlier"
        (earlier / ".lake/build/lib/lean").mkdir(parents=True)
        checked = await bootstrap._check_seed(hub, snapshot, environment_id, [earlier] if adopt else [])
        assert checked["ok"] and checked["kernel_replay"] == ("passed" if replay else "deferred")
        report = json.loads((hub.state_dir / "initialization-check.json").read_text(encoding="utf-8"))
        assert report["ok"] and report["kernel_replay_requested"] is replay
        if adopt:
            assert checked["adopted_builds"] == [str(earlier)] and checked["adopted_modules"] == 0
            assert report["adoption"]["refused"] == {"the earlier build has no record of it": 1}
        [spec] = lean_service.specs
        assert spec.request.adopt == ([str(earlier.resolve())] if adopt else []) and spec.request.kernel_replay is replay
        if replay:
            assert report["kernel_replay"]["ok"] and not (hub.state_dir / bootstrap.REPLAY_RECORD).exists()
            return
        assert lean_service.runner.replays == []
        # What is left to do is written beside the initialization record, for a process without the hub.
        left = json.loads((hub.state_dir / bootstrap.REPLAY_RECORD).read_text(encoding="utf-8"))
        assert left["state"] == "deferred" and left["snapshot"] == snapshot
    finally:
        await hub.close()
    lean_service.config.replay_deferred = False
    with pytest.raises(ValueError, match="replay is disabled"):
        await bootstrap.replay_initial(root)
    assert json.loads((root / ".task-based" / bootstrap.REPLAY_RECORD).read_text(encoding="utf-8")) == left
    assert len(lean_service.specs) == 1
    lean_service.config.replay_deferred = True
    replayed = await bootstrap.replay_initial(root)
    assert replayed["state"] == "passed" and replayed["checked_module_count"] == 1 and "environment" not in replayed
    assert lean_service.runner.replays == [["Example.Base"]]
    assert [spec.label for spec in lean_service.specs] == ["Initial Library", "Kernel replay of the initial Library"]
    assert lean_service.specs[-1].request.adopt == [] and lean_service.specs[-1].request.kernel_replay
    assert json.loads((root / ".task-based/initialization-replay-check.json").read_text(encoding="utf-8"))["ok"]
    with pytest.raises(ValueError, match="no kernel replay"):
        await bootstrap.replay_initial(tmp_path / "another")


def test_lean_init_prepares_and_general_init_does_not(tmp_path, monkeypatch):
    calls = []
    async def prepare(hub, *, from_library=None, lean_lock=None, adopt=(), progress=None):
        calls.append((hub.root, from_library, lean_lock))
        assert hub.config.repository.enabled
        return {"state": "ready", "pins": pinned_versions()}
    monkeypatch.setattr(bootstrap, "prepare_project", prepare)
    monkeypatch.setattr("formal_geyser.bootstrap_codex.select_bootstrap_codex",
                        lambda executable: ("synthetic-codex", "0.177.3"))
    result = CliRunner().invoke(app, ["init", str(tmp_path / "lean"), "--domain", "lean"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["initialization"]["state"] == "ready"
    general = CliRunner().invoke(app, ["init", str(tmp_path / "general")])
    assert general.exit_code == 0
    assert len(calls) == 1 and calls[0][2] is None
    # The operator's lock reaches preparation; an unusable one stops init before anything is created.
    lock = tmp_path / "lock.json"
    lock.write_text(json.dumps(lock_document(BASELINES[1])))
    locked = CliRunner().invoke(app, ["init", str(tmp_path / "locked"), "--domain", "lean", "--lean-lock", str(lock)])
    assert locked.exit_code == 0, locked.output
    assert len(calls) == 2 and calls[1][2] == lock
    lock.write_text(json.dumps({**lock_document(BASELINES[1]), "lean_commit": "0" * 40}))
    refused = CliRunner().invoke(app, ["init", str(tmp_path / "refused"), "--domain", "lean", "--lean-lock", str(lock)])
    assert refused.exit_code == 1 and "not a supported baseline" in refused.output
    assert len(calls) == 2 and not (tmp_path / "refused").exists()
    wrong = CliRunner().invoke(app, ["init", str(tmp_path / "wrong"), "--lean-lock", str(lock)])
    assert wrong.exit_code == 1 and "--domain lean" in wrong.output
    source_only = tmp_path / "source-only"
    assert CliRunner().invoke(app, ["init", str(source_only), "--domain", "lean", "--no-seed-replay"]).exit_code == 0
    assert not load_config(source_only).lean_service.replay_initial
    earlier = tmp_path / "earlier"
    (earlier / ".lake/build/lib/lean").mkdir(parents=True)
    adopted = tmp_path / "adopted"
    result = CliRunner().invoke(app, ["init", str(adopted), "--domain", "lean", "--adopt-build", str(earlier),
                                      "--seed-replay"])
    assert result.exit_code == 0, result.output
    assert load_config(adopted).lean_service.replay_adopted


def test_failed_init_preserves_config_and_reports_retry(tmp_path, monkeypatch):
    async def fail(*args, **kwargs):
        raise ValueError("Synthetic download failure")
    monkeypatch.setattr(bootstrap, "prepare_project", fail)
    monkeypatch.setattr("formal_geyser.bootstrap_codex.select_bootstrap_codex",
                        lambda executable: ("synthetic-codex", "0.177.3"))
    root = tmp_path / "project"
    result = CliRunner().invoke(app, ["init", str(root), "--domain", "lean"])
    assert result.exit_code == 1 and "prepare" in result.output
    assert (root / "project.toml").is_file()


def lock_of(snapshot_files, blobs) -> bytes:
    (entry,) = [item for item in snapshot_files if item["path"] == "lean-environment.lock.json"]
    return blobs.get(entry["sha256"])


async def test_the_lock_beside_the_sources_selects_the_baseline_and_is_frozen_with_the_library(prepared_case, tmp_path):
    case, other = prepared_case, BASELINES[1]
    source = source_tree(tmp_path / "existing")
    write(source, "lean-environment.lock.json", json.dumps(lock_document(other)))
    write(source, "lean-toolchain", other.lean_toolchain + "\n")
    ready = await bootstrap.prepare_project(case.hub, from_library=source)
    assert ready["state"] == "ready" and ready["pins"] == other.pins() and "packages" not in ready
    assert case.calls["baseline"] == other and case.calls["packages"] == ()
    files = case.hub.blobs.get_json(ready["initial_snapshot"])["files"]
    assert lock_of(files, case.hub.blobs) == lock_bytes(other)
    assert bootstrap.read_initialization(case.root)["pins"] == other.pins()
    # A later call reads the frozen environment; another lock is refused, the same one is not.
    default_lock = tmp_path / "default.lock.json"
    default_lock.write_text(json.dumps(lock_document(DEFAULT_BASELINE)))
    with pytest.raises(ValueError, match="already frozen"):
        await bootstrap.prepare_project(case.hub, lean_lock=default_lock)
    same = await bootstrap.prepare_project(case.hub, lean_lock=source / "lean-environment.lock.json")
    assert same["pins"] == other.pins() and case.calls["baseline"] == other


@pytest.mark.parametrize("failure", ["unsupported", "toolchain", "malformed"])
async def test_an_unusable_lock_is_refused_before_anything_is_prepared(prepared_case, tmp_path, failure):
    case = prepared_case
    source = source_tree(tmp_path / "existing")
    lock = tmp_path / "lock.json"
    if failure == "unsupported":
        lock.write_text(json.dumps({**lock_document(BASELINES[1]), "mathlib_commit": "0" * 40}))
    elif failure == "toolchain":
        # The sources say they are on another toolchain than the lock.
        lock.write_text(json.dumps(lock_document(BASELINES[1])))
        write(source, "lean-toolchain", LEAN_TOOLCHAIN + "\n")
    else:
        lock.write_text(json.dumps({**lock_document(DEFAULT_BASELINE), "packages": [{"name": "Extra"}]}))
    with pytest.raises(ValueError):
        await bootstrap.prepare_project(case.hub, from_library=source, lean_lock=lock)
    assert case.calls["cache"] == 0
    assert await case.hub.db.call(lambda c: c.execute("SELECT COUNT(*) FROM artifacts").fetchone()[0]) == 0


async def test_pinned_packages_are_read_before_the_library_is_frozen_and_named_in_its_lock(
        prepared_case, tmp_path, monkeypatch):
    case = prepared_case
    source = source_tree(tmp_path / "existing")
    pin = PackagePin(name="Extra", repository="https://github.com/example/extra", commit="e" * 40, roots=("Extra.A",))
    complete = PackagePin(name="Extra", repository="https://github.com/example/extra", commit="e" * 40,
                          roots=("Extra.A",), lean_options=(("autoImplicit", False),), source_sha256="a" * 64)
    lock = tmp_path / "lock.json"
    lock.write_text(json.dumps(lock_document(DEFAULT_BASELINE, (pin,))))
    seen = []
    async def resolve_packages(path, *, baseline, packages, progress=None, kept=None):
        assert path == case.root / ".dependencies" and tuple(packages) == (pin,) and case.calls["cache"] == 0
        assert kept is None  # Nothing is kept of a fetched package.
        seen.append(baseline)
        return (complete,)
    monkeypatch.setattr("formal_geyser.bootstrap_cache.resolve_packages", resolve_packages)
    ready = await bootstrap.prepare_project(case.hub, from_library=source, lean_lock=lock)
    assert seen == [DEFAULT_BASELINE] and case.calls["packages"] == (complete,)
    assert ready["packages"] == [complete.document()] and ready["lean_lock"] == str(lock.resolve())
    files = case.hub.blobs.get_json(ready["initial_snapshot"])["files"]
    assert json.loads(lock_of(files, case.hub.blobs)) == lock_document(DEFAULT_BASELINE, (complete,))
    # A retry reads the complete pins from the record: nothing is resolved again, and the
    # operator's lock, which leaves the computed values out, still names this environment.
    again = await bootstrap.prepare_project(case.hub, lean_lock=lock)
    assert seen == [DEFAULT_BASELINE] and again["packages"] == [complete.document()]
    assert case.calls["packages"] == (complete,)
    other = tmp_path / "other.json"
    other.write_text(json.dumps(lock_document(DEFAULT_BASELINE, (
        PackagePin(name="Extra", repository="https://github.com/example/extra", commit="f" * 40, roots=("Extra.A",)),))))
    with pytest.raises(ValueError, match="already frozen"):
        await bootstrap.prepare_project(case.hub, lean_lock=other)


VENDORED = {"Extra/A.lean": "import Extra.B\ntheorem a : True := trivial\n",
            "Extra/B.lean": "theorem b : True := trivial\n"}
VENDORED_OPTIONS = (("autoImplicit", False),)


def vendored_source(root):
    """Sources of a Library with one vendored package beside them, and the lock that names it."""
    source = source_tree(root / "existing")
    for relative, text in VENDORED.items():
        write(source, "external/Extra/" + relative, text)
    write(source, "external/Extra/LICENSE", "Synthetic license text.\n")
    pin = PackagePin(name="Extra", repository="https://github.com/example/extra", commit="e" * 40, roots=("Extra.A",),
                     lean_options=VENDORED_OPTIONS, vendored=True, source_sha256=closure_sha256(
                         {name: text.encode() for name, text in VENDORED.items()}, VENDORED_OPTIONS))
    lock = root / "lock.json"
    lock.write_text(json.dumps(lock_document(DEFAULT_BASELINE, (pin,))))
    return source, pin, lock


async def test_vendored_packages_are_taken_from_beside_the_sources_and_kept_on_branches_of_their_own(
        prepared_case, tmp_path):
    case = prepared_case
    source, pin, lock = vendored_source(tmp_path)
    kept = {**{name: text.encode() for name, text in VENDORED.items()}, "LICENSE": b"Synthetic license text.\n"}
    ready = await bootstrap.prepare_project(case.hub, from_library=source, lean_lock=lock)
    assert ready["state"] == "ready" and ready["packages"] == [pin.document()]
    assert case.calls["packages"] == (pin,) and case.calls["kept"] == {"Extra": kept}
    blobs, repository = case.hub.blobs, case.hub._repository()
    # The Library holds nothing of the package but its entry in the lock.
    files = blobs.get_json(ready["initial_snapshot"])["files"]
    assert not [item["path"] for item in files if item["path"].startswith("external/")]
    assert json.loads(lock_of(files, blobs)) == lock_document(DEFAULT_BASELINE, (pin,))
    # The repository keeps its files on a branch of its own, with its pin as record.
    commits = repository.package_commits()
    assert ready["package_commits"] == commits and list(commits) == ["Extra"]
    stored = blobs.get_json(repository.snapshot(commits["Extra"], blobs))["files"]
    assert {item["path"]: blobs.get(item["sha256"]) for item in stored} == kept
    assert not [item for item in blobs.get_json(repository.snapshot(repository.head(), blobs))["files"]
                if item["path"].startswith("external/")]
    # A retry reads the package from what the instance keeps, not from the sources again.
    write(source, "external/Extra/Extra/B.lean", "theorem changed : True := trivial\n")
    again = await bootstrap.prepare_project(case.hub, lean_lock=lock)
    assert again["package_commits"] == commits and again["package_snapshots"] == ready["package_snapshots"]
    assert case.calls["kept"] == {"Extra": kept} and repository.package_commits() == commits
    # The same package fetched would be another environment.
    other = tmp_path / "other.json"
    other.write_text(json.dumps(lock_document(DEFAULT_BASELINE, (
        PackagePin(name="Extra", repository=pin.repository, commit=pin.commit, roots=pin.roots),))))
    with pytest.raises(ValueError, match="already frozen"):
        await bootstrap.prepare_project(case.hub, lean_lock=other)


@pytest.mark.parametrize("failure", ["changed", "stray", "foreign", "absent", "outside", "no_sources", "case",
                                     "collision"])
async def test_vendored_files_that_are_not_the_pinned_closure_are_refused_before_anything_is_frozen(
        prepared_case, tmp_path, failure):
    case = prepared_case
    source, _, lock = vendored_source(tmp_path)
    if failure == "changed":
        write(source, "external/Extra/Extra/B.lean", "theorem changed : True := trivial\n")
        match = "hash to"
    elif failure == "stray":
        write(source, "external/Other/Other.lean", "")
        match = "external/Other is not a vendored package of the lock"
    elif failure == "foreign":
        write(source, "external/Extra/docs/README.md", "Not a module.\n")
        match = "neither a Lean module nor a license"
    elif failure == "absent":
        (source / "external/Extra").rename(source / "elsewhere")
        match = "has no directory external/Extra"
    elif failure == "outside":
        write(source, "external/Extra/Extra/Unused.lean", "import Extra.A\n")
        match = "outside the import closure"
    elif failure == "case":
        # The public tree holds the packages in external/, and a file system may fold the case.
        write(source, "External/Notes.md", "A page of the Library.\n")
        match = "is theirs, in every letter case"
    elif failure == "collision":
        # The repository's own path rules, asked before the Library is frozen and committed.
        write(source, "external/Extra/Extra/B.lean", "import extra.C\n" + VENDORED["Extra/B.lean"])
        write(source, "external/Extra/extra/C.lean", "theorem c : True := trivial\n")
        match = "cannot be kept in the repository"
    else:
        match = "--from-library must name the sources"
    with pytest.raises(ValueError, match=match):
        await bootstrap.prepare_project(case.hub, from_library=None if failure == "no_sources" else source,
                                        lean_lock=lock)
    record = bootstrap.read_initialization(case.root)
    assert record["state"] == "failed" and "initial_snapshot" not in record and case.calls["cache"] == 0
    assert not (await case.hub.repository_status()).get("initialized")


def upstream_checkout(root):
    """A Git checkout of another library: more modules than the closure of one root, and files
    that are no part of a vendored package."""
    files = {**VENDORED, "Extra/Unused.lean": "import Extra.A\n", "LICENSE": "Synthetic license text.\n",
             "README.md": "Not vendored.\n", "docs/NOTICE": "Not at the top.\n",
             "lakefile.toml": 'name = "extra"\n\n[leanOptions]\nautoImplicit = false\n'}
    for relative, text in files.items():
        write(root, relative, text)
    for arguments in (["init", "--quiet"], ["add", "."],
                      ["-c", "user.name=Fixture", "-c", "user.email=fixture@localhost", "commit", "--quiet", "-m", "x"]):
        subprocess.run(["git", "-C", str(root), *arguments], check=True, capture_output=True)
    return subprocess.run(["git", "-C", str(root), "rev-parse", "HEAD"], check=True, capture_output=True,
                          text=True).stdout.strip()


async def test_a_package_is_vendored_from_a_local_checkout_and_initializes_an_instance(prepared_case, tmp_path):
    case = prepared_case
    checkout = tmp_path / "upstream"
    commit = upstream_checkout(checkout)
    source = source_tree(tmp_path / "existing")
    pin = bootstrap.vendor_package(checkout, source, name="Extra", repository="https://github.com/example/extra.git",
                                   roots=["Extra.A"])
    closure = {name: text.encode() for name, text in VENDORED.items()}
    assert pin == PackagePin(name="Extra", repository="https://github.com/example/extra", commit=commit,
                             roots=("Extra.A",), lean_options=VENDORED_OPTIONS, vendored=True,
                             source_sha256=closure_sha256(closure, VENDORED_OPTIONS))
    written = source / "external/Extra"
    assert {path.relative_to(written).as_posix(): path.read_bytes() for path in written.rglob("*")
            if path.is_file()} == {**closure, "LICENSE": b"Synthetic license text.\n"}
    # It is written once.
    with pytest.raises(ValueError, match="exists already"):
        bootstrap.vendor_package(checkout, source, name="Extra", repository=pin.repository, roots=["Extra.A"])
    # The files are the commit's, whatever the working tree holds: a local edit, and a file Git
    # does not track that the edit imports, do not enter.
    write(checkout, "Extra/B.lean", "import Extra.Local\ntheorem changed : True := trivial\n")
    write(checkout, "Extra/Local.lean", "theorem local : True := trivial\n")
    second = source_tree(tmp_path / "second")
    assert bootstrap.vendor_package(checkout, second, name="Extra", repository=pin.repository,
                                    roots=["Extra.A"]) == pin
    assert (second / "external/Extra/Extra/B.lean").read_bytes() == closure["Extra/B.lean"]
    assert not (second / "external/Extra/Extra/Local.lean").exists()
    # What was written, under the lock entry that was returned, is what an instance starts from.
    lock = tmp_path / "lock.json"
    lock.write_text(json.dumps(lock_document(DEFAULT_BASELINE, (pin,))))
    ready = await bootstrap.prepare_project(case.hub, from_library=source, lean_lock=lock)
    assert ready["state"] == "ready" and ready["packages"] == [pin.document()]
    assert list(case.hub._repository().package_commits()) == ["Extra"]


def test_taskctl_vendors_a_package_and_prints_its_lock_entry(tmp_path):
    checkout = tmp_path / "upstream"
    commit = upstream_checkout(checkout)
    source = source_tree(tmp_path / "existing")
    result = CliRunner().invoke(app, [
        "vendor-package", str(checkout), str(source), "--name", "Extra", "--repository",
        "https://github.com/example/extra", "--root", "Extra.A", "--lean-options", '{"autoImplicit": true}'])
    assert result.exit_code == 0, result.output
    entry = json.loads(result.output)
    assert entry["commit"] == commit and entry["vendored"] is True and entry["lean_options"] == {"autoImplicit": True}
    assert entry["source_sha256"] == closure_sha256(
        {name: text.encode() for name, text in VENDORED.items()}, (("autoImplicit", True),))
    assert (source / "external/Extra/Extra/A.lean").is_file()


async def test_an_initialization_stopped_after_the_freeze_resumes_from_the_vendored_files_it_kept(
        prepared_case, tmp_path, monkeypatch):
    case = prepared_case
    source, _, lock = vendored_source(tmp_path)

    async def failing(hub, snapshot, environment_id):
        raise ValueError("Synthetic failure after the Library was frozen")
    monkeypatch.setattr(bootstrap, "_check_seed", failing)
    with pytest.raises(ValueError, match="Synthetic failure"):
        await bootstrap.prepare_project(case.hub, from_library=source, lean_lock=lock)
    record = bootstrap.read_initialization(case.root)
    assert record["state"] == "failed" and record["initial_snapshot"] and "package_commits" not in record
    assert list(record["package_snapshots"]) == ["Extra"]
    assert not (await case.hub.repository_status()).get("initialized")
    # The sources may change or go meanwhile: what was kept is what is compiled and stored.
    write(source, "external/Extra/Extra/B.lean", "theorem changed : True := trivial\n")
    monkeypatch.setattr(bootstrap, "_check_seed", case.check_seed)
    ready = await bootstrap.prepare_project(case.hub, lean_lock=lock)
    assert ready["state"] == "ready" and ready["package_snapshots"] == record["package_snapshots"]
    blobs, repository = case.hub.blobs, case.hub._repository()
    assert ready["package_commits"] == repository.package_commits()
    stored = blobs.get_json(repository.snapshot(ready["package_commits"]["Extra"], blobs))["files"]
    assert {item["path"]: blobs.get(item["sha256"]) for item in stored}["Extra/B.lean"] == VENDORED[
        "Extra/B.lean"].encode()
