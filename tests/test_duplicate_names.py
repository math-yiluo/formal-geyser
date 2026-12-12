"""Duplicate declaration names in an Integrator's batch: before Lean from the batch's text, after
the build from the compiled modules (duplicate_names, LeanPlugin.validate_final_tree).

No Lean runs here: FakeRunner's names helper reads a module's names from its fake compiled
output, which is its source (fake_module_names), or takes them from the test, as Lean names an
instance without a name itself.
"""
from __future__ import annotations

import json
import logging
from collections import defaultdict
from types import SimpleNamespace

import pytest

from formal_geyser import duplicate_names, name_index
from formal_geyser.lean_service.executor import CheckRequest, JobSpec, content_key, definitive
from formal_geyser.plugin import LeanPlugin
from tests.conftest import FakeRunner
from tests.test_name_index import helper_output

EXPLANATION = "Synthetic software language fixture explanation.\n"


def tree(hub, files: dict[str, str]) -> str:
    """A snapshot of Lean files, each with its Markdown."""
    entries = []
    for path, text in files.items():
        entries.append({"path": path, "sha256": hub.blobs.put(text.encode())})
        entries.append({"path": path[:-5] + ".md", "sha256": hub.blobs.put(EXPLANATION.encode())})
    return hub.blobs.put_json({"files": sorted(entries, key=lambda item: item["path"])})


def entries(hub, snapshot: str) -> list[dict]:
    return hub.blobs.get_json(snapshot)["files"]


async def validate(case, base: str, files: dict[str, str]):
    """The final validation of a batch prepared on Library commit `base` whose tree is `files`."""
    hub, task, artifact = case
    final = tree(hub, files)
    item = {"task": task, "artifact": {**artifact, "snapshot": final, "integration_base_commit": base}}
    return await LeanPlugin().validate_final_tree(hub, [item], final)


async def published(case, commit: str, files: dict[str, str]) -> None:
    """Library commit `commit` holds `files`, as published after an Integrator's build that
    recorded its names (the batch's base was an empty Library)."""
    hub = case[0]
    hub.library.setdefault("empty", tree(hub, {}))
    report = await validate(case, "empty", files)
    assert report.verdict == "accepted", report.details.get("reason")
    hub.library[commit] = report.details["integration_snapshot"]


async def indexed(case, commit: str, files: dict[str, str], names: dict) -> None:
    """Library commit `commit` holds `files`, whose compiled modules declare `names` (module ->
    (theorems, others)), as an Integrator's build of that tree recorded them, clashes included."""
    hub, _, artifact = case
    hub.library[commit] = snapshot = tree(hub, files)
    basis = await LeanPlugin._names_basis(hub, {**artifact, "integration_base_commit": commit}, "environment-1")
    declarers = defaultdict(list)
    for module, (theorems, others) in names.items():
        for name in [*theorems, *others]:
            declarers[name].append(module)
    clashes = [(name, found) for name, found in declarers.items() if len(found) > 1]
    scratch = hub.root / "index-input" / commit
    scratch.mkdir(parents=True)
    output, request = helper_output(scratch, names, clashes=clashes)
    tree_files = {item["path"]: item["sha256"] for item in entries(hub, snapshot)}
    name_index.record_names(output, request, str(basis["root"]), name_index.tree_key(tree_files), snapshot)


def builds(runner) -> int:
    return len([argv for argv, _ in runner.calls if "build" in argv])


LIBRARY = {"Lib/A.lean": "namespace Lib\ndef shared : Nat := 1\nlocal instance : Inhabited Bool := ⟨true⟩\nend Lib\n",
           "Lib/C.lean": "namespace Lib\nlocal instance : Inhabited Bool := ⟨false⟩\ndef other : Nat := 2\nend Lib\n"}
# The instance Lean names after its type in both files (fake_module_names cannot read it).
NAMED = {"Lib.A": ([], ["Lib.shared", "Lib.instInhabitedBool"]),
         "Lib.C": ([], ["Lib.instInhabitedBool", "Lib.other"])}


async def test_a_duplicate_the_text_shows_ends_validation_before_any_lean_job(build_case, lean_service):
    lean_service.runner = runner = FakeRunner(module_names=NAMED)
    await indexed(build_case, "head", LIBRARY, NAMED)
    jobs, compiled = len(lean_service.specs), builds(runner)
    # A new file declares `Lib.shared` again, and declares `Lib.twice` as a second new file does.
    report = await validate(build_case, "head", {
        **LIBRARY, "Lib/B.lean": "namespace Lib\ndef shared : Nat := 3\nend Lib\n\ntheorem Lib.twice : True := trivial\n",
        "Lib/D.lean": "def Lib.twice : Nat := 4\n"})
    assert report.verdict == "rejected"
    # No Lean job was asked for: no queue entry, no permit, no build.
    assert len(lean_service.specs) == jobs and builds(runner) == compiled
    found = report.details["duplicate_names"]
    assert found["stage"] == "before_lean" and found["library_index"] == "read"
    assert [item["name"] for item in found["duplicates"]] == ["Lib.shared", "Lib.twice"]
    shared = found["duplicates"][0]["declarations"]
    assert shared == [{"module": "Lib.B", "where": "batch", "path": "Lib/B.lean", "line": 2},
                      {"module": "Lib.A", "where": "library", "path": "Lib/A.lean", "line": 2}]
    reason = report.details["reason"]
    assert reason.startswith("Duplicate declaration names, read from the batch's Lean files before Lean ran")
    assert "- `Lib.shared`: Lib/B.lean line 2 (this batch); Lib/A.lean line 2 (in the Library)" in reason
    assert "- `Lib.twice`: Lib/B.lean line 5 (this batch); Lib/D.lean line 1 (this batch)" in reason
    for advice in ("rename one of them, remove one", "a file both import", "`private local instance`"):
        assert advice in reason


async def test_an_instance_lean_names_clashes_after_the_build(build_case, lean_service):
    named = {**NAMED, "Lib.B": ([], ["Lib.instInhabitedBool", "Lib.more"])}
    lean_service.runner = runner = FakeRunner(module_names=named)
    await indexed(build_case, "head", {"Lib/A.lean": LIBRARY["Lib/A.lean"]}, {"Lib.A": NAMED["Lib.A"]})
    report = await validate(build_case, "head", {
        "Lib/A.lean": LIBRARY["Lib/A.lean"],
        "Lib/B.lean": "namespace Lib\nlocal instance : Inhabited Bool := ⟨false⟩\ndef more : Nat := 5\nend Lib\n"})
    assert report.verdict == "rejected" and builds(runner) == 1
    found = report.details["duplicate_names"]
    assert found["stage"] == "after_build" and found["before_lean"]["files"] == 1
    assert found["duplicates"] == [{"name": "Lib.instInhabitedBool", "declarations": [
        {"module": "Lib.A", "where": "library", "path": "Lib/A.lean", "unnamed_instances": [3]},
        {"module": "Lib.B", "where": "batch", "path": "Lib/B.lean", "unnamed_instances": [2]}]}]
    assert ("- `Lib.instInhabitedBool`: Lib/A.lean (in the Library; its instance without a name at line 3); "
            "Lib/B.lean (this batch; its instance without a name at line 2)") in report.details["reason"]
    assert "read from the compiled modules after the build" in report.details["reason"]
    # The Integrator is told nothing of the Library's duplicates elsewhere, nor every clash read.
    assert "elsewhere" not in found and "clashes" not in found["read"]


async def test_the_librarys_own_duplicates_do_not_fail_a_batch(build_case, lean_service, caplog):
    lean_service.runner = FakeRunner(module_names=NAMED)
    await indexed(build_case, "head", LIBRARY, NAMED)
    caplog.set_level(logging.INFO, logger="formal_geyser.plugin")
    # A new file, and an edit of a file that already clashed, leaving that clash as it was.
    report = await validate(build_case, "head", {
        **LIBRARY, "Lib/C.lean": LIBRARY["Lib/C.lean"].replace("2", "3"), "Lib/E.lean": "def Lib.extra : Nat := 6\n"})
    assert report.verdict == "accepted", report.details.get("reason")
    assert report.details["duplicate_names"]["duplicates"] == []
    assert "1 elsewhere in the Library" in caplog.text
    # The operator finds them in the index of the tree just built (formalizectl duplicate-names).
    root = build_case[0].state_dir / "lake" / "names"
    [index] = sorted(root.glob("*/trees/*.sqlite3"), key=lambda path: path.stat().st_mtime)[-1:]
    with name_index.open_index(index) as opened:
        assert opened.clashes() == {"Lib.instInhabitedBool": ["Lib.A", "Lib.C"]}


async def test_a_batch_that_adds_a_declarer_to_an_old_duplicate_fails(build_case, lean_service):
    named = {**NAMED, "Lib.F": ([], ["Lib.instInhabitedBool"])}
    lean_service.runner = FakeRunner(module_names=named)
    await indexed(build_case, "head", LIBRARY, NAMED)
    report = await validate(build_case, "head", {
        **LIBRARY, "Lib/F.lean": "namespace Lib\nlocal instance : Inhabited Bool := ⟨true⟩\nend Lib\n"})
    assert report.verdict == "rejected"
    [duplicate] = report.details["duplicate_names"]["duplicates"]
    assert [item["module"] for item in duplicate["declarations"]] == ["Lib.A", "Lib.C", "Lib.F"]


async def test_without_an_index_a_clash_is_the_batchs_when_it_changes_one_of_its_modules(build_case, lean_service):
    hub = build_case[0]
    hub.library["head"] = tree(hub, LIBRARY)  # A Library no Integrator build has read yet.
    lean_service.runner = runner = FakeRunner(module_names=NAMED)
    report = await validate(build_case, "head", {**LIBRARY, "Lib/E.lean": "def Lib.extra : Nat := 6\n"})
    assert report.verdict == "accepted", report.details.get("reason")
    assert report.details["duplicate_names"]["library_index"] == "none recorded for this Library"
    runner.module_names = {**NAMED, "Lib.G": ([], ["Lib.instInhabitedBool"])}
    report = await validate(build_case, "head", {**LIBRARY, "Lib/G.lean": "local instance : Inhabited Bool := ⟨true⟩\n"})
    assert report.verdict == "rejected"


async def test_a_module_the_batch_does_not_change_can_be_renamed_into_a_clash(build_case, lean_service):
    files = {"Lib/A.lean": "def Lib.a : Nat := 1\n", "Lib/U.lean": "import Lib.A\n", "Lib/X.lean": "def Lib.x : Nat := 1\n"}
    await indexed(build_case, "head", files, {"Lib.A": ([], ["Lib.instInhabitedBool"]),
                                              "Lib.U": ([], ["Lib.instInhabitedBool_1"]),
                                              "Lib.X": ([], ["Lib.instInhabitedBool_2"])})
    # The batch changes A, which U imports; Lean then names U's instance `_2`, as X's is named.
    lean_service.runner = FakeRunner(module_names={
        "Lib.A": ([], ["Lib.instInhabitedBool", "Lib.instInhabitedBool_1"]),
        "Lib.U": ([], ["Lib.instInhabitedBool_2"]), "Lib.X": ([], ["Lib.instInhabitedBool_2"])})
    report = await validate(build_case, "head", {**files, "Lib/A.lean": "def Lib.a : Nat := 2\n"})
    assert report.verdict == "rejected"
    [duplicate] = report.details["duplicate_names"]["duplicates"]
    assert duplicate["name"] == "Lib.instInhabitedBool_2"
    assert {item["where"] for item in duplicate["declarations"]} == {"library"}
    assert duplicate_names.RENAMED in report.details["reason"]


async def test_a_name_a_dependency_declares_is_a_duplicate_before_lean(build_case, lean_service, tmp_path):
    # The toolchain's library of this environment holds Init.Data (its compiled output only).
    library = tmp_path / "lib" / "lean" / "Init"
    library.mkdir(parents=True)
    (library / "Data.olean").write_bytes(b"")
    lean_service.runner = runner = FakeRunner(module_names={"Init.Data": ([], ["Nat.double"])})
    # The first Integrator build in this environment lists the dependencies' names once.
    await published(build_case, "head", LIBRARY)
    assert [request["list_dependencies"] for request in runner.name_requests] == [True]
    assert "Init.Data" in runner.name_requests[0]["dependencies"]
    jobs = len(lean_service.specs)
    report = await validate(build_case, "head", {**LIBRARY, "Lib/H.lean": "def Nat.double (n : Nat) : Nat := n + n\n"})
    assert report.verdict == "rejected" and len(lean_service.specs) == jobs
    [duplicate] = report.details["duplicate_names"]["duplicates"]
    assert duplicate["declarations"][1] == {"module": "Init.Data", "where": "dependency"}
    assert "Init.Data (a dependency)" in report.details["reason"]


async def test_two_declarations_that_may_be_theorems_are_left_to_lean(build_case, lean_service):
    await indexed(build_case, "head", {**LIBRARY, "Lib/T.lean": "theorem Lib.same : True := trivial\n"},
                  {**NAMED, "Lib.T": (["Lib.same"], [])})
    # The same theorem twice is one declaration to Lean's import: the compiled modules decide.
    lean_service.runner = FakeRunner(module_names={**NAMED, "Lib.T": (["Lib.same"], []), "Lib.S": (["Lib.same"], [])})
    report = await validate(build_case, "head", {**LIBRARY, "Lib/T.lean": "theorem Lib.same : True := trivial\n",
                                                 "Lib/S.lean": "theorem Lib.same : True := by trivial\n"})
    assert report.verdict == "accepted", report.details.get("reason")


async def test_names_that_cannot_be_read_make_the_batch_unavailable(build_case, lean_service):
    lean_service.runner = FakeRunner(names_exit_code=3)
    hub = build_case[0]
    hub.library["head"] = tree(hub, {})
    report = await validate(build_case, "head", LIBRARY)
    assert report.verdict == "unavailable"
    assert report.details["reason"].startswith("The names of the compiled modules could not be read")
    # Not a definitive result: asking again runs the check again.
    result = {"doctor": {"ok": True}, "compilation": {"ok": True}, "inspections": [],
              "names": {"ok": False, "unreadable_output": True}}
    assert not definitive(result) and definitive({**result, "names": {"ok": True, "clashes": []}})


async def test_the_check_can_be_turned_off(build_case, lean_service):
    hub = build_case[0]
    hub.config = SimpleNamespace(integrator=SimpleNamespace(duplicate_names=False))
    lean_service.runner = runner = FakeRunner(module_names=NAMED)
    hub.library["head"] = tree(hub, LIBRARY)
    report = await validate(build_case, "head", {**LIBRARY, "Lib/B.lean": "def Lib.shared : Nat := 3\n"})
    assert report.verdict == "accepted" and "duplicate_names" not in report.details
    assert not runner.name_requests and not lean_service.specs[-1].request.names


def test_the_switch_is_on_unless_the_project_turns_it_off():
    from formal_geyser.coordination.models import ProjectConfig, RoleModelConfig

    assert ProjectConfig().integrator.duplicate_names
    given = ProjectConfig(integrator=RoleModelConfig(model="model-a"))  # As the reviewers' choices are given.
    assert given.integrator.model == "model-a" and given.integrator.duplicate_names
    assert not ProjectConfig.model_validate({"integrator": {"duplicate_names": False}}).integrator.duplicate_names


def test_only_a_check_that_reads_names_changes_its_identity(build_case):
    spec = {"kind": "check", "lane": "integrator", "owner": "integrator", "label": "Integrated Library",
            "request": {"environment": {"name": "e"}, "blobs": "/b", "snapshot": "s", "modules": ["A"]}}
    plain = JobSpec.model_validate(spec)
    reading = JobSpec.model_validate({**spec, "request": {**spec["request"], "names": True}})
    from formal_geyser.coordination.storage import digest
    from formal_geyser.lake_build import RECIPE_VERSION, REPLAY_VERSION
    from formal_geyser.lean_service.executor import EXECUTOR_VERSION
    from formal_geyser.registry import file_sha256
    from formal_geyser.tooling import replay_helper
    helpers = replay_helper().parent
    # A check without names keeps the identity it had before names were read: its result is reused.
    assert content_key(plain) == digest({
        "executor": EXECUTOR_VERSION, "recipe": RECIPE_VERSION, "replay": REPLAY_VERSION,
        "environment": {"name": "e"}, "snapshot": "s", "modules": ["A"], "kernel_replay": True, "inspections": [],
        "helpers": {name: file_sha256(helpers / name) for name in ("KernelReplay.lean", "Inspect.lean")}})
    assert content_key(reading) != content_key(plain)
    with pytest.raises(ValueError, match="frozen snapshot"):
        CheckRequest.model_validate({"environment": {}, "blobs": "/b", "directory": "/d", "modules": ["A"],
                                     "names": True})


def test_check_before_lean_skips_modules_the_batch_recompiles(tmp_path, build_case):
    hub = build_case[0]
    root = tmp_path / "names"
    base_files = {"Lib/A.lean": "def Lib.a : Nat := 1\n", "Lib/U.lean": "import Lib.A\n",
                  "Lib/Old.lean": "def Lib.gone : Nat := 1\n"}
    base = entries(hub, tree(hub, base_files))
    tree_files = {item["path"]: item["sha256"] for item in base}
    output, request = helper_output(tmp_path, {"Lib.A": ([], ["Lib.a"]), "Lib.U": ([], ["Lib.instFoo"]),
                                               "Lib.Old": ([], ["Lib.gone"])})
    name_index.record_names(output, request, str(root), name_index.tree_key(tree_files), None)
    final = entries(hub, tree(hub, {"Lib/A.lean": "def Lib.a : Nat := 1\ndef Lib.instFoo : Nat := 2\n",
                                    "Lib/U.lean": "import Lib.A\n", "Lib/New.lean": "def Lib.gone : Nat := 3\n"}))
    # U imports A, which the batch changes: U's compiled names may change, so they are not
    # compared; Old is removed. The check after the build reads them as compiled.
    found = duplicate_names.check_before_lean(hub.blobs, base, final, root)
    assert found["duplicates"] == [] and found["files"] == 2
    assert found["dependency_index"] == "none recorded for this environment"


async def test_the_operator_can_index_the_published_library_first(build_case, lean_service, monkeypatch):
    from formal_geyser.maintenance import index_library_names
    from tests.conftest import FakeRepository

    hub = build_case[0]
    hub.library["head"] = tree(hub, LIBRARY)
    monkeypatch.setattr(FakeRepository, "head", lambda self: "head", raising=False)
    lean_service.runner = FakeRunner(module_names=NAMED)
    lean_service.config.replay_name_index = False
    indexed_now = await index_library_names(hub, "environment-1")
    assert indexed_now["ok"] and indexed_now["duplicate_names"] == 1 and indexed_now["index"]["tree"] == "written"
    spec = lean_service.specs[-1]
    assert (spec.lane, spec.owner, spec.blocking, spec.request.names) == ("official", "operator", False, True)
    assert not spec.request.kernel_replay and not lean_service.runner.replays
    # The first batch is now compared with the Library, before Lean and after the build.
    report = await validate(build_case, "head", {**LIBRARY, "Lib/C.lean": LIBRARY["Lib/C.lean"].replace("2", "3")})
    assert report.verdict == "accepted", report.details.get("reason")
    assert report.details["duplicate_names"]["library_index"] == "read"
    assert report.details["duplicate_names"]["before_lean"]["library_index"] == "read"


def test_the_reason_lists_at_most_some_duplicates():
    finding = {"stage": "after_build", "duplicates": [
        {"name": f"n{index}", "declarations": [{"module": "A", "where": "batch", "path": "A.lean"},
                                               {"module": "B", "where": "library", "path": "B.lean"}],
         **({"derived": 3} if index == 0 else {})} for index in range(duplicate_names.LISTED + 5)]}
    text = duplicate_names.reason(finding)
    assert text.count("\n- `") == duplicate_names.LISTED and "and 5 more" in text
    assert "with 3 names Lean derives from it" in text
    assert f"{duplicate_names.LISTED + 5} names would be declared" in text
    json.dumps(finding)  # Details are JSON.
