"""A batch's edits of modules the Library already has, counted before Lean (rebuild_cost,
LeanPlugin.validate_final_tree). No Lean runs here: the builds are FakeRunner's.
"""
from __future__ import annotations

from types import SimpleNamespace

from formal_geyser import rebuild_cost
from formal_geyser.batch_validation import validate_batch
from formal_geyser.coordination.models import ProjectConfig
from formal_geyser.coordination.runtime.integrator import integrator_operations
from formal_geyser.plugin import LeanPlugin
from tests.test_duplicate_names import builds, entries, tree

# Base at the bottom: Mid imports it and five modules import Mid. Side has one module behind it.
LIBRARY = {"Lib/Base.lean": "def Lib.base : Nat := 1\n",
           "Lib/Mid.lean": "import Lib.Base\ndef Lib.mid : Nat := Lib.base\n",
           **{f"Lib/U{index}.lean": f"import Lib.Mid\ndef Lib.u{index} : Nat := Lib.mid\n" for index in range(5)},
           "Lib/Side.lean": "def Lib.side : Nat := 2\n",
           "Lib/Leaf.lean": "import Lib.Side\ndef Lib.leaf : Nat := Lib.side\n"}
HELPER = "def Lib.helper : Nat := 7\n"
NEW = {"Lib/New.lean": "import Lib.Base\ndef Lib.new : Nat := Lib.helper\n"}


def limited(hub, limit: int) -> None:
    """The project's limit, with the check of duplicate names off: these rounds read no names."""
    hub.config = SimpleNamespace(integrator=SimpleNamespace(duplicate_names=False, rebuild_limit=limit))


async def validate(case, files: dict[str, str], paths: list[str], rebuild: list[str] | None = None):
    """The final validation of a batch prepared on the Library `LIBRARY` whose tree is `files`
    and whose one contribution changes `paths`."""
    hub, task, artifact = case
    hub.library["head"] = tree(hub, LIBRARY)
    final = tree(hub, files)
    item = {"task": task, "artifact": {**artifact, "snapshot": final, "integration_base_commit": "head"},
            "selected_paths": paths}
    return await LeanPlugin().validate_final_tree(hub, [item], final, **({"rebuild": rebuild} if rebuild else {}))


def test_an_edit_counts_the_librarys_modules_behind_it(build_case):
    hub = build_case[0]
    base = entries(hub, tree(hub, LIBRARY))
    final = entries(hub, tree(hub, {
        **{path: text for path, text in LIBRARY.items() if path != "Lib/Leaf.lean"}, **NEW,
        "Lib/Base.lean": LIBRARY["Lib/Base.lean"] + HELPER,
        "Lib/Side.lean": "def Lib.side : Nat := 3\n",
        "Lib/U0.lean": LIBRARY["Lib/U0.lean"] + "def Lib.more : Nat := 1\n",
        "Lib/Other.lean": "import Lib.Side\n"}))
    found = rebuild_cost.check(hub.blobs, base, final, {"Lib/Side.lean": ["c-1"], "Lib/New.lean": ["c-1"]}, 3)
    # Base, Mid and the five modules that import Mid; the new module that imports Base is no
    # module of the Library yet. Side has only itself behind it now, and U0 only itself.
    assert found["over"] == [{"path": "Lib/Base.lean", "module": "Lib.Base", "modules": 7, "contributions": [],
                              "added_lines": 1, "removed_lines": 0}]
    assert (found["edited"], found["rebuilt"], found["limit"], found["accepted"]) == (3, 8, 3, [])
    # A file the Integrator keeps by name is listed apart.
    kept = rebuild_cost.check(hub.blobs, base, final, {}, 3, ["Lib/Base.lean"])
    assert kept["over"] == [] and [entry["path"] for entry in kept["accepted"]] == ["Lib/Base.lean"]
    # Under the limit, and with the check off, nothing is listed.
    assert rebuild_cost.check(hub.blobs, base, final, {}, 7)["over"] == []
    off = rebuild_cost.check(hub.blobs, base, final, {}, 0)
    assert (off["over"], off["rebuilt"], off["edited"]) == ([], 0, 3)
    # A batch that only adds modules edits nothing.
    added = rebuild_cost.check(hub.blobs, base, entries(hub, tree(hub, {**LIBRARY, **NEW})), {}, 3)
    assert (added["edited"], added["rebuilt"], added["over"]) == (0, 0, [])


def test_the_reason_says_whose_edit_it_is_and_how_to_keep_it():
    own = {"path": "Lib/Base.lean", "module": "Lib.Base", "modules": 12237, "contributions": [],
           "added_lines": 7, "removed_lines": 0}
    theirs = {"path": "Lib/Deep.lean", "module": "Lib.Deep", "modules": 1300, "contributions": ["c-1", "c-2"]}
    text = rebuild_cost.reason({"limit": 1000, "rebuilt": 12631, "over": [own, theirs]})
    assert text.startswith("Edits of modules the Library already has, counted before Lean ran (nothing was built): "
                           "2 have more than 1000 modules of the Library behind each of them.")
    assert "would compile 12631 modules of the Library again" in text
    assert ("- `Lib/Base.lean`: 12237 modules of the Library behind it; the edit adds 7 and removes 0 lines; "
            "your own edit: no contribution of the batch changes this file") in text
    assert "- `Lib/Deep.lean`: 1300 modules of the Library behind it; changed by contributions c-1, c-2" in text
    assert '`{"rebuild": ["Lib/Base.lean"]}`' in text and "into a new module" in text
    one = rebuild_cost.reason({"limit": 5, "rebuilt": 9, "over": [theirs]})
    assert "1 has more than 5 modules of the Library behind it." in one
    many = rebuild_cost.reason({"limit": 5, "rebuilt": 9, "over": [own] * (rebuild_cost.LISTED + 2)})
    assert many.count("- `Lib/Base.lean`") == rebuild_cost.LISTED and "- and 2 more" in many


async def test_an_integrators_own_edit_of_a_widely_imported_module_ends_the_round_before_lean(build_case, lean_service):
    hub = build_case[0]
    limited(hub, 3)
    jobs, compiled = len(lean_service.specs), builds(lean_service.runner)
    files = {**LIBRARY, **NEW, "Lib/Base.lean": LIBRARY["Lib/Base.lean"] + HELPER}
    report = await validate(build_case, files, ["Lib/New.lean", "Lib/New.md"])
    assert report.verdict == "rejected"
    assert len(lean_service.specs) == jobs and builds(lean_service.runner) == compiled  # No Lean job.
    found = report.details["rebuild"]
    assert [(entry["path"], entry["modules"], entry["contributions"]) for entry in found["over"]] == [
        ("Lib/Base.lean", 7, [])]
    assert "your own edit" in report.details["reason"] and "Lib/Base.lean" in report.details["reason"]
    # The same helper in a new module: nothing of the Library is edited, and the round builds.
    apart = {**LIBRARY, "Lib/Helper.lean": HELPER, "Lib/New.lean": "import Lib.Helper\ndef Lib.new : Nat := Lib.helper\n"}
    report = await validate(build_case, apart, ["Lib/New.lean", "Lib/New.md", "Lib/Helper.lean", "Lib/Helper.md"])
    assert report.verdict == "accepted", report.details.get("reason")
    assert report.details["rebuild"]["over"] == [] and report.details["rebuild"]["edited"] == 0


async def test_an_edit_named_in_rebuild_is_kept_and_recorded(build_case, lean_service, caplog):
    hub = build_case[0]
    limited(hub, 3)
    files = {**LIBRARY, **NEW, "Lib/Base.lean": LIBRARY["Lib/Base.lean"] + HELPER}
    paths = ["Lib/New.lean", "Lib/New.md", "Lib/Base.lean"]
    # A contribution's own edit is refused as well, and named as that contribution's.
    report = await validate(build_case, files, paths)
    assert report.verdict == "rejected" and "changed by contribution build-1" in report.details["reason"]
    # A name that is not one of the listed files keeps nothing.
    assert (await validate(build_case, files, paths, ["Lib/Mid.lean"])).verdict == "rejected"
    with caplog.at_level("INFO", logger="formal_geyser.plugin"):
        report = await validate(build_case, files, paths, ["Lib/Base.lean"])
    assert report.verdict == "accepted", report.details.get("reason")
    assert report.details["rebuild"]["over"] == []
    assert [entry["path"] for entry in report.details["rebuild"]["accepted"]] == ["Lib/Base.lean"]
    assert "kept by name: Lib/Base.lean (7)" in caplog.text


async def test_the_check_is_for_batch_rounds_and_can_be_turned_off(build_case, lean_service):
    hub, task, artifact = build_case
    files = {**LIBRARY, **NEW, "Lib/Base.lean": LIBRARY["Lib/Base.lean"] + HELPER}
    limited(hub, 0)
    report = await validate(build_case, files, ["Lib/New.lean"])
    assert report.verdict == "accepted" and "rebuild" not in report.details
    # An operator's edit of the Library names no contributions' paths: it is not counted.
    limited(hub, 3)
    final = tree(hub, files)
    item = {"task": task, "artifact": {**artifact, "snapshot": final, "integration_base_commit": "head"}}
    report = await LeanPlugin().validate_final_tree(hub, [item], final)
    assert report.verdict == "accepted" and "rebuild" not in report.details


async def test_batch_validate_passes_the_kept_files_on_only_when_they_are_given():
    seen = []

    class Plugin:
        async def validate_final_tree(self, hub, items, snapshot_sha, **kwargs):
            seen.append(kwargs)
            return SimpleNamespace(model_dump=lambda mode: {"verdict": "accepted", "details": {}})

    items = [{"artifact": {"id": "a", "kind": "lean.proof"}, "task": {"contract": {"acceptance_policy": "p"}}}]
    await validate_batch(Plugin(), None, items, "s")
    await validate_batch(Plugin(), None, items, "s", rebuild=[])
    reports = await validate_batch(Plugin(), None, items, "s", rebuild=["Lib/Base.lean"])
    assert seen == [{}, {}, {"rebuild": ["Lib/Base.lean"]}] and reports["a"]["policy"] == "p"


def test_the_limit_and_the_argument_are_declared():
    assert ProjectConfig().integrator.rebuild_limit == 1000
    assert ProjectConfig.model_validate({"integrator": {"rebuild_limit": 0}}).integrator.rebuild_limit == 0
    [validate] = [spec for spec in integrator_operations() if spec["name"] == "taskhub_batch_validate"]
    schema = validate["inputSchema"]
    assert schema["properties"]["rebuild"]["type"] == "array" and schema["required"] == []
