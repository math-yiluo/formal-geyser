"""The index of the names compiled modules declare (name_index); no Lean runs here."""
from __future__ import annotations

import json
import os
import time
from pathlib import Path

import pytest

from formal_geyser import name_index
from formal_geyser.coordination.storage import BlobStore, digest
from formal_geyser.lean_service.executor import _lean_paths


def helper_output(tmp_path: Path, modules: dict, *, dependencies: dict | None = None, clashes=(),
                  listed: bool = False, complete: bool = True) -> tuple[str, str]:
    """A names helper request and result (lean_tools/ModuleNames.lean) as files."""
    request = tmp_path / "request.json"
    request.write_text(json.dumps({"modules": list(modules), "dependencies": list(dependencies or {}),
                                   "list_dependencies": listed}), encoding="utf-8")
    lines = [{"module": module, "theorems": theorems, "others": others}
             for module, (theorems, others) in modules.items()]
    if listed:
        lines += [{"dependency": module, "theorems": theorems, "others": others}
                  for module, (theorems, others) in (dependencies or {}).items()]
    lines += [{"clash": name, "modules": found} for name, found in clashes]
    if complete:
        lines.append({"protocol": name_index.NAMES_PROTOCOL, "verdict": "read", "modules": len(modules),
                      "dependencies": len(dependencies or {}), "clashes": len(clashes),
                      "names": sum(len(a) + len(b) for a, b in modules.values())})
    output = tmp_path / "result.jsonl"
    output.write_text("".join(json.dumps(line) + "\n" for line in lines), encoding="utf-8")
    return str(output), str(request)


def test_a_tree_key_is_the_sources_digest_the_lean_service_computes():
    files = {"A/B.lean": "1" * 64, "A/B.md": "2" * 64, "lakefile.lean": "3" * 64, ".hidden/X.lean": "4" * 64,
             "C.lean": "5" * 64}
    # executor.prepared_sources: digest({path: sha256(body)}) over the Lean paths it builds.
    expected = digest({path: files[path] for path in _lean_paths(sorted(files))})
    assert name_index.tree_key(files) == expected
    assert name_index.lean_sources(files) == _lean_paths(files)


def test_recorded_names_are_found_by_name_and_clashes_are_kept(tmp_path):
    root = tmp_path / "names"
    output, request = helper_output(
        tmp_path, {"Lib.A": (["Lib.thm"], ["instFoo", "Lib.S", "Lib.S.mk", "Lib.S.rec"]),
                   "Lib.B": ([], ["instFoo", "Lib.S", "Lib.S.mk", "Lib.S.rec", "Lib.other"])},
        dependencies={"Mathlib.X": ([], ["Mathlib.x"]), "Mathlib.Y": ([], ["Mathlib.x"])},
        clashes=[("instFoo", ["Lib.A", "Lib.B"]), ("Lib.S", ["Lib.A", "Lib.B"]), ("Lib.S.mk", ["Lib.A", "Lib.B"]),
                 ("Lib.S.rec", ["Lib.A", "Lib.B"]), ("Mathlib.x", ["Mathlib.X", "Mathlib.Y"])], listed=True)
    summary = name_index.record_names(output, request, str(root), "tree-1", "snapshot-1")
    # A structure declared twice brings its constructor and recursor twice: one entry, two derived.
    assert summary["clashes"] == [{"name": "Lib.S", "modules": ["Lib.A", "Lib.B"], "derived": 2},
                                  {"name": "instFoo", "modules": ["Lib.A", "Lib.B"]}]
    assert summary["dependency_clashes"] == 1  # Among dependencies only: no module of the tree.
    assert summary["index"] == {"tree": "written", "dependencies": "written"}
    with name_index.open_index(name_index.tree_path(root, "tree-1")) as index:
        assert index.declarers("instFoo") == [("Lib.A", False), ("Lib.B", False)]
        assert index.declarers("Lib.thm") == [("Lib.A", True)]
        assert index.declarers("missing") == []
        assert index.clash("Lib.S.mk") == ["Lib.A", "Lib.B"] and index.clash("Mathlib.x") is None
        assert index.meta()["snapshot"] == "snapshot-1" and index.meta()["modules"] == 2
    with name_index.open_index(name_index.dependency_path(root)) as dependencies:
        assert dependencies.declarers("Mathlib.x") == [("Mathlib.X", False), ("Mathlib.Y", False)]


def test_an_incomplete_or_unknown_result_is_refused(tmp_path):
    output, request = helper_output(tmp_path, {"A": ([], ["a"])}, complete=False)
    with pytest.raises(ValueError, match="incomplete"):
        name_index.record_names(output, request, str(tmp_path / "names"), "t", None)
    output, request = helper_output(tmp_path, {"A": ([], ["a"])})
    Path(output).write_text('{"surprise": 1}\n' + Path(output).read_text(encoding="utf-8"), encoding="utf-8")
    with pytest.raises(ValueError, match="unknown line"):
        name_index.record_names(output, request, str(tmp_path / "names"), "t", None)
    assert not (tmp_path / "names" / "trees" / "t.sqlite3").exists()


def test_fold_keeps_names_whose_prefix_clashes_between_other_modules():
    folded = name_index.fold({"N.S": ["A", "B"], "N.S.mk": ["A", "B"], "N.S.mk.inj": ["A", "B"],
                              "N.S.extra": ["A", "C"], "N.«a.b»": ["A", "B"], "N.«a.b».c": ["A", "B"]})
    assert folded == [{"name": "N.S", "modules": ["A", "B"], "derived": 2},
                      {"name": "N.S.extra", "modules": ["A", "C"]},
                      {"name": "N.«a.b»", "modules": ["A", "B"], "derived": 1}]
    assert name_index.name_parts("N.«a.b».c") == ["N", "«a.b»", "c"]
    assert name_index.internal("N._private.x") and not name_index.internal("N.x_1")


def test_old_tree_indexes_go_and_the_one_read_last_stays(tmp_path):
    root = tmp_path / "names"
    for number in range(name_index.KEPT_TREES + 2):
        output, request = helper_output(tmp_path, {"A": ([], [f"a{number}"])})
        name_index.record_names(output, request, str(root), f"tree-{number}", None)
        stamp = time.time() - 1000 + number
        os.utime(name_index.tree_path(root, f"tree-{number}"), (stamp, stamp))
        if number == 1:
            # The Library's index, which the next check before Lean reads, so it stays.
            index = name_index.open_index(name_index.tree_path(root, "tree-1"), touch=True)
            assert index is not None
            index.__exit__()
    kept = sorted(path.stem for path in (root / "trees").glob("*.sqlite3"))
    assert len(kept) == name_index.KEPT_TREES and "tree-1" in kept and "tree-0" not in kept


def test_dependency_modules_come_from_the_manifests_and_the_toolchains_libraries(tmp_path):
    blobs = BlobStore(tmp_path / "blobs")
    manifest = blobs.put_json({"files": [{"path": "Mathlib/Algebra/Group.olean", "sha256": "0" * 64},
                                         {"path": "Mathlib/Algebra/Group.ilean", "sha256": "0" * 64},
                                         {"path": "Mathlib.olean", "sha256": "0" * 64}]})
    library = tmp_path / "lib" / "lean"
    for relative in ("Init.olean", "Init/Core.olean", "Lean/Elab.olean", "Lean/Elab.olean.private",
                     "LakeMain.olean", "LeanChecker.olean", "Lake/Util.olean"):
        (library / relative).parent.mkdir(parents=True, exist_ok=True)
        (library / relative).write_bytes(b"")
    found = name_index.dependency_modules(str(blobs.root), {"library_roots": [{"manifest_sha256": manifest}]},
                                          str(library))
    # The toolchain's executables each declare `main` and are no library.
    assert found == ["Init", "Init.Core", "Lake.Util", "Lean.Elab", "Mathlib", "Mathlib.Algebra.Group"]


def test_the_operator_sees_the_latest_indexed_librarys_duplicates(tmp_path):
    root = tmp_path / ".task-based" / "objects" / "lake" / "names" / "env"
    output, request = helper_output(tmp_path, {"A": ([], ["x"]), "B": ([], ["x"])}, clashes=[("x", ["A", "B"])])
    name_index.record_names(output, request, str(root), "tree-1", "snapshot-1")
    found = name_index.library_duplicates(tmp_path)
    assert found["latest"]["duplicates"] == [{"name": "x", "modules": ["A", "B"]}]
    assert found["indexes"][0]["duplicate_names"] == 1 and found["indexes"][0]["snapshot"] == "snapshot-1"
    assert name_index.library_duplicates(tmp_path / "nowhere") == {"indexes": [], "latest": None}
    # `formalizectl duplicate-names` prints the same, reading the index alone.
    from typer.testing import CliRunner

    from formal_geyser.cli import app
    printed = CliRunner().invoke(app, ["--project", str(tmp_path), "duplicate-names"])
    assert printed.exit_code == 0 and json.loads(printed.stdout)["latest"]["duplicates"] == found["latest"]["duplicates"]
