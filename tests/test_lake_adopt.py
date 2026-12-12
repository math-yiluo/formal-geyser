"""Compiled outputs taken from an earlier build: which modules are approved, what the gate does
for them, and the comparison of the two builds' records afterwards."""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from formal_geyser.lake_adopt import ADOPT, approve, check_projects, record, verify
from formal_geyser.lean_service.executor import CheckRequest, JobSpec, content_key
from formal_geyser.lean_service.permits import GATE

SOURCES = {
    "Lib/A.lean": b"def a : Nat := 1\n",
    "Lib/B.lean": b"import Lib.A\nimport Mathlib.Logic.Basic\ndef b : Nat := a\n",
    "Lib/C.lean": b"module\n\npublic import Lib.B\n\npublic def c : Nat := b\n",
}
IMPORTS = {"Lib/A.lean": [], "Lib/B.lean": ["Lib.A", "Mathlib.Logic.Basic"], "Lib/C.lean": ["Lib.B"]}


def trace(source: Path, relative: str, *, package="Earlier", arguments="#[]", module=False, log=(),
          synthetic=False, changed=()) -> dict:
    """A trace as Lake 4.35 writes it for a module compiled from `source`."""
    name = relative[:-5].replace("/", ".")
    facet = "importArts" if module else "importAllArts"
    imports = []
    for imported in IMPORTS[relative]:
        imports.append([f"{imported} transitive imports ({'public' if module else 'legacy'})", f"through-{package}-{imported}"])
        imports.append([f"{imported}:{facet}", "arts-" + imported + ("-changed" if imported in changed else "")])
    outputs: dict = {"o": [name + "-olean"], "m": module, "i": name + "-ilean", "c": name + "-c"}
    if module:
        outputs.update(o=[name + "-olean", name + "-server", name + "-private"], r=name + "-ir", rs=name + "-sig")
    if name in changed:
        outputs["i"] = "another"
    return {"synthetic": synthetic, "schemaVersion": "2025-09-10", "outputs": outputs, "depHash": "d-" + package,
            "log": [{"message": f".> LEAN_PATH=/x lean {source}", "level": "trace"}, *log],
            "inputs": [["deps", [[f"{package}/Lib:extraDep", [[f"@{package}:extraDep", "06bb"]]], ["imports", imports]]],
                       ["libs", [["import dynlibs", "06bb"], ["module plugins", "06bb"]]],
                       ["Lean 4.35.0, commit eb6c", "407c"],
                       [str(source), "text-" + name],
                       ["options", "06bb"],
                       [f"isModule: {'true' if module else 'false'}", "760f"],
                       [f"Module.name: {name}", "6e41"],
                       [f"Package.id?: (some {package})", "91d0"],
                       [f"Module.leanArgs: {arguments}", "06bb"]]}


def built(project: Path, relative: str, body: bytes, *, source_directory=".", **options) -> None:
    """One module as an earlier Lake build leaves it in `project`."""
    module = body.startswith(b"module")
    source = project / source_directory / relative
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_bytes(body)
    base = project / ".lake/build/lib/lean" / relative[:-5]
    base.parent.mkdir(parents=True, exist_ok=True)
    parts = ["olean", "ilean", *(["olean.server", "olean.private", "ir", "ir.sig"] if module else [])]
    for part in parts:
        base.with_name(f"{base.name}.{part}").write_bytes(f"{relative} {part}".encode())
    intermediate = project / ".lake/build/ir" / (relative[:-5] + ".c")
    intermediate.parent.mkdir(parents=True, exist_ok=True)
    intermediate.write_bytes(f"{relative} c".encode())
    base.with_name(base.name + ".trace").write_text(json.dumps(trace(source, relative, module=module, **options)),
                                                    encoding="utf-8")


def earlier(tmp_path: Path, name="earlier", **options) -> Path:
    project = tmp_path / name
    for relative, body in SOURCES.items():
        built(project, relative, body, **options)
    return project


def test_modules_an_earlier_build_compiled_from_the_same_source_are_approved(tmp_path):
    project = earlier(tmp_path)
    adoption = approve([project], SOURCES, tmp_path / "approvals")
    assert adoption.summary() == {"projects": [str(project)], "modules": 3, "approved": 3, "refused": {}}
    approval = json.loads((tmp_path / "approvals/Lib/C.json").read_text(encoding="utf-8"))
    library = project / ".lake/build/lib/lean/Lib"
    assert approval == {"files": {
        "olean": str(library / "C.olean"), "olean.server": str(library / "C.olean.server"),
        "olean.private": str(library / "C.olean.private"), "ilean": str(library / "C.ilean"),
        "ir": str(library / "C.ir"), "ir.sig": str(library / "C.ir.sig"),
        "c": str(project / ".lake/build/ir/Lib/C.c")}}
    assert sorted(json.loads((tmp_path / "approvals/Lib/A.json").read_text(encoding="utf-8"))["files"]) == [
        "c", "ilean", "olean"]
    # Approvals are made anew each time: none of an earlier decision stays.
    assert approve([project], {"Lib/A.lean": SOURCES["Lib/A.lean"]}, tmp_path / "approvals").summary()["approved"] == 1
    assert not (tmp_path / "approvals/Lib/C.json").exists()


def test_a_module_is_compiled_when_its_source_or_a_module_it_imports_is_not_the_earlier_builds(tmp_path):
    project = earlier(tmp_path)
    sources = {**SOURCES, "Lib/B.lean": SOURCES["Lib/B.lean"] + b"-- edited\n", "Lib/New.lean": b"def n : Nat := 0\n"}
    adoption = approve([project], sources, tmp_path / "approvals")
    assert sorted(adoption.records) == ["Lib/A.lean"]
    assert adoption.refused == {"its source differs": 1, "a module it imports is not taken from the same build": 1,
                                "the earlier build has no record of it": 1}
    assert not (tmp_path / "approvals/Lib/B.json").exists() and not (tmp_path / "approvals/Lib/C.json").exists()


@pytest.mark.parametrize("spoil, reason", [
    (lambda project: built(project, "Lib/A.lean", SOURCES["Lib/A.lean"],
                           log=[{"message": "Lib/A.lean:1:0: declaration uses `sorry`", "level": "warning"}]),
     "the compiler spoke of sorry"),
    (lambda project: built(project, "Lib/A.lean", SOURCES["Lib/A.lean"], synthetic=True), "its record is not of a compile"),
    (lambda project: (project / ".lake/build/ir/Lib/A.c").unlink(), "not all of its outputs are there"),
    (lambda project: (project / ".lake/build/lib/lean/Lib/A.olean.server").write_bytes(b"unexpected"),
     "not all of its outputs are there"),
    (lambda project: (project / "Lib/A.lean").unlink(), "the earlier build has no source for it"),
    (lambda project: (project / ".lake/build/lib/lean/Lib/A.trace").write_text('{"synthetic": false, "log": [], "inputs": 3}'),
     "its record has another shape"),
])
def test_what_keeps_a_module_from_being_taken(tmp_path, spoil, reason):
    project = earlier(tmp_path)
    spoil(project)
    adoption = approve([project], SOURCES, tmp_path / "approvals")
    # What imports it is compiled too: it was compiled against the outputs that are not taken.
    assert not adoption.records and adoption.refused == {
        reason: 1, "a module it imports is not taken from the same build": 2}


def test_a_warning_that_is_not_of_sorry_does_not_keep_a_module_from_being_taken(tmp_path):
    project = earlier(tmp_path)
    built(project, "Lib/A.lean", SOURCES["Lib/A.lean"], log=[{"message": "unused variable `x`", "level": "warning"}])
    assert approve([project], SOURCES, tmp_path / "approvals").summary()["approved"] == 3


def test_sources_are_found_where_the_earlier_builds_lakefile_keeps_them_and_builds_are_tried_in_order(tmp_path):
    first = tmp_path / "first"
    built(first, "Lib/A.lean", SOURCES["Lib/A.lean"], source_directory="source")  # As this application's workspaces.
    (first / "lakefile.toml").write_text('name = "W"\nsrcDir = "source"\n', encoding="utf-8")
    second = tmp_path / "second"
    for relative, body in SOURCES.items():
        built(second, relative, body, source_directory="kept/library")
    (second / "lakefile.toml").write_text('name = "P"\n\n[[lean_lib]]\nname = "Lib"\nsrcDir = "kept/library"\n',
                                          encoding="utf-8")
    adoption = approve([first, second], SOURCES, tmp_path / "approvals")
    assert sorted(adoption.records) == ["Lib/A.lean"]
    # B and C are in the second build only, which compiled them against its own A.
    assert adoption.refused == {"a module it imports is not taken from the same build": 2}
    assert approve([second, first], SOURCES, tmp_path / "approvals").summary()["approved"] == 3
    with pytest.raises(ValueError, match="holds no Lake build"):
        check_projects([tmp_path / "nowhere"])
    assert check_projects([first]) == [first.resolve()]


def test_the_two_builds_records_are_compared_by_what_does_not_depend_on_the_workspace(tmp_path):
    project = earlier(tmp_path)
    adoption = approve([project], SOURCES, tmp_path / "approvals")
    library = tmp_path / "slot/.lake/build/lib/lean"

    def recorded(relative, **options):
        path = library / (relative[:-5] + ".trace")
        path.parent.mkdir(parents=True, exist_ok=True)
        new = trace(tmp_path / "slot/source" / relative, relative, package="TaskBasedValidation",
                    arguments="#[--json]", module=SOURCES[relative].startswith(b"module"), **options)
        # A library that is no package of the workspace leaves no entry among the imports.
        new["inputs"][0][1][1][1] = [item for item in new["inputs"][0][1][1][1] if not item[0].startswith("Mathlib.")]
        path.write_text(json.dumps(new), encoding="utf-8")

    for relative in SOURCES:
        recorded(relative)
    assert verify(adoption, library) == []
    recorded("Lib/C.lean", changed=["Lib.B"])  # Compiled against other outputs of the module it imports.
    assert verify(adoption, library) == ["Lib/C.lean"]
    recorded("Lib/C.lean")
    recorded("Lib/A.lean", changed=["Lib.A"])  # Its own outputs are not the ones the earlier build recorded.
    assert verify(adoption, library) == ["Lib/A.lean"]
    (library / "Lib/A.trace").unlink()  # A module the build did not reach.
    assert verify(adoption, library) == []
    (library / "Lib/B.trace").write_text("not a trace", encoding="utf-8")
    assert verify(adoption, library) == ["Lib/B.lean"]
    assert record({"inputs": [], "outputs": {}}, "Lib/A.lean", {"Lib.A"}) is None


def gate(arguments, approvals=None, compiler="exit 7"):
    lean = approvals.parent / "registered-lean"
    lean.write_text("#!/bin/sh\n" + compiler + "\n", encoding="utf-8")
    lean.chmod(0o755)
    environment = {"PATH": os.environ["PATH"], ADOPT: str(approvals)}
    return subprocess.run([sys.executable, "-I", "-S", str(GATE), str(lean), *arguments], env=environment,
                          capture_output=True, text=True, timeout=60)


@pytest.mark.skipif(os.name == "nt", reason="The gate locks its request as Linux and macOS do")
def test_the_gate_puts_an_approved_modules_outputs_in_place_and_compiles_any_other(tmp_path):
    project = earlier(tmp_path)
    approvals = tmp_path / "approvals"
    approve([project], SOURCES, approvals)
    slot = tmp_path / "slot"
    (slot / ".lake/build/ir/Lib").mkdir(parents=True)

    def arguments(name, c=True):
        setup = slot / f".lake/build/ir/Lib/{name}.setup.json"
        setup.write_text("{}", encoding="utf-8")
        return ["--json", str(slot / f"source/Lib/{name}.lean"), "-o", str(slot / f".lake/build/lib/lean/Lib/{name}.olean"),
                "-i", str(slot / f".lake/build/lib/lean/Lib/{name}.ilean"),
                *(["-c", str(slot / f".lake/build/ir/Lib/{name}.c")] if c else []), "--setup", str(setup), "--json"]

    done = gate(arguments("C"), approvals)
    assert done.returncode == 0 and done.stdout == done.stderr == ""
    library = slot / ".lake/build/lib/lean/Lib"
    assert sorted(path.name for path in library.iterdir()) == [
        "C.ilean", "C.ir", "C.ir.sig", "C.olean", "C.olean.private", "C.olean.server"]
    assert (library / "C.olean.private").read_bytes() == b"Lib/C.lean olean.private"
    assert (slot / ".lake/build/ir/Lib/C.c").read_bytes() == b"Lib/C.lean c"
    assert not (slot / ".lake/build/ir/Lib/C.setup.json").exists()  # Megabytes in a large project.
    # No approval: the registered compiler runs, with what Lake gave it.
    (approvals / "Lib/A.json").unlink()
    assert gate(arguments("A"), approvals).returncode == 7 and not (library / "A.olean").exists()
    assert (slot / ".lake/build/ir/Lib/A.setup.json").exists()
    # A compile that asks for other outputs than the earlier build kept is compiled.
    assert gate(arguments("B", c=False), approvals).returncode == 7 and not (library / "B.olean").exists()
    # An output that cannot be put in place leaves none behind.
    (project / ".lake/build/ir/Lib/B.c").unlink()
    assert gate(arguments("B"), approvals).returncode == 7
    assert not (library / "B.olean").exists() and not (library / "B.ilean").exists()
    assert not [path for path in library.iterdir() if path.name.startswith(".taking")]
    # Anything that is not a compile becomes the compiler at once.
    assert gate(["--githash"], approvals, compiler="echo registered").stdout == "registered\n"


def test_a_check_takes_compiled_outputs_only_into_a_frozen_snapshot(tmp_path):
    base = {"environment": {}, "blobs": str(tmp_path), "modules": ["Lib.A"]}
    project = str((tmp_path / "earlier").resolve())
    taking = CheckRequest(**base, snapshot="s" * 64, adopt=[project])
    plain = CheckRequest(**base, snapshot="s" * 64)
    assert taking.adopt == [project] and plain.adopt == []
    with pytest.raises(ValueError, match="frozen snapshot"):
        CheckRequest(**base, directory=str(tmp_path.resolve()), adopt=[project])
    with pytest.raises(ValueError, match="absolute paths"):
        CheckRequest(**base, snapshot="s" * 64, adopt=["earlier"])

    def key(request):
        return content_key(JobSpec(lane="official", owner="operator", label="Initial Library", request=request))
    assert key(taking) != key(plain) and key(plain) == key(CheckRequest(**base, snapshot="s" * 64))
