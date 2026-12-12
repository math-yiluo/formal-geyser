"""Real Lean target-inspection regressions (opt-in: FORMAL_GEYSER_TEST_LEAN)."""
import json
import os
import subprocess
from pathlib import Path

import pytest

import formal_geyser

HELPERS = Path(formal_geyser.__file__).resolve().parent / "lean_tools"
MODULES = {
    "A": "module\n@[expose] public def f : Nat → Nat\n  | 0 => 1\n  | n+1 => (n+1) * f n\n",
    "S": "module\npublic import A\n@[expose] public def Stmt : Prop := ∀ n, 0 < f n\n"
         "theorem baselineUse (n : Nat) : f (n+1) = (n+1) * f n := by rw [f.eq_def]\n",
    # Imports only A, so it realizes its own copy of `f.eq_def`.
    "Q": "module\npublic import A\n"
         "public theorem candidateUse (n : Nat) : f (n+1) = (n+1) * f n := by rw [f.eq_def]\n",
    "P": "module\npublic import S\npublic import Q\npublic theorem proof : Stmt := by\n  intro n\n"
         "  induction n with\n  | zero => decide\n"
         "  | succ n ih => rw [candidateUse]; exact Nat.mul_pos (Nat.succ_pos n) ih\n",
}


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    if not os.environ.get("FORMAL_GEYSER_TEST_LEAN"):
        pytest.skip("Set FORMAL_GEYSER_TEST_LEAN to run the real Lean helper regressions")
    lean = Path(os.environ["FORMAL_GEYSER_TEST_LEAN"]).resolve()
    root = tmp_path_factory.mktemp("lean-helpers")
    environment = {**os.environ, "LEAN_PATH": str(root)}
    for name, source in MODULES.items():
        (root / (name + ".lean")).write_text(source, encoding="utf-8")
        subprocess.run([str(lean), "-o", str(root / (name + ".olean")), str(root / (name + ".lean"))],
                       cwd=root, env=environment, check=True)
    return lean, root, environment


def run(built, helper, *args):
    lean, root, environment = built
    return subprocess.run([str(lean), "--run", str(HELPERS / helper), str(lean.parent.parent), *args],
                          cwd=root, env=environment, capture_output=True, text=True, encoding="utf-8")


def test_inspection_reports_findings_and_unloadable_environments(built):
    finding = run(built, "Inspect.lean", "P", "Missing.target")
    assert finding.returncode == 1 and "finding" in json.loads(finding.stdout)
    _, root, _ = built
    (root / "Q.olean").write_bytes(b"unreadable")
    unloadable = run(built, "Inspect.lean", "P", "proof")
    assert unloadable.returncode == 3 and "Environment unavailable" in unloadable.stderr


# Sibling modules under one root that never import each other:
# the same `local instance` in two of them, which Lean names alike (`instFooBool`; modules under
# different roots would get different suffixes), and `simp [f]` in both, which makes each generate
# `f.eq_1`. Run by hand with Lean 4.34.0, the helper wrote exactly this, importing
# T.NA and T.NB together failed ("environment already contains 'instFooBool' from T.NA"), and
# importing T.NP and T.NQ together did not.
NAME_MODULES = {
    "T.Base": "class Foo (α : Type) where x : Nat\ndef f (n : Nat) : Nat := n + 1\n",
    "T.NA": "import T.Base\nlocal instance : Foo Bool := ⟨1⟩\ntheorem tA : f 1 = 2 := by simp [f]\n",
    "T.NB": "import T.Base\nlocal instance : Foo Bool := ⟨2⟩\ntheorem tB : f 2 = 3 := by simp [f]\n",
    "T.NP": "import T.Base\nprivate local instance : Foo Nat := ⟨3⟩\n",
    "T.NQ": "import T.Base\nprivate local instance : Foo Nat := ⟨4⟩\n",
}


@pytest.fixture(scope="module")
def named(tmp_path_factory):
    if not os.environ.get("FORMAL_GEYSER_TEST_LEAN"):
        pytest.skip("Set FORMAL_GEYSER_TEST_LEAN to run the real Lean helper regressions")
    lean = Path(os.environ["FORMAL_GEYSER_TEST_LEAN"]).resolve()
    root = tmp_path_factory.mktemp("lean-names")
    (root / "T").mkdir()
    environment = {**os.environ, "LEAN_PATH": str(root)}
    for name, source in NAME_MODULES.items():
        stem = root / name.replace(".", "/")
        stem.with_suffix(".lean").write_text(source, encoding="utf-8")
        subprocess.run([str(lean), "--root", str(root), "-o", str(stem.with_suffix(".olean")),
                        str(stem.with_suffix(".lean"))], cwd=root, env=environment, check=True)
    return lean, root, environment


def test_module_names_reports_the_clashes_lean_import_refuses(named):
    _, root, _ = named
    request, output = root / "request.json", root / "names.jsonl"
    request.write_text(json.dumps({"modules": list(NAME_MODULES), "dependencies": ["Init.Prelude"],
                                   "list_dependencies": True}), encoding="utf-8")
    result = run(named, "ModuleNames.lean", str(request), str(output))
    assert result.returncode == 0, result.stderr
    lines = [json.loads(line) for line in output.read_text(encoding="utf-8").splitlines()]
    modules = {line["module"]: line for line in lines if "module" in line}
    assert set(modules) == set(NAME_MODULES)
    assert {"tA", "f.eq_1"} <= set(modules["T.NA"]["theorems"]) and "f.eq_1" in modules["T.NB"]["theorems"]
    assert not modules["T.NP"]["others"] and not modules["T.NQ"]["others"]  # Private: internal names.
    # Not `f.eq_1`: the same theorem twice is one declaration to Lean's import.
    assert [line for line in lines if "clash" in line] == [{"clash": "instFooBool", "modules": ["T.NA", "T.NB"]}]
    assert any(line.get("dependency") == "Init.Prelude" for line in lines)
    assert lines[-1]["verdict"] == "read" and lines[-1]["clashes"] == 1
    (root / "T" / "NQ.olean").write_bytes(b"unreadable")
    unreadable = run(named, "ModuleNames.lean", str(request), str(output))
    assert unreadable.returncode == 3 and "Environment unavailable" in unreadable.stderr
