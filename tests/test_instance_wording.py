"""Wording bound to one instance in Library files: what the check reads as a sign and what it leaves
to the reviewers, what a candidate and a batch are judged on, the order of the checks before Lean,
and the operator's listing (instance_wording, LeanPlugin, documentation_report).

The examples are forms such wording takes in Library files. No Lean runs:
FakeRunner answers every Lake and inspector call.
"""
from __future__ import annotations

import json
from types import SimpleNamespace

import pytest
from typer.testing import CliRunner

from formal_geyser.batch_validation import validate_batch
from formal_geyser.cli import app
from formal_geyser.coordination import instance_wording
from formal_geyser.coordination.instance_wording import (
    judge,
    library_listing,
    line_signs,
    reason,
    text_findings,
)
from formal_geyser.coordination.knowledge import documentation_report
from formal_geyser.plugin import LeanPlugin
from tests.conftest import FakeRunner, bundle
from tests.coordination.publication_helpers import new_hub

UUID = "0a1bd7fb-66c2-4dcc-a3c8-6619f6fa10b4"


@pytest.mark.parametrize("line,signs", [
    ("Author: Worker 1747.", ["author"]),
    ("Authors: Worker 12 and Worker 40.", ["author"]),
    ("Authors: Workers 12 and 40.", ["author"]),
    ("**Authors:** Worker 12, Worker 40.", ["author"]),
    ("Author: Worker 29 (Task 6012).", ["author", "task"]),
    (f"Author: Worker 5, task `{UUID}` (revision 2).", ["author", "id"]),
    ("Author: Worker 7. Builds on the following modules:", ["author"]),
    ("Authorship: Worker 3.", ["author"]),
    ("-- Author: Worker 7", ["author"]),
    ("The Lean proof and this explanation were written by Worker 56.", ["author"]),
    # The modification notice of a file ported under the Apache 2.0 licence: a credit too.
    ("Modified by Worker 110, 14 November 2026: extract M025.001, M025.012–016", ["author"]),
    ("Modifications by Worker 123 and Worker 484 (2026-11): extract the M168.008", ["author"]),
    ("Adapted by Worker 203 from NYLL commit", ["author"]),
    ("Worker 36's module `SaturatedSourceCategory` proves the comparison.", ["worker"]),
    ("The interface was agreed with Worker 385, who proves the converse.", ["worker"]),
    ("adapts Worker 56's published `foo`", ["worker"]),
    ("Reviewer 3 asked for the second case.", ["worker"]),
    ("staged by Worker 91 under Task 6012", ["worker", "task"]),
    ("Statement contribution to task 7298.", ["task"]),
    ("See Task #12 and Tasks 40 and 41.", ["task"]),
    (f"The request {UUID} was answered.", ["id"]),
    ("candidate 3f2a9c1b was deferred", ["id"]),
    ("/-- Supplied by task id `052750df` for the proof. -/", ["id"]),
])
def test_the_reliable_signs_are_found(line, signs):
    assert line_signs(line) == signs


@pytest.mark.parametrize("line", [
    # Ordinary words: mathematics and prose use them without a number after them.
    "The task of classifying supercuspidal representations reduces to the tame case.",
    "Each worker in the assignment problem takes one job; a reviewer of the paper noted a gap.",
    "In the second round of the induction the revision of the bound is sharper.",
    "Theorem 3.2 of [BH, §12] and Exercise 4 give the statement; see Lemma 12.",
    # A Mathlib header credits people, and a commit or a hash is a source's.
    "Authors: Kevin Buzzard, Johan Commelin",
    "Copyright (c) 2024 Kevin Buzzard. All rights reserved.",
    "Taken from Mathlib at commit 5ed29652ab3c1e2f4d7a8b9c0e1f2a3b4c5d6e7f.",
    "Its sha256 is 3f2a9c1b4e5d6a7b8c9d0e1f2a3b4c5d6e7f8091a2b3c4d5e6f708192a3b4c5d.",
    # A web address is a source's, ids in it included.
    f"The scan is at https://example.org/files/{UUID}.pdf (accessed 2026).",
    # Lean code: `Task` is a type.
    "def runAll (ts : List (Task Nat)) : Task (List Nat) := sorry_free ts",
    # The process told in words is the reviewers' to judge, not a pattern's.
    "The Integrator deferred this file; draft revision 2 is currently unclaimed.",
    "Carried over from the previous instance.",
])
def test_ordinary_text_and_what_reviewers_judge_are_not_signs(line):
    assert line_signs(line) == []


def test_findings_give_the_line_and_an_excerpt_around_the_sign():
    text = "# A page\n\nAuthor: Worker 1747.\n\n" + "x" * 300 + " Worker 12's lemma " + "y" * 300 + "\n"
    found = text_findings(text)
    assert [(item["line"], item["signs"]) for item in found] == [(3, ["author"]), (5, ["worker"])]
    assert found[0]["text"] == "Author: Worker 1747."
    excerpt = found[1]["text"]
    assert "Worker 12's lemma" in excerpt and excerpt.startswith("…") and excerpt.endswith("…")
    assert len(excerpt) <= instance_wording.EXCERPT + 2


def entries(blobs, files: dict[str, str]) -> list[dict[str, str]]:
    return [{"path": path, "sha256": blobs.put(text.encode())} for path, text in sorted(files.items())]


PAGE = "# The value\n\nAuthor: Worker 7.\n\nThe module `Lib.A` defines the value one.\n"


def test_a_change_is_judged_on_the_lines_it_writes(tmp_path):
    from formal_geyser.coordination.storage import BlobStore
    blobs = BlobStore(tmp_path / "blobs")
    base = entries(blobs, {"Lib/A.lean": "def a : Nat := 1\n", "Lib/A.md": PAGE,
                           "notes/ledger.md": "| Task 6012 | Worker 3 | proved |\n", "lakefile.toml": "# Task 1\n"})
    # A line added to a page that has an author line: only the new line is judged.
    edited = entries(blobs, {"Lib/A.lean": "def a : Nat := 1\n", "Lib/A.md": PAGE + "\nStaged under Task 6012.\n",
                             "notes/ledger.md": "| Task 6012 | Worker 3 | proved |\n", "lakefile.toml": "# Task 1\n"})
    found = judge(blobs, base, edited)
    assert found["files"] == 1 and found["earlier"] == 1
    assert found["lines"] == [{"path": "Lib/A.md", "line": 7, "signs": ["task"], "text": "Staged under Task 6012."}]
    # Moved, renamed or merged away: the lines it brings were already in the Library. A copy that
    # leaves the old file in place writes them anew.
    moved = entries(blobs, {"Lib/B/A.lean": "def a : Nat := 1\n", "Lib/B/A.md": PAGE,
                            "notes/ledger.md": "| Task 6012 | Worker 3 | proved |\n", "lakefile.toml": "# Task 1\n"})
    assert judge(blobs, base, moved) == {"files": 2, "lines": [], "earlier": 1}
    copied = entries(blobs, {"Lib/A.lean": "def a : Nat := 1\n", "Lib/A.md": PAGE, "Lib/B.lean": "def b : Nat := 2\n",
                             "Lib/B.md": PAGE, "notes/ledger.md": "| Task 6012 | Worker 3 | proved |\n",
                             "lakefile.toml": "# Task 1\n"})
    assert [line["path"] for line in judge(blobs, base, copied)["lines"]] == ["Lib/B.md"]
    # Only Lean and Markdown are read, and a removal writes nothing.
    other = entries(blobs, {"Lib/A.lean": "def a : Nat := 1\n", "Lib/A.md": PAGE, "lakefile.toml": "# Task 2\n"})
    assert judge(blobs, base, other) == {"files": 0, "lines": [], "earlier": 0}
    # A candidate is judged on its publication paths: the rest of its workspace stays out of the Library.
    scratch = entries(blobs, {**{item["path"]: blobs.get(item["sha256"]).decode() for item in base},
                              "scratch.md": "Worker 9 tried this.\n", "Lib/C.md": "Author: Worker 9.\n"})
    assert [line["path"] for line in judge(blobs, base, scratch, paths=["Lib/C.md"])["lines"]] == ["Lib/C.md"]


def test_the_reason_says_what_to_write_instead_and_lists_each_line():
    lines = [{"path": "Lib/A.md", "line": 3, "signs": ["author"], "text": "Author: Worker 7."},
             {"path": "Lib/B.lean", "line": 1, "signs": ["worker", "task"], "text": "-- Worker 36 under Task 6012"}]
    text = reason({"files": 2, "lines": lines, "earlier": 0}, "candidate")
    assert text.startswith("Wording bound to this instance in 2 lines that this candidate adds or changes in "
                           "Library files.")
    assert "delete it, or the credit within a sentence" in text and "the Library credits no worker" in text
    # The notice names the Library by its name: "this Library" says nothing in a file read elsewhere.
    assert "becomes `Modified in <name of the Library>, 14 November 2026: extract ...`" in text
    assert "this Library, 14 November" not in text
    assert "name the module, declaration or file itself (`the module X proves`)" in text
    assert "name the result by its Lean name or its source" in text
    assert "An id of" not in text  # Advice only for the signs present.
    assert "submit the corrected files again with `replaces`" in text and "in the introduction, messages" in text
    assert "Lines that were already in these files are not judged." in text
    assert "- Lib/A.md line 3 (author line or credit): Author: Worker 7." in text
    assert "- Lib/B.lean line 1 (worker or reviewer by number, task by number): -- Worker 36 under Task 6012" in text
    batch = reason({"files": 1, "lines": lines[:1] * 45, "earlier": 0}, "batch")
    assert "45 lines that this batch adds or changes" in batch and "`batch_resolve`" in batch
    assert batch.count("- Lib/A.md line 3") == instance_wording.LISTED
    assert "- and 5 more, listed in details.instance_wording." in batch


def candidate(case, markdown: str, *, lean: str = "-- Software metadata fixture only.\n") -> dict:
    """The proof candidate of `case` with its Markdown page (and Lean file) replaced, bound to its
    Library base and publication paths as a staged candidate is."""
    hub, _, artifact = case
    files = {item["path"]: item["sha256"] for item in hub.blobs.get_json(hub.library["base-commit"])["files"]}
    files.update({"Candidate.lean": hub.blobs.put(lean.encode()), "Candidate.md": hub.blobs.put(markdown.encode())})
    snapshot = hub.blobs.put_json({"files": [{"path": path, "sha256": sha} for path, sha in sorted(files.items())]})
    data = {**artifact["data"], "snapshot": snapshot,
            "bundle": bundle(hub, snapshot, "Candidate").model_dump(mode="json")}
    return {**artifact, "data": data, "snapshot": snapshot,
            "repository": {"required": True, "base_commit": "base-commit", "paths": ["Candidate.lean", "Candidate.md"],
                           "branch": "main"}}


async def test_a_candidate_is_refused_before_any_lean_job(proof_case, lean_service):
    hub, task, _ = proof_case
    lean_service.runner = runner = FakeRunner()
    report = await LeanPlugin().validate_candidate(hub, task, candidate(
        proof_case, "# The proof\n\nAuthor: Worker 1747.\n\nWorker 36's lemma closes the case.\n"))
    assert report.verdict == "rejected" and runner.calls == [] and lean_service.specs == []
    found = report.details["instance_wording"]
    assert [(line["path"], line["line"], line["signs"]) for line in found["lines"]] == [
        ("Candidate.md", 3, ["author"]), ("Candidate.md", 5, ["worker"])]
    assert report.details["reason"].startswith("Wording bound to this instance in 2 lines that this candidate")
    assert report.details["proof_accepted"] is False


async def test_the_source_scan_comes_first_and_clean_wording_goes_on_to_lean(proof_case, lean_service):
    hub, task, _ = proof_case
    lean_service.runner = runner = FakeRunner()
    holed = await LeanPlugin().validate_candidate(hub, task, candidate(
        proof_case, "Author: Worker 3.\n", lean="theorem target : True := sorry\n"))
    assert holed.verdict == "rejected" and "prohibited holes" in holed.details["reason"]
    assert "instance_wording" not in holed.details and runner.calls == []
    clean = await LeanPlugin().validate_candidate(hub, task, candidate(
        proof_case, "# The proof\n\nThe theorem `Candidate.target` proves `Baseline.target` (Lemma 3 of [BH]).\n"))
    assert "instance_wording" not in clean.details and runner.calls  # Lean ran.


async def test_a_candidate_without_a_recorded_base_or_with_the_check_off_is_not_judged(proof_case, lean_service):
    hub, task, _ = proof_case
    lean_service.runner = runner = FakeRunner()
    staged = candidate(proof_case, "Author: Worker 3.\n")
    unbound = {key: value for key, value in staged.items() if key != "repository"}
    assert "instance_wording" not in (await LeanPlugin().validate_candidate(hub, task, unbound)).details
    hub.config = SimpleNamespace(repository=SimpleNamespace(instance_wording=False))
    assert "instance_wording" not in (await LeanPlugin().validate_candidate(hub, task, staged)).details
    assert runner.calls


async def test_a_base_that_cannot_be_read_leaves_the_candidate_unavailable(proof_case):
    hub, task, _ = proof_case
    staged = candidate(proof_case, "Author: Worker 3.\n")
    staged["repository"] = {**staged["repository"], "base_commit": "missing-commit"}
    report = await LeanPlugin().validate_candidate(hub, task, staged)
    assert report.verdict == "unavailable" and "missing-commit" in report.details["reason"]


def tree(hub, files: dict[str, str]) -> str:
    return hub.blobs.put_json({"files": entries(hub.blobs, files)})


BASE = {"Lib/A.lean": "namespace Lib\ndef a : Nat := 1\nend Lib\n", "Lib/A.md": PAGE}


async def final_tree(case, files: dict[str, str]):
    hub, task, artifact = case
    hub.library["head"] = tree(hub, BASE)
    final = tree(hub, files)
    item = {"task": task, "artifact": {**artifact, "snapshot": final, "integration_base_commit": "head"}}
    return await LeanPlugin().validate_final_tree(hub, [item], final)


def builds(runner) -> int:
    return len([argv for argv, _ in runner.calls if "build" in argv])


async def test_a_batch_is_refused_before_lean_with_the_duplicate_names_of_the_same_round(build_case, lean_service):
    lean_service.runner = runner = FakeRunner()
    report = await final_tree(build_case, {
        **BASE, "Lib/B.lean": "def Lib.twice : Nat := 2\n",
        "Lib/B.md": "# B\n\nWorker 36's module `Lib.A` gives the value; staged under Task 6012.\n",
        "Lib/C.lean": "def Lib.twice : Nat := 3\n", "Lib/C.md": "# C\n\nAnother value.\n"})
    assert report.verdict == "rejected" and builds(runner) == 0 and lean_service.specs == []
    assert report.details["instance_wording"]["lines"] == [
        {"path": "Lib/B.md", "line": 3, "signs": ["worker", "task"],
         "text": "Worker 36's module `Lib.A` gives the value; staged under Task 6012."}]
    wording, names = report.details["reason"].split("\n\n")
    assert wording.startswith("Wording bound to this instance in 1 line that this batch adds or changes")
    assert "`batch_resolve`" in wording
    assert names.startswith("Duplicate declaration names, read from the batch's Lean files before Lean ran")
    assert [item["name"] for item in report.details["duplicate_names"]["duplicates"]] == ["Lib.twice"]


async def test_a_batchs_source_scan_comes_before_its_wording(build_case, lean_service):
    lean_service.runner = runner = FakeRunner()
    report = await final_tree(build_case, {**BASE, "Lib/B.lean": "theorem b : True := sorry\n",
                                           "Lib/B.md": "Author: Worker 3.\n"})
    assert report.verdict == "rejected" and "prohibited holes" in report.details["reason"]
    assert "instance_wording" not in report.details and builds(runner) == 0


async def test_the_librarys_earlier_wording_does_not_fail_a_batch(build_case, lean_service):
    lean_service.runner = runner = FakeRunner()
    # The page keeps its author line while a line is added, and the pair moves elsewhere.
    report = await final_tree(build_case, {
        "Lib/Moved/A.lean": "namespace Lib\ndef a : Nat := 1\nend Lib\n",
        "Lib/Moved/A.md": PAGE + "\nThe value is used by `Lib.b`.\n"})
    assert report.verdict == "accepted", report.details.get("reason")
    assert builds(runner) == 1
    assert report.details["instance_wording"] == {"files": 2, "lines": [], "earlier": 1}


async def test_a_batch_without_lean_modules_or_with_the_check_off(build_case, lean_service):
    hub = build_case[0]
    lean_service.runner = FakeRunner()
    report = await final_tree(build_case, {"notes/ledger.md": "| Task 6012 | proved |\n"})
    assert report.verdict == "rejected" and report.details["instance_wording"]["lines"][0]["signs"] == ["task"]
    hub.config = SimpleNamespace(repository=SimpleNamespace(instance_wording=False))
    report = await final_tree(build_case, {**BASE, "Lib/A.md": PAGE + "Worker 3 checked it.\n"})
    assert report.verdict == "accepted" and "instance_wording" not in report.details


NOTES = {"wiki/README.md": "# Knowledge\n## Essential\nShort guidance.\n## Reference notes\n",
         "notes/route.md": "# Route\n\nTask 12 reduced it to the tame case.\n"}


def test_a_notes_batch_is_judged_without_lean(tmp_path):
    from formal_geyser.coordination.storage import BlobStore
    blobs = BlobStore(tmp_path / "blobs")
    base = blobs.put_json({"files": entries(blobs, NOTES)})
    added = blobs.put_json({"files": entries(blobs, {**NOTES, "notes/ledger.md": "| Worker 3 | done |\n"})})
    report = documentation_report(blobs, base, added)
    assert report["verdict"] == "rejected" and "notes/ledger.md line 1" in report["details"]["reason"]
    assert report["details"]["checks"][-1] == "instance-wording"
    edited = blobs.put_json({"files": entries(blobs, {**NOTES, "notes/route.md": NOTES["notes/route.md"]
                                                      + "\nThe tame case follows from Lemma 2.\n"})})
    accepted = documentation_report(blobs, base, edited)
    assert accepted["verdict"] == "accepted" and accepted["details"]["instance_wording"]["earlier"] == 1
    assert documentation_report(blobs, base, added, False)["verdict"] == "accepted"


async def test_the_project_switch_reaches_the_notes_batch(tmp_path):
    from formal_geyser.coordination.storage import BlobStore
    blobs = BlobStore(tmp_path / "blobs")
    base = blobs.put_json({"files": entries(blobs, NOTES)})
    added = blobs.put_json({"files": entries(blobs, {**NOTES, "notes/ledger.md": "| Worker 3 | done |\n"})})
    items = [{"artifact": {"id": "note", "kind": "note.wiki"}, "task": {"contract": {"acceptance_policy": "lean.peer@1"}}}]
    on = await validate_batch(LeanPlugin(), SimpleNamespace(blobs=blobs), items, added, base_snapshot=base)
    assert on["note"]["verdict"] == "rejected"
    off = SimpleNamespace(blobs=blobs, config=SimpleNamespace(repository=SimpleNamespace(instance_wording=False)))
    assert (await validate_batch(LeanPlugin(), off, items, added, base_snapshot=base))["note"]["verdict"] == "accepted"


LIBRARY = {"Lib/A.lean": "/-! Author: Worker 2 -/\ndef a : Nat := 1\n", "Lib/A.md": "# A\n\nAuthor: Worker 2.\n",
           "Lib/B.lean": "def b : Nat := 2\n", "Lib/B.md": "# B\n\nThe value two.\n",
           "notes/ledger.md": "| Task 12 | proved |\n", "wiki/README.md": "# Knowledge\n",
           "other.md": "See candidate 3f2a9c1b.\n", "lakefile.toml": "# Worker 1\n"}
COUNTS = {"files": 8, "scanned": 7, "with_wording": 4, "lines": 4,
          "lines_by_sign": {"author": 2, "worker": 0, "task": 1, "id": 1},
          "by_area": {"page": {"files": 2, "with_wording": 1, "lines": 1},
                      "lean": {"files": 2, "with_wording": 1, "lines": 1},
                      "notes": {"files": 1, "with_wording": 1, "lines": 1},
                      "wiki": {"files": 1, "with_wording": 0, "lines": 0},
                      "markdown": {"files": 1, "with_wording": 1, "lines": 1}}}


def test_the_operator_lists_a_tree_on_disk(tmp_path):
    root = tmp_path / "library"
    for path, text in {**LIBRARY, ".git/HEAD.md": "Worker 1\n"}.items():
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        (root / path).write_text(text, encoding="utf-8")
    listed = library_listing(tmp_path, directory=root)
    assert {key: listed[key] for key in COUNTS} == COUNTS
    assert [entry["path"] for entry in listed["listed"]] == ["Lib/A.lean", "Lib/A.md", "notes/ledger.md", "other.md"]
    assert listed["listed"][1] == {"path": "Lib/A.md", "area": "page",
                                   "lines": [{"line": 3, "signs": ["author"], "text": "Author: Worker 2."}]}
    assert "listed" not in library_listing(tmp_path, directory=root, files=False)


async def test_the_operator_lists_the_published_library_while_the_service_may_run(tmp_path):
    hub = await new_hub(tmp_path / "project", files={path: text.encode() for path, text in LIBRARY.items()})
    try:
        result = CliRunner().invoke(app, ["--project", str(tmp_path / "project"), "instance-wording", "--summary"])
        assert result.exit_code == 0, result.output
        listed = json.loads(result.stdout)
        # The repository may hold the starter wiki pages besides these files: none has a sign.
        assert {key: listed[key] for key in ("with_wording", "lines", "lines_by_sign")} == {
            key: COUNTS[key] for key in ("with_wording", "lines", "lines_by_sign")}
        assert "listed" not in listed and len(listed["commit"]) == 40
        full = json.loads(CliRunner().invoke(app, ["--project", str(tmp_path / "project"), "instance-wording"]).stdout)
        assert [entry["path"] for entry in full["listed"]] == ["Lib/A.lean", "Lib/A.md", "notes/ledger.md", "other.md"]
    finally:
        await hub.close()
    missing = CliRunner().invoke(app, ["--project", str(tmp_path / "none"), "instance-wording"])
    assert missing.exit_code == 1 and json.loads(missing.stdout)["error"]
