"""What the Lean plugin says, in an accepted candidate's validation report, about definitions:
under the review scope `definitions` only an explicit "none found" waives the candidate's review
(coordination/review_scope.py), so everything the plugin cannot establish says that there are some."""
from __future__ import annotations

import json

import pytest

from formal_geyser.coordination.models import ValidationReport
from formal_geyser.coordination.review_scope import FINDING_KEY
from formal_geyser.coordination.storage import canonical
from formal_geyser.plugin import LeanPlugin, _bounded_finding, candidate_review_finding
from tests.conftest import FakeHub

BASE = {
    "Lib/Basic.lean": "namespace Lib\n\ndef two : Nat := 2\n\ntheorem two_pos : 0 < two := by decide\n\nend Lib\n",
    "Lib/Basic.md": "# Basic\n\nThe number two.\n",
}
PROOF = "import Lib.Basic\n\nnamespace Lib\n\ntheorem two_eq : two = 2 := rfl\n\nend Lib\n"


def staged(hub, changed: dict[str, str | None], *, base: dict[str, str] | None = None, paths=None) -> dict:
    """A staged candidate: the Library base with `changed` written over it (None removes a file),
    bound to that base and to its publication paths."""
    base = BASE if base is None else base

    def tree(files: dict[str, str]) -> str:
        return hub.blobs.put_json({"files": [{"path": path, "sha256": hub.blobs.put(text.encode())}
                                             for path, text in sorted(files.items())]})
    hub.library["base-commit"] = tree(base)
    files = {path: text for path, text in {**base, **changed}.items() if text is not None}
    return {"id": "candidate-1", "kind": "lean.proof", "snapshot": tree(files),
            "repository": {"required": True, "base_commit": "base-commit", "branch": "main",
                           "paths": sorted(changed) if paths is None else paths}}


def accepted(**details) -> ValidationReport:
    return ValidationReport(verdict="accepted", policy="lean.proof@1", details={"proof_accepted": True, **details})


def asked(hub, answer: bool = True) -> list[str]:
    """Make the hub one that asks for the finding (or does not), and record for which candidates."""
    calls: list[str] = []

    async def wanted(candidate_id: str) -> bool:
        calls.append(candidate_id)
        return answer
    hub.review_finding_wanted = wanted
    return calls


@pytest.fixture
def hub(tmp_path):
    return FakeHub(tmp_path)


async def test_a_candidate_of_proofs_alone_is_reported_to_touch_no_definition(hub):
    calls = asked(hub)
    candidate = staged(hub, {"Lib/TwoEq.lean": PROOF, "Lib/TwoEq.md": "# Two\n\n`Lib.two_eq`.\n"})
    report = await LeanPlugin._with_review_finding(hub, candidate, accepted())
    assert calls == ["candidate-1"]
    assert report.details[FINDING_KEY] == {"version": 1, "definitions": False, "compared": 1}
    assert report.details["proof_accepted"] is True and report.verdict == "accepted"


@pytest.mark.parametrize("changed,path,command", [
    ({"Lib/New.lean": "namespace Lib\n\ndef three : Nat := 3\n\nend Lib\n"}, "Lib/New.lean", "def"),
    ({"Lib/New.lean": PROOF + "\ninstance : Inhabited Unit := ⟨()⟩\n"}, "Lib/New.lean", "instance"),
    # A proof added to an existing file together with a changed definition.
    ({"Lib/Basic.lean": BASE["Lib/Basic.lean"].replace(":= 2", ":= 1 + 1")}, "Lib/Basic.lean", "def"),
    ({"Lib/Basic.lean": None}, "Lib/Basic.lean", None),
])
async def test_a_candidate_that_adds_changes_or_removes_a_definition_says_where(hub, changed, path, command):
    asked(hub)
    finding = (await LeanPlugin._with_review_finding(hub, staged(hub, changed), accepted())).details[FINDING_KEY]
    assert finding["definitions"] is True and finding["path"] == path
    if command is not None:
        assert finding["command"] == command and isinstance(finding["line"], int)


async def test_a_theorem_added_to_an_existing_file_leaves_its_definitions_alone(hub):
    asked(hub)
    longer = BASE["Lib/Basic.lean"].replace("end Lib", "theorem two_le : two ≤ 2 := Nat.le_refl _\n\nend Lib")
    finding = (await LeanPlugin._with_review_finding(hub, staged(hub, {"Lib/Basic.lean": longer}), accepted())
               ).details[FINDING_KEY]
    assert finding == {"version": 1, "definitions": False, "compared": 1}


async def test_a_public_note_has_no_definition(hub):
    asked(hub)
    note = staged(hub, {"wiki/two.md": "# Two\n\nA note.\n", "wiki/README.md": "- [Two](two.md)\n"})
    finding = (await LeanPlugin._with_review_finding(hub, {**note, "kind": "note.wiki"}, accepted())).details[FINDING_KEY]
    assert finding == {"version": 1, "definitions": False, "compared": 0}


async def test_only_the_publication_paths_are_compared(hub):
    asked(hub)
    # The snapshot also differs from the base in a file the candidate does not contribute.
    candidate = staged(hub, {"Lib/TwoEq.lean": PROOF, "Lib/Other.lean": "def other : Nat := 0\n"},
                       paths=["Lib/TwoEq.lean"])
    assert (await LeanPlugin._with_review_finding(hub, candidate, accepted())).details[FINDING_KEY]["definitions"] is False


@pytest.mark.parametrize("report", [
    ValidationReport(verdict="rejected", policy="lean.proof@1", details={"reason": "No."}),
    ValidationReport(verdict="unavailable", policy="lean.proof@1", details={"reason": "Later."}),
    ValidationReport(verdict="accepted", policy="lean.proof@1", qualifications=["Partly."]),
])
async def test_a_report_that_does_not_accept_carries_no_finding(hub, report):
    calls = asked(hub)
    result = await LeanPlugin._with_review_finding(hub, staged(hub, {"Lib/TwoEq.lean": PROOF}), report)
    assert FINDING_KEY not in result.details and calls == []


async def test_no_finding_is_made_where_none_is_asked_for(hub):
    candidate = staged(hub, {"Lib/TwoEq.lean": PROOF})
    # A hub without the question (a service that knows no review scope), and one that answers no.
    assert FINDING_KEY not in (await LeanPlugin._with_review_finding(hub, candidate, accepted())).details
    calls = asked(hub, False)
    assert FINDING_KEY not in (await LeanPlugin._with_review_finding(hub, candidate, accepted())).details
    assert calls == ["candidate-1"]


async def test_a_finding_from_elsewhere_in_the_report_is_replaced(hub):
    asked(hub)
    candidate = staged(hub, {"Lib/New.lean": "def three : Nat := 3\n"})
    report = await LeanPlugin._with_review_finding(hub, candidate, accepted(**{FINDING_KEY: {"definitions": False}}))
    assert report.details[FINDING_KEY]["definitions"] is True


async def test_what_cannot_be_established_says_that_there_are_definitions(hub):
    asked(hub)
    candidate = staged(hub, {"Lib/TwoEq.lean": PROOF})
    unbound = {key: value for key, value in candidate.items() if key != "repository"}
    assert await candidate_review_finding(hub, unbound) == {"version": 1, "definitions": True, "reason": "no_library_base"}
    lost = {**candidate, "repository": {**candidate["repository"], "base_commit": "missing-commit"}}
    finding = (await LeanPlugin._with_review_finding(hub, lost, accepted())).details[FINDING_KEY]
    assert finding["definitions"] is True and finding["reason"] == "unreadable" and "missing-commit" in finding["detail"]
    # A candidate file whose bytes are gone, or are not text.
    broken = staged(hub, {"Lib/TwoEq.lean": PROOF})
    files = hub.blobs.get_json(broken["snapshot"])["files"]
    for item in files:
        if item["path"] == "Lib/TwoEq.lean":
            item["sha256"] = hub.blobs.put(b"\xff\xfe theorem")
    broken["snapshot"] = hub.blobs.put_json({"files": files})
    assert (await LeanPlugin._with_review_finding(hub, broken, accepted())).details[FINDING_KEY]["definitions"] is True


def test_a_finding_stays_small_enough_for_a_large_reports_summary():
    long = {"version": 1, "definitions": True, "compared": 7, "path": "Lib/" + "Deep/" * 200 + "A.lean", "line": 12,
            "command": "c" * 300, "reason": "r" * 300, "detail": "d" * 5000, "other": ["x"] * 1000}
    kept = _bounded_finding(long)
    assert len(canonical(kept).encode("utf-8")) < 512  # ReportStore.compact keeps values up to 512 bytes.
    assert kept["definitions"] is True and kept["line"] == 12 and "other" not in kept
    assert _bounded_finding({"version": 1, "definitions": False, "compared": 3}) == {
        "version": 1, "definitions": False, "compared": 3}
    assert json.loads(canonical(kept))["path"].startswith("Lib/Deep/")
