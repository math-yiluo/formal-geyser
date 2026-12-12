"""Only a reported finding rejects; a failed environment or crashed tool is unavailable.

Under memory pressure Lean may fail to read intact library files; such a run does not reject a
correct candidate.
"""
import json
import time

import pytest

from formal_geyser.process import ProcessResult
from formal_geyser.schemas import EnvironmentRecord
from formal_geyser.tooling import LeanTooling, failed_check_verdict, parse_diagnostics

UNREADABLE = {"severity": "error", "pos": {"line": 1, "column": 0},
              "data": "failed to read file '/lib/Mathlib/RingTheory/FiniteType.olean.private'"}
ELABORATION = {"severity": "error", "pos": {"line": 4, "column": 2}, "data": "unknown identifier 'lemma'"}
FINDING = json.dumps({"protocol": "task-based-lean-inspect@1", "finding": "unknown constant 'Missing.target'"})
SEGMENTATION_FAULT = -11  # The returncode of a process that SIGSEGV ended.


def compiled(returncode, *messages):
    result = ProcessResult(("lean",), returncode, "\n".join(map(json.dumps, messages)), "", 0.1)
    return {"ok": False, "modules": [{"module": "M", "process": result.to_dict(),
                                      "diagnostics": parse_diagnostics(result)}]}


def helper(returncode, stdout="", stderr=""):
    return {"ok": False, "modules": [{"module": "M", "process": ProcessResult(
        ("lean",), returncode, stdout, stderr, 0.1).to_dict()}]}


@pytest.mark.parametrize("report,verdict", [
    (compiled(1, ELABORATION), "rejected"),
    (compiled(1, UNREADABLE, ELABORATION), "rejected"),
    (compiled(1, UNREADABLE), "unavailable"),
    (compiled(1), "unavailable"),  # For example "INTERNAL PANIC: out of memory".
    (compiled(SEGMENTATION_FAULT), "unavailable"),
    (compiled(0, ELABORATION), "rejected"),
    (helper(1, FINDING), "rejected"),
    (helper(1, "", "INTERNAL PANIC: out of memory"), "unavailable"),
    (helper(3, "", "Environment unavailable: failed to read file 'Basic.olean'"), "unavailable"),
    ({"ok": False, "modules": helper(0)["modules"], "reason": "Disallowed or locally declared axioms"}, "rejected"),
    ({"ok": False, "reason": "Compilation changed its source file"}, "rejected"),
])
def test_only_a_reported_finding_rejects(report, verdict):
    assert failed_check_verdict(report) == verdict


class HelperRunner:
    def __init__(self, returncode, stdout="", stderr=""):
        self.result = (returncode, stdout, stderr)

    async def run(self, argv, **kwargs):
        if "--version" in argv:
            return ProcessResult(tuple(argv), 0, "synthetic-version\n", "", 0.01)
        return ProcessResult(tuple(argv), *self.result, 0.01)


@pytest.mark.parametrize("returncode,stdout,stderr,verdict", [
    (3, "", "Environment unavailable: failed to read file 'Doc.olean.private'", "unavailable"),
    (1, "", "INTERNAL PANIC: out of memory", "unavailable"),
    (1, FINDING, "unknown constant 'Missing.target'", "rejected"),
    (0, "not the inspector protocol", "", "unavailable"),
    (0, json.dumps({"protocol": "task-based-lean-inspect@1"}), "", "unavailable"),
])
async def test_inspection_failures(proof_case, tmp_path, returncode, stdout, stderr, verdict):
    hub, _, _ = proof_case
    environment = EnvironmentRecord.model_validate(hub.artifacts["environment-1"]["data"]).model_copy(
        update={"local_execution": "trusted-code-only"})
    tooling = LeanTooling(environment, hub.blobs, HelperRunner(returncode, stdout, stderr))
    inspection = await tooling.inspect(tmp_path, "Candidate", "Candidate.target")
    assert not inspection["ok"]
    assert failed_check_verdict(inspection) == verdict


async def test_compilation_of_an_unreadable_import_is_unavailable(proof_case, tmp_path):
    hub, _, _ = proof_case
    environment = EnvironmentRecord.model_validate(hub.artifacts["environment-1"]["data"]).model_copy(
        update={"local_execution": "trusted-code-only"})
    (tmp_path / "Candidate.lean").write_text("import Mathlib\n", encoding="utf-8")
    report = await LeanTooling(environment, hub.blobs, HelperRunner(1, json.dumps(UNREADABLE))).compile(
        tmp_path, ["Candidate"])
    assert not report["ok"] and failed_check_verdict(report) == "unavailable"


@pytest.mark.parametrize("message", [
    "(deterministic) timeout at `whnf`, maximum number of heartbeats (200000) has been reached",
    "maximum recursion depth has been reached",
])
def test_compile_resource_limits_are_source_findings_but_inspector_limits_are_not(message):
    diagnostic = {**ELABORATION, "data": message}
    assert failed_check_verdict(compiled(1, diagnostic)) == "rejected"
    assert failed_check_verdict(helper(1, json.dumps({"finding": message}))) == "unavailable"
    # A separate real error remains a finding even if another operation exhausted resources.
    assert failed_check_verdict(compiled(1, diagnostic, ELABORATION)) == "rejected"


def test_a_long_message_is_parsed_in_time_linear_in_the_output():
    # A build may print one message of many megabytes; appending each of its lines by copying the
    # whole message would hold the Lean service's event loop for minutes.
    later = [f"  hypothesis {index}: " + "x" * 180 for index in range(100_000)]
    stdout = "\n".join(["error: Langlands/M.lean:3:2: unsolved goals", *later,
                        "warning: Langlands/M.lean:9:0: unused variable", "  note"])
    started = time.monotonic()
    parsed = parse_diagnostics(ProcessResult(("lake", "build"), 1, stdout, "", 0.1))
    assert time.monotonic() - started < 30  # Minutes when each line copies the message.
    assert [(item["severity"], item["pos"]) for item in parsed["messages"]] == [
        ("error", {"line": 3, "column": 2}), ("warning", {"line": 9, "column": 0})]
    assert parsed["messages"][0]["data"] == "\n".join(["unsolved goals", *later])
    assert parsed["messages"][1]["data"] == "unused variable\n  note"
    assert (parsed["errors"], parsed["warnings"], len(parsed["other_output"])) == (1, 1, len(later) + 3)


def test_a_build_that_was_ended_after_an_error_says_so_in_its_reason():
    from formal_geyser.tooling import ended_early, service_failure

    assert ended_early({"ok": False}) is None
    diagnostics = {"messages": [{"severity": "error", "fileName": "Lib/A.lean", "pos": {"line": 1, "column": 0},
                                 "data": "unknown identifier"}], "other_output": [], "errors": 1, "warnings": 0}
    compilation = {"ok": False, "process": {"returncode": 1}, "diagnostics": diagnostics,
                   "ended_early": {"after_seconds": 300.0, "failed": 7, "refused": 31,
                                   "failed_modules": ["Lib.A", "Lib.B", "Lib.C", "Lib.D", "Lib.E", "Lib.F", "Lib.G"]}}
    details: dict = {}
    report = service_failure({"doctor": {"ok": True}, "compilation": compilation}, details, "lean.build@1")
    assert report is not None and report.verdict == "rejected"
    reason = report.details["reason"]
    assert reason.startswith("The build was ended 5 minutes after its first module failed to compile")
    assert "7 modules failed (Lib.A, Lib.B, Lib.C, Lib.D, Lib.E and 2 more)" in reason
    assert "(31 that were ready" in reason and "the next build of this tree goes on from there" in reason
    assert len(reason) < 2048  # A compacted report keeps it whole (reports.compact).
    # A build that ran to its end says nothing of it.
    plain = service_failure({"doctor": {"ok": True}, "compilation": {**compilation, "ended_early": None}}, {},
                            "lean.build@1")
    assert plain is not None and "reason" not in plain.details
    short = ended_early({"ended_early": {"after_seconds": 30.0, "failed": 1, "failed_modules": ["Lib.A"], "refused": 0}})
    assert short is not None and "ended 30 seconds after" in short and "1 module failed (Lib.A)" in short
