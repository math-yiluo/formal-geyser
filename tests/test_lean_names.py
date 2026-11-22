"""Declaration names as Lean 4.34 reads them, Unicode included, and nothing that could end one.

No Lean runs here; test_lake_build inspects such names with a real Lean
(test_real_inspection_of_unicode_declaration_names).
"""
from __future__ import annotations

import json
import os
import unicodedata
from pathlib import Path

import pytest
from pydantic import ValidationError

from formal_geyser import paths
from formal_geyser.coordination.hub import Hub
from formal_geyser.coordination.models import ProjectConfig, RepositoryConfig
from formal_geyser.coordination.runtime.runner import WorkerRunner
from formal_geyser.paths import lean_module_name, lean_name, module_path
from formal_geyser.registry import EnvironmentUnavailable
from formal_geyser.schemas import EnvironmentRecord, ProofRecord
from formal_geyser.tooling import LeanTooling, error_report, utf8_argument
from tests.conftest import FakeRunner
from tests.native_publication_helpers import claim, command, publish, setup_statement

STATEMENT = "Langlands.NYLL.LocalFieldTheory.MaximalIdealPowSuccQuot.inductionOn₂Statement"
THEOREM = "Langlands.NYLL.LocalFieldTheory.MaximalIdealPowSuccQuot.inductionOn₂"


# Lean 4.34's identifier characters, transcribed from Init/Meta/Defs.lean.
def letter_like(code: int) -> bool:  # isLetterLike
    return ((0x3b1 <= code <= 0x3c9 and code != 0x3bb)
            or (0x391 <= code <= 0x3a9 and code != 0x3a0 and code != 0x3a3)
            or 0x3ca <= code <= 0x3fb or 0x1f00 <= code <= 0x1ffe or 0x2100 <= code <= 0x214f
            or 0x1d49c <= code <= 0x1d59f or (0xc0 <= code <= 0xff and code != 0xd7 and code != 0xf7)
            or 0x100 <= code <= 0x17f)


def subscript(code: int) -> bool:  # isSubScriptAlnum
    return 0x2080 <= code <= 0x2089 or 0x2090 <= code <= 0x209c or 0x1d62 <= code <= 0x1d6a or code == 0x2c7c


def ascii_letter(code: int) -> bool:  # Char.isAlpha
    return 0x41 <= code <= 0x5a or 0x61 <= code <= 0x7a


def identifier_first(code: int) -> bool:  # isIdFirst
    return ascii_letter(code) or code == 0x5f or letter_like(code)


def identifier_rest(code: int) -> bool:  # isIdRest
    return (ascii_letter(code) or 0x30 <= code <= 0x39 or code in (0x5f, 0x27, 0x21, 0x3f)
            or letter_like(code) or subscript(code))


@pytest.fixture(scope="module")
def characters() -> tuple[set[str], set[str]]:
    """The characters a name takes first in a component, and after its first."""
    first = {chr(code) for code in range(0x110000) if paths._NAME.fullmatch(chr(code))}
    rest = {chr(code) for code in range(0x110000) if paths._NAME.fullmatch("x" + chr(code))}
    return first, rest


def test_names_take_exactly_the_identifier_characters_of_lean(characters):
    first, rest = characters
    assert first == {chr(code) for code in range(0x110000) if identifier_first(code)}
    assert rest == {chr(code) for code in range(0x110000) if identifier_rest(code)}


def test_no_name_character_is_a_space_control_quote_or_escape(characters):
    first, rest = characters
    assert first <= rest
    for character in rest:
        assert not character.isspace(), hex(ord(character))
        assert unicodedata.category(character) not in {"Cc", "Cf", "Cs", "Co", "Zs", "Zl", "Zp", "Mn", "Me"}, \
            hex(ord(character))
    assert not rest & set("\"`\\«»‘’‚‛“”„‟‹›′″/:;,()[]{}<>#$%&*+=|~@^-. \t\r\n\x00")
    # The ASCII prime of Mathlib names (`succ_le'`) ends a component, never starts one.
    assert "'" in rest and "'" not in first


@pytest.mark.parametrize("name", [
    STATEMENT, THEOREM,
    "MaximalIdealPowSuccQuot.inductionOn₂'",  # A subscript, then a prime.
    "Module.α_mul_β''",
    "Cardinal.ℵ₀_le",
    "Field.𝔽ₚ.card",  # Fraktur (four UTF-8 bytes) and a subscript letter.
    "Étale.cohomologyᵢ",
    "Ἀ.ϰ.ϖ",
    "List.get!", "List.head?",
    "_root_.x", "_",
    "x" * 240,
])
def test_declaration_names_accept_lean_identifiers(name):
    assert lean_name(name) == name


@pytest.mark.parametrize("name", [
    # Escaped components: Lean reads «x y» as one component with a space in it.
    "«x y»", "«Foo»", "Foo.«bar»", "Foo.«bar", "Foo.bar»",
    # Whitespace, control and format characters.
    "x y", "Foo. bar", " Foo", "Foo ", "Foo\nbar", "Foo\rbar", "Foo\tbar", "Foo\x00", "Foo\x1b[31m",
    "Foo\u0085bar", "Foo\u00a0bar", "Foo\u2028bar", "Foo\u200bbar", "Foo\u202ebar", "Foo\ufeffbar",
    # Quotes and backslashes.
    '"Foo"', 'Foo"bar', "Foo`bar", "Foo‘bar’", "Foo“bar”", "'Foo", "Foo\\bar", "Foo\\u0041",
    # Not Lean identifier characters: U+2032 PRIME and Lean's own tokens λ, Π, Σ and ×.
    "Foo′", "inductionOn₂′", "λx", "Σ", "Π.x", "x.×",
    # A component starts with a letter, a letter-like character or `_`.
    "₂x", "Foo.₂", "1Foo", "Foo.1", "?x", "!x", "#x",
    # Source, path and argument injection.
    "A; import X", "Foo) #eval IO.println 1", "Foo --", "Foo/-", "x := y", "Foo\n#exit", "$(x)", "-x",
    "--output", "A/B", "A:B", "_root_.A;",
    # Empty components.
    "A..B", "A.", ".A", "", ".",
    "x" * 241,
    "Foo\ud800",  # A lone surrogate: not a character of any UTF-8 text.
])
def test_declaration_names_reject_escapes_and_whatever_could_end_a_name(name):
    with pytest.raises(ValueError):
        lean_name(name)


def test_a_rejection_names_the_character_lean_would_not_read():
    with pytest.raises(ValueError, match=r"U\+2032 PRIME is not a Lean identifier character"):
        lean_name("MaximalIdealPowSuccQuot.inductionOn₂′")
    # A control character is named by its code point alone, never echoed.
    with pytest.raises(ValueError, match=r"; U\+000A is not a Lean identifier character$") as control:
        lean_name("Foo" + chr(10) + "bar")
    assert str(control.value).isprintable()
    with pytest.raises(ValueError, match="at most 240 characters"):
        lean_name("x" * 241)


@pytest.mark.parametrize("module", ["Langlands.NYLL.Inductionₙ", "Étale.Site", "Foo.get!", "Foo.α"])
def test_module_names_which_name_files_stay_ascii(module):
    assert lean_name(module) == module  # A declaration may be so named.
    with pytest.raises(ValueError, match="ASCII qualified Lean module name"):
        lean_module_name(module)
    with pytest.raises(ValueError):
        module_path(module)


def test_a_proof_record_takes_unicode_declarations_in_an_ascii_module(proof_case):
    _, _, artifact = proof_case
    record = ProofRecord.model_validate({**artifact["data"], "declaration": THEOREM, "statement_declaration": STATEMENT})
    assert (record.declaration, record.statement_declaration) == (THEOREM, STATEMENT)
    assert json.loads(record.model_dump_json())["statement_declaration"] == STATEMENT
    with pytest.raises(ValidationError, match="«» escapes"):
        ProofRecord.model_validate({**artifact["data"], "statement_declaration": "«" + STATEMENT + "»"})
    with pytest.raises(ValidationError, match="ASCII qualified Lean module name"):
        ProofRecord.model_validate({**artifact["data"], "entry_module": "Candidate₂"})


class LeanOutput(FakeRunner):
    """FakeRunner whose inspector result is written as Lean's Json.compress writes it: every
    character but quotes, backslashes and control characters as its own UTF-8 bytes."""

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.results: list[bytes] = []

    async def run(self, argv, **kwargs):
        result = await super().run(argv, **kwargs)
        if inspector(argv):
            output = Path(argv[-1])
            body = json.dumps(json.loads(output.read_bytes()), ensure_ascii=False, separators=(",", ":"))
            output.write_bytes(body.encode("utf-8"))
            self.results.append(output.read_bytes())
        return result


def inspector(argv) -> bool:
    return len(argv) > 2 and Path(argv[2]).name == "Inspect.lean"


def statement_in_baseline(response, context):
    response["statement_module"] = "Baseline"  # Where the fixture's statement lives.


async def test_the_inspector_receives_and_reports_names_unchanged(proof_case, tmp_path):
    hub, _, _ = proof_case
    environment = EnvironmentRecord.model_validate(hub.artifacts["environment-1"]["data"])
    runner = LeanOutput()
    inspection = await LeanTooling(environment, runner=runner).inspect(tmp_path, "Candidate", THEOREM,
                                                                        statement=STATEMENT)
    assert inspection["ok"], inspection
    assert inspection["metadata"]["declaration"] == THEOREM
    [argv] = [argv for argv, _ in runner.calls if inspector(argv)]
    assert list(argv[4:7]) == ["Candidate", THEOREM, STATEMENT]  # Each name its own argument.
    assert THEOREM.encode("utf-8") in runner.results[0]


@pytest.mark.parametrize("name", [THEOREM, "Étale.é"])
async def test_names_reach_lean_only_as_utf8_arguments(monkeypatch, proof_case, tmp_path, name):
    hub, _, _ = proof_case
    environment = EnvironmentRecord.model_validate(hub.artifacts["environment-1"]["data"])
    assert utf8_argument(name) == name
    # A Latin-1 locale: `₂` cannot be passed, `é` would reach Lean as a byte that is not UTF-8.
    monkeypatch.setattr(os, "fsencode", lambda value: value.encode("latin-1"))
    assert utf8_argument("Candidate.target") == "Candidate.target"
    with pytest.raises(EnvironmentUnavailable, match="UTF-8") as unavailable:
        utf8_argument(name)
    runner = FakeRunner()
    with pytest.raises(EnvironmentUnavailable):
        await LeanTooling(environment, runner=runner).inspect(tmp_path, "Candidate", name)
    assert runner.calls == []
    assert error_report(unavailable.value, "lean.proof@1").verdict == "unavailable"


async def test_a_proof_of_a_subscript_statement_stages_validates_and_publishes(tmp_path, proof_case, lean_service):
    fixture, _, _ = proof_case
    fixture.artifacts["statement-1"]["data"]["declaration"] = STATEMENT
    runner = lean_service.runner = LeanOutput(mutate=statement_in_baseline)
    hub = Hub(tmp_path / "native-core", config=ProjectConfig(domain="lean", repository=RepositoryConfig(enabled=True)))
    try:
        environment, statement, run = await setup_statement(hub, fixture)
        assert statement["accepted"] and statement["data"]["declaration"] == STATEMENT
        task = await command(hub, "task.publish", {"contract": {
            "title": "Prove inductionOn₂Statement", "objective": "Exercise a published subscript name.",
            "domain": "lean", "acceptance_policy": "lean.proof@1", "inputs": [environment["id"]],
            "payload": {"environment_artifact": environment["id"]}}})
        author = await claim(hub, task, run)
        workspace = hub.workspace(author["worker_id"])
        (workspace / "Candidate.lean").write_text("-- Synthetic software protocol fixture only.\n", encoding="utf-8")
        (workspace / "Candidate.md").write_text("Synthetic paired explanation.\n", encoding="utf-8")
        manifest = {"kind": "lean.proof", "introduction": "Check the subscript names.", "data": {
            "name": "Synthetic proof of inductionOn₂Statement", "entry_module": "Candidate",
            "declaration": THEOREM, "statement_declaration": STATEMENT}}
        # As a worker writes it: UTF-8, with each subscript as its own bytes rather than an escape.
        body = json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8")
        assert "inductionOn₂".encode("utf-8") in body
        (workspace / "submission.json").write_bytes(body)

        # The worker's stage operation reads the manifest, stages the record and validates it.
        staged = await WorkerRunner(hub)._tool(author, "proof-thread", "taskhub_call", {
            "operation": "stage", "arguments": {"manifest_path": "submission.json"}}, "stage-call")
        artifact = await hub.artifact(staged["artifact_id"])
        assert (artifact["data"]["declaration"], artifact["data"]["statement_declaration"]) == (THEOREM, STATEMENT)
        [argv] = [argv for argv, _ in runner.calls if inspector(argv)]
        assert list(argv[4:7]) == ["Candidate", THEOREM, STATEMENT]  # Each name its own argument.
        assert THEOREM.encode("utf-8") in runner.results[0]
        [check] = [spec for spec in lean_service.specs if spec.label == "Proof candidate " + artifact["id"]]
        assert (check.lane, check.request.inspections[0].statement) == ("official", STATEMENT)
        # The receipt keeps the exact names, in its compressed report.
        receipt = artifact["evidence"][-1]
        assert (receipt["policy"], receipt["verdict"]) == ("lean.proof@1", "accepted"), receipt
        details = hub.reports.read(receipt["details"]["report_file"]["sha256"])
        assert details["statement_declaration"] == STATEMENT
        assert details["candidate_inspection"]["metadata"]["declaration"] == THEOREM

        published = await publish(hub, {"artifact_id": artifact["id"], "review_task_id": artifact["review_task_id"]},
                                  run, report={"policy": "lean.proof@1", "verdict": "accepted", "details": details})
        assert published["accepted"]
        assert (published["data"]["declaration"], published["data"]["statement_declaration"]) == (THEOREM, STATEMENT)
    finally:
        await hub.close()
