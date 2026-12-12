"""Which staged candidates get an independent reviewer: under `all` every one; under
`definitions` only one whose validation does not say that it touches no definition; under `none`
no one. A candidate without a reviewer is waived when its machine validation accepts it, and
reaches the Library through the Integrator's batch like an accepted one."""
from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest

from formal_geyser.coordination.api import create_app
from formal_geyser.coordination.batch_integration import BATCH_DELAY_MS
from formal_geyser.coordination.config import initialize
from formal_geyser.coordination.errors import HubError
from formal_geyser.coordination.models import Actor, Command, ProjectConfig, Role
from formal_geyser.coordination.runtime.integrator import _contribution_summary
from formal_geyser.coordination.task_browser import review_counts
from tests.coordination.lifecycle_helpers import select_review
from tests.coordination.publication_helpers import new_hub
from tests.coordination.review_helpers import accept
from tests.coordination.test_collaborative_core import (
    claim,
    command,
    publish,
    quiet,
    stage,
    start,
    worker_actor,
)

VALIDATOR = Actor(role=Role.VALIDATOR)
NO_DEFINITIONS = {"review_scope": {"version": 1, "definitions": False, "compared": 1}}
A_DEFINITION = {"review_scope": {"version": 1, "definitions": True, "compared": 1, "path": "Lib/A.lean", "line": 3,
                                 "command": "def", "reason": "added"}}


@pytest.fixture
async def case(tmp_path):
    hub = await new_hub(tmp_path)
    now = [1_800_000_000_000]
    hub.clock = lambda: now[0]
    await hub.db.call(hub._enable_integrator, write=True)
    run = await start(hub)
    try:
        yield hub, run, now
    finally:
        await hub.close()


async def choose_scope(hub, scope):
    return await command(hub, "runtime.set_review_scope", {"scope": scope})


async def staged(hub, run, title):
    author = await claim(hub, await publish(hub, title), run)
    return author, await stage(hub, author)


async def validated(hub, candidate, verdict="accepted", **details):
    return await command(hub, "artifact.accept", {
        "artifact_id": candidate["artifact_id"], "policy": candidate["publication_policy"], "verdict": verdict,
        "details": {"scope": "test domain evidence", **details}, "qualifications": []}, VALIDATOR)


async def one(hub, sql, *args):
    row = await hub.db.call(lambda c: c.execute(sql, args).fetchone())
    return dict(row) if row is not None else None


async def request_state(hub, candidate):
    return (await one(hub, "SELECT state FROM review_requests WHERE task_id=?", candidate["review_task_id"]))["state"]


async def waiver(hub, candidate):
    return await one(hub, "SELECT * FROM review_waivers WHERE candidate_id=?", candidate["artifact_id"])


async def events(hub, kind):
    return await hub.db.call(lambda c: [json.loads(row["payload_json"]) for row in c.execute(
        "SELECT payload_json FROM events WHERE kind=? ORDER BY sequence", (kind,))])


async def reviewers(hub):
    return await hub.db.call(lambda c: [row["id"] for row in c.execute("SELECT id FROM workers WHERE kind='review'")])


async def review_open(hub, candidate):
    return await hub.db.call(lambda c: hub._open_candidate(c, candidate["review_task_id"])) is not None


async def choose(hub, run):
    return await hub.db.call(lambda c: hub._batch_assignment(c, run["id"], None), write=True)


async def publish_batch(hub, run, now):
    """Admit the due batch and carry it to publication, as the Integrator's operations do."""
    now[0] += BATCH_DELAY_MS
    assignment = await choose(hub, run)
    actor = worker_actor(assignment)

    async def call(name, payload, *, actor=actor, suffix=""):
        return await command(hub, name, payload, actor)

    batch = await hub.prepare_integration_batch(actor, call)
    frozen = hub._repository().finalize(Path(batch["workspace"]), hub.blobs)
    runtime = Actor(role=Role.RUNNER, worker_id=actor.worker_id, attempt_id=actor.attempt_id,
                    fencing_token=actor.fencing_token)
    batch = await command(hub, "integrator.freeze.store", {"workspace_id": batch["workspace_id"], "frozen": frozen},
                          runtime)
    reports = {item["candidate_id"]: {"verdict": "accepted", "policy": "general.peer@1", "qualifications": [],
                                      "details": {"integration_snapshot": frozen["snapshot"],
                                                  "fresh_integrated_validation": True}}
               for item in batch["items"]}
    await command(hub, "integrator.validation", {"round_id": batch["round_id"], "reports": reports}, runtime)
    await command(hub, "integrator.publish", {"round_id": batch["round_id"]}, actor)
    await quiet(hub, assignment)
    return assignment, batch, frozen


# -- The setting ---------------------------------------------------------------------------------------

async def test_every_candidate_is_reviewed_unless_the_project_or_the_operator_says_otherwise(case):
    hub, run, _ = case
    assert await hub.review_scope() == {"scope": "all", "source": "config", "configured": "all"}
    assert (await hub.backend_status())["review_scope"]["scope"] == "all"
    assert await choose_scope(hub, "definitions") == {"scope": "definitions", "source": "operator", "configured": "all"}
    assert (await events(hub, "runtime.review_scope_selected"))[-1] == {"scope": "definitions", "in_force": "definitions"}
    assert (await choose_scope(hub, None))["source"] == "config"  # Back to project.toml's.


async def test_project_toml_sets_the_scope_and_the_operators_choice_overrides_it(tmp_path):
    hub = await new_hub(tmp_path, config=ProjectConfig(review_scope="none"))
    try:
        assert await hub.review_scope() == {"scope": "none", "source": "config", "configured": "none"}
        assert await choose_scope(hub, "all") == {"scope": "all", "source": "operator", "configured": "none"}
    finally:
        await hub.close()


@pytest.mark.parametrize("scope", ["strict", "", 1, True, ["none"]])
async def test_an_unknown_scope_is_refused(case, scope):
    hub, _, _ = case
    with pytest.raises(HubError) as refused:
        await choose_scope(hub, scope)
    assert refused.value.code == "INVALID_INPUT"
    assert (await hub.review_scope())["scope"] == "all"


async def test_only_the_operator_chooses_the_scope(case):
    hub, run, _ = case
    author = await claim(hub, await publish(hub, "A worker's task"), run)
    with pytest.raises(HubError):
        await command(hub, "runtime.set_review_scope", {"scope": "none"}, worker_actor(author))
    assert (await hub.review_scope())["scope"] == "all"


def test_the_command_line_chooses_the_scope_or_returns_to_the_projects(tmp_path, monkeypatch):
    from typer.testing import CliRunner

    from formal_geyser.coordination.cli import app

    calls = []

    def capture(ctx, name, payload, **kwargs):
        calls.append((name, payload))
        return {}

    monkeypatch.setattr("formal_geyser.coordination.cli._command", capture)
    prefix = ["--project", str(tmp_path), "backend", "review-scope"]
    for scope in ("definitions", "none", "project"):
        result = CliRunner().invoke(app, [*prefix, scope])
        assert result.exit_code == 0, result.output
    assert calls == [("runtime.set_review_scope", {"scope": "definitions"}),
                     ("runtime.set_review_scope", {"scope": "none"}), ("runtime.set_review_scope", {"scope": None})]


async def test_the_dashboards_setting_reaches_taskhub_through_the_api(tmp_path):
    initialize(tmp_path, ProjectConfig())
    app = create_app(tmp_path)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as client:
            assert (await client.get("/v1/runtime/backend")).json()["review_scope"] == {
                "scope": "all", "source": "config", "configured": "all"}
            sent = await client.post("/v1/commands", json=Command(
                name="runtime.set_review_scope", key="review-scope-1", payload={"scope": "none"}).model_dump(mode="json"))
            assert sent.status_code == 200 and sent.json()["scope"] == "none"
            assert (await client.get("/v1/runtime/backend")).json()["review_scope"]["source"] == "operator"


# -- Under `all` nothing changes -----------------------------------------------------------------------

async def test_under_all_a_candidate_has_no_waiver_and_gets_its_reviewer(case):
    hub, run, _ = case
    _, candidate = await staged(hub, run, "Reviewed as ever")
    assert candidate["review_scope"] == "all" and await waiver(hub, candidate) is None
    # A finding that would waive under `definitions` waives nothing here.
    await validated(hub, candidate, **NO_DEFINITIONS)
    assert await request_state(hub, candidate) == "pending" and await review_open(hub, candidate)
    reviewer = await select_review(hub, candidate["review_task_id"], run["id"])
    await accept(hub, reviewer)
    assert await request_state(hub, candidate) == "integrating"
    assert (await hub.artifact(candidate["artifact_id"]))["review_waiver"] is None
    assert await events(hub, "review.waived") == []


# -- Under `none` --------------------------------------------------------------------------------------

async def test_under_none_a_candidate_is_waived_when_its_validation_accepts_it(case):
    hub, run, _ = case
    await choose_scope(hub, "none")
    _, candidate = await staged(hub, run, "Unreviewed")
    assert candidate["review_scope"] == "none"
    recorded = await waiver(hub, candidate)
    assert (recorded["scope"], recorded["state"], recorded["decided_at"]) == ("none", "undecided", None)
    # Staged and not yet validated: the request waits as any other, and nothing is waived.
    assert await request_state(hub, candidate) == "pending" and not await review_open(hub, candidate)
    await validated(hub, candidate)
    assert await request_state(hub, candidate) == "integrating"
    assert (await waiver(hub, candidate))["state"] == "waived"
    [waived] = await events(hub, "review.waived")
    assert (waived["candidate_id"], waived["scope"], waived["finding"]) == (candidate["artifact_id"], "none", None)
    assert waived["reason"] == "No reviewer: the project reviews no candidate. It goes to the Integrator's batch."
    # No reviewer is created or admitted for it, now or later.
    assert not await review_open(hub, candidate) and await reviewers(hub) == []
    with pytest.raises(AssertionError):
        await select_review(hub, candidate["review_task_id"], run["id"])
    artifact = await hub.artifact(candidate["artifact_id"])
    assert artifact["status"] == "staged" and artifact["review_acceptance"] is None
    assert artifact["review_waiver"]["scope"] == "none"
    review = (await hub.task(candidate["review_task_id"]))["collaboration"]["review"]
    assert review["state"] == "integrating" and review["waiver"]["state"] == "waived" and "acceptance" not in review


async def test_a_validation_that_does_not_accept_waives_nothing(case):
    hub, run, _ = case
    await choose_scope(hub, "none")
    _, unavailable = await staged(hub, run, "Validation unavailable, then accepted")
    await validated(hub, unavailable, verdict="unavailable")
    assert await request_state(hub, unavailable) == "pending"
    assert (await waiver(hub, unavailable))["state"] == "undecided"
    await validated(hub, unavailable)
    assert await request_state(hub, unavailable) == "integrating"
    _, rejected = await staged(hub, run, "Validation rejected")
    await validated(hub, rejected, verdict="rejected")
    assert await request_state(hub, rejected) == "invalidated"
    assert (await waiver(hub, rejected))["state"] == "undecided"
    assert (await hub.artifact(rejected["artifact_id"]))["status"] == "rejected"


async def test_a_second_accepted_validation_changes_nothing(case):
    hub, run, _ = case
    await choose_scope(hub, "none")
    _, candidate = await staged(hub, run, "Validated twice")
    await validated(hub, candidate)
    decided = (await waiver(hub, candidate))["decided_at"]
    await validated(hub, candidate)
    assert (await waiver(hub, candidate))["decided_at"] == decided
    assert len(await events(hub, "review.waived")) == 1


# -- Under `definitions` -------------------------------------------------------------------------------

async def test_under_definitions_a_candidate_without_definitions_is_waived(case):
    hub, run, _ = case
    await choose_scope(hub, "definitions")
    _, candidate = await staged(hub, run, "Proofs only")
    assert await hub.review_finding_wanted(candidate["artifact_id"])
    await validated(hub, candidate, **NO_DEFINITIONS)
    assert await request_state(hub, candidate) == "integrating"
    recorded = await waiver(hub, candidate)
    assert recorded["state"] == "waived" and json.loads(recorded["finding_json"]) == NO_DEFINITIONS["review_scope"]
    assert (await events(hub, "review.waived"))[0]["reason"].endswith("and this one does not. It goes to the Integrator's batch.")
    assert not await hub.review_finding_wanted(candidate["artifact_id"])  # Decided.
    assert await reviewers(hub) == []


async def test_the_finding_of_a_large_report_still_decides(case):
    hub, run, _ = case
    await choose_scope(hub, "definitions")
    _, candidate = await staged(hub, run, "Proofs only, with a long report")
    # A report over the inline size is stored as a file, and the ledger keeps its small values.
    await validated(hub, candidate, **NO_DEFINITIONS, modules=[{"module": f"Lib.M{i}", "seconds": i} for i in range(400)])
    evidence = (await hub.artifact(candidate["artifact_id"]))["evidence"][-1]
    assert "report_file" in evidence["details"] and "modules" not in evidence["details"]
    assert (await waiver(hub, candidate))["state"] == "waived"
    assert await request_state(hub, candidate) == "integrating"


@pytest.mark.parametrize("details", [
    A_DEFINITION,
    {},  # The domain said nothing.
    {"review_scope": "none found"},
    {"review_scope": {"version": 1}},
    {"review_scope": {"definitions": 0}},
    {"review_scope": {"definitions": None}},
    {"review_scope": {"definitions": "false"}},
])
async def test_under_definitions_anything_but_an_explicit_none_found_keeps_the_reviewer(case, details):
    hub, run, _ = case
    await choose_scope(hub, "definitions")
    _, candidate = await staged(hub, run, "With a definition, or unknown")
    await validated(hub, candidate, **details)
    assert await request_state(hub, candidate) == "pending"
    assert (await waiver(hub, candidate))["state"] == "reviewed"
    [kept] = await events(hub, "review.kept")
    assert await events(hub, "review.waived") == [] and kept["reason"].startswith("A reviewer is assigned: ")
    if details == A_DEFINITION:
        assert kept["reason"] == "A reviewer is assigned: Lib/A.lean line 3 (def, added) is not a plain theorem left alone."
    # It is reviewed as under `all`, to the end.
    reviewer = await select_review(hub, candidate["review_task_id"], run["id"])
    await accept(hub, reviewer)
    assert await request_state(hub, candidate) == "integrating"
    artifact = await hub.artifact(candidate["artifact_id"])
    assert artifact["review_waiver"] is None and artifact["review_acceptance"]["reviewer_id"] == reviewer["worker_id"]


async def test_a_finding_is_asked_only_for_candidates_staged_under_definitions(case):
    hub, run, _ = case
    _, under_all = await staged(hub, run, "Staged under all")
    await choose_scope(hub, "none")
    _, under_none = await staged(hub, run, "Staged under none")
    assert not await hub.review_finding_wanted(under_all["artifact_id"])
    assert not await hub.review_finding_wanted(under_none["artifact_id"])
    assert not await hub.review_finding_wanted("no such candidate")


# -- A change of the scope reaches the candidates staged after it ---------------------------------------

async def test_a_candidate_keeps_the_scope_it_was_staged_under(case):
    hub, run, _ = case
    _, strict = await staged(hub, run, "Staged under all")
    await choose_scope(hub, "none")
    _, lenient = await staged(hub, run, "Staged under none")
    await choose_scope(hub, "all")
    _, later = await staged(hub, run, "Staged under all again")
    for candidate in (strict, lenient, later):
        await validated(hub, candidate)
    assert [await request_state(hub, candidate) for candidate in (strict, lenient, later)] == [
        "pending", "integrating", "pending"]
    assert await waiver(hub, strict) is None and await waiver(hub, later) is None


# -- Through the Integrator's batch to the Library -------------------------------------------------------

async def test_a_waived_candidate_is_published_with_the_batch_and_says_that_it_was_waived(case):
    hub, run, now = case
    await choose_scope(hub, "none")
    author, candidate = await staged(hub, run, "Published without a reviewer")
    await validated(hub, candidate)
    queue = await hub.integration_queue()
    assert [(item["candidate_id"], item["waived"], item["reviewer_id"]) for item in queue["reviews"]] == [
        (candidate["artifact_id"], True, None)]
    assignment, batch, frozen = await publish_batch(hub, run, now)
    assert [item["candidate_id"] for item in batch["items"]] == [candidate["artifact_id"]]
    # Where a reviewed candidate names its reviewer, a waived one names the Integrator of its batch.
    assert batch["items"][0]["reviewer_id"] == assignment["worker_id"]
    assert hub._repository().head() == frozen["commit"]
    artifact = await hub.artifact(candidate["artifact_id"])
    assert artifact["status"] == "accepted" and await request_state(hub, candidate) == "resolved"
    assert (await hub.task(candidate["review_task_id"]))["state"] == "done"
    publication = await one(hub, "SELECT * FROM repository_publications WHERE candidate_id=?", candidate["artifact_id"])
    report = json.loads(publication["review_json"])
    assert publication["reviewer_id"] == assignment["worker_id"] == report["integrator_id"]
    assert report["review_phase"] == "waived" and report["review_waiver"]["scope"] == "none"
    assert report["verdict"] == "approve" and report["rationale"].startswith("No independent review")
    receipt = await one(hub, "SELECT * FROM peer_review_receipts WHERE candidate_id=?", candidate["artifact_id"])
    assert (receipt["verdict"], receipt["reviewer_id"]) == ("approve", assignment["worker_id"])
    assert receipt["rationale"].startswith("No independent review")
    assert (await events(hub, "review.submitted"))[-1]["waived"] is True
    # The record is the author's news: it is addressed to nobody, so the Integrator is not sent it.
    host = (await one(hub, "SELECT host_task_id FROM review_requests WHERE task_id=?", candidate["review_task_id"]))["host_task_id"]
    record = await one(hub, "SELECT task_id,worker_id FROM events WHERE kind='review.submitted' ORDER BY sequence DESC")
    assert record["worker_id"] is None and record["task_id"] == host
    counts = await hub.db.call(lambda c: review_counts(c, [host]))
    assert counts[host] == {"total": 1, "open": 0, "accepted": 0, "waived": 1, "changes": 0, "ended": 0}
    assert len(await events(hub, "artifact.published")) == 1
    # The Integrator stays: only a reviewer is retired by a publication. No reviewer ever existed.
    integrator = await hub.worker(assignment["worker_id"])
    assert integrator["state"] != "retired" and integrator["work_intention"] == "waiting"
    assert await reviewers(hub) == []
    assert (await hub.integration_queue())["reviews"] == []
    published = (await hub.repository_status())["publications"]
    assert [(item["candidate_id"], item["waived"]) for item in published] == [(candidate["artifact_id"], True)]


async def test_reviewed_and_waived_candidates_share_a_batch(case):
    hub, run, now = case
    _, reviewed = await staged(hub, run, "Reviewed")
    reviewer = await select_review(hub, reviewed["review_task_id"], run["id"])
    await accept(hub, reviewer)
    await hub.ordinary_turn_completed(reviewer["worker_id"], reviewer["id"])
    await choose_scope(hub, "none")
    _, waived = await staged(hub, run, "Waived")
    await validated(hub, waived)
    assert (await hub.db.call(hub._batch_waiting))["count"] == 2
    assignment, batch, _ = await publish_batch(hub, run, now)
    by_candidate = {item["candidate_id"]: item["reviewer_id"] for item in batch["items"]}
    assert by_candidate == {reviewed["artifact_id"]: reviewer["worker_id"], waived["artifact_id"]: assignment["worker_id"]}
    for candidate in (reviewed, waived):
        assert (await hub.artifact(candidate["artifact_id"]))["status"] == "accepted"
    assert (await hub.worker(reviewer["worker_id"]))["state"] == "retired"
    assert (await hub.worker(assignment["worker_id"]))["state"] != "retired"
    published = {item["candidate_id"]: item["waived"] for item in (await hub.repository_status())["publications"]}
    assert published == {reviewed["artifact_id"]: False, waived["artifact_id"]: True}


async def test_the_integrator_is_shown_that_a_contribution_had_no_reviewer(case):
    hub, run, now = case
    await choose_scope(hub, "definitions")
    _, candidate = await staged(hub, run, "Waived, for the Integrator to see")
    await validated(hub, candidate, **NO_DEFINITIONS)
    now[0] += BATCH_DELAY_MS
    assignment = await choose(hub, run)
    [entry] = await hub.batch_contributions(worker_actor(assignment))
    assert entry["acceptance"]["waived"] is True
    report = entry["acceptance"]["report"]
    assert report["review_phase"] == "waived" and report["candidate_id"] == candidate["artifact_id"]
    assert report["review_waiver"]["finding"] == NO_DEFINITIONS["review_scope"]
    assert "integration_notes" not in report
    assert "review waived; No independent review" in _contribution_summary(entry["artifact"], report)


async def test_a_waived_candidate_can_be_deferred_and_retried(case):
    hub, run, now = case
    await choose_scope(hub, "none")
    _, candidate = await staged(hub, run, "Deferred, then retried")
    await validated(hub, candidate)
    now[0] += BATCH_DELAY_MS
    assignment = await choose(hub, run)
    await command(hub, "integrator.defer", {"candidate_id": candidate["artifact_id"], "reason": "Needs another first."},
                  worker_actor(assignment))
    assert await request_state(hub, candidate) == "integrating"
    assert (await hub.db.call(hub._batch_waiting))["count"] == 0
    retried = await command(hub, "integrator.retry", {"candidate_id": candidate["artifact_id"],
                                                      "reason": "The other one is in the Library."})
    assert retried["queued_for_next_batch"] is True


async def test_a_withdrawn_waived_candidate_leaves_the_queue(case):
    hub, run, _ = case
    await choose_scope(hub, "none")
    author, candidate = await staged(hub, run, "Withdrawn by its author")
    await validated(hub, candidate)
    await command(hub, "artifact.withdraw", {"artifact_id": candidate["artifact_id"], "reason": "Superseded."},
                  worker_actor(author))
    assert await request_state(hub, candidate) != "integrating"
    assert (await hub.db.call(hub._batch_waiting))["count"] == 0
    assert await hub.db.call(lambda c: hub._batch_eligible(c)) == []


async def test_a_file_that_is_neither_lean_nor_markdown_keeps_the_reviewer_and_says_why(case):
    hub, run, _ = case
    await choose_scope(hub, "definitions")
    _, candidate = await staged(hub, run, "Changes the lakefile")
    await validated(hub, candidate, review_scope={"version": 1, "definitions": True, "compared": 0,
                                                  "path": "lakefile.toml", "line": 0, "command": "",
                                                  "reason": "other_file"})
    assert (await waiver(hub, candidate))["state"] == "reviewed" and await request_state(hub, candidate) == "pending"
    assert (await events(hub, "review.kept"))[-1]["reason"] == (
        "A reviewer is assigned: lakefile.toml is neither a Lean file nor Markdown, and only a reviewer reads such a file.")


async def test_a_waived_candidate_is_accepted_whoever_integrates_it(case, monkeypatch):
    hub, run, now = case
    await choose_scope(hub, "none")
    _, candidate = await staged(hub, run, "Integrated by someone who could not review it")
    await validated(hub, candidate)
    # The Integrator of the batch stands where a reviewer would; it need not be independent of the author.
    monkeypatch.setattr(hub, "_independent", lambda c, binding, reviewer: False)
    await publish_batch(hub, run, now)
    assert (await hub.artifact(candidate["artifact_id"]))["status"] == "accepted"
    assert await request_state(hub, candidate) == "resolved"
