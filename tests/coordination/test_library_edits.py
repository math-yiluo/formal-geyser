"""Operator edits of the Library from outside the task pipeline (library_edit.py), without models."""

import asyncio
import json
from contextlib import contextmanager
from uuid import uuid4

import pytest

from formal_geyser.coordination import library_edit
from formal_geyser.coordination.batch_integration import BATCH_DELAY_MS
from formal_geyser.coordination.errors import HubError
from formal_geyser.coordination.hub import Hub
from formal_geyser.coordination.library_edit import RESTARTED, latest_recorded_publication
from formal_geyser.coordination.models import Actor, Command, Role, ValidationReport
from formal_geyser.coordination.repository import RepositoryStore
from tests.coordination.lifecycle_helpers import select_review
from tests.coordination.publication_helpers import file_payload, new_hub
from tests.coordination.review_helpers import accept
from tests.coordination.test_collaborative_core import (
    claim,
    command,
    machine,
    publish,
    quiet,
    start,
    worker_actor,
)
from tests.coordination.test_integrator_batches import choose, ready
from tests.coordination.test_integrator_publication_boundaries import (
    freeze,
    prepare,
    runner,
    submit,
    validate,
)

LIBRARY = {
    "README.md": b"# The Library\n",
    "Algebra/Group.md": b"# Groups\n\nA group is a monoid with inverses.\n",
    "Algebra/Ring.md": b"# Rings\n",
    "data/values.json": b"[1, 2, 3]\n",
    "wiki/README.md": b"# Notes\n",
}


class Domain:
    """A domain validation of the final tree: records what it is asked and answers each call with
    the next verdict; `gate`, when set, holds every call until it is opened."""

    name = "fake"

    def __init__(self, *verdicts):
        self.verdicts = list(verdicts)
        self.calls = []
        self.gate: asyncio.Event | None = None
        self.failure: Exception | None = None

    async def validate_library_edit(self, hub, task, artifact, snapshot, changed, *, lane):
        self.calls.append({"snapshot": snapshot, "changed": list(changed), "head": artifact["integration_base_commit"],
                           "task": task, "artifact": artifact, "lane": lane})
        if self.gate is not None:
            await self.gate.wait()
        if self.failure is not None:
            failure, self.failure = self.failure, None
            raise failure
        verdict = self.verdicts.pop(0) if self.verdicts else "accepted"
        details = {"integration_snapshot": snapshot, "checks": ["the synthetic final-tree check"]}
        if verdict != "accepted":
            details["reason"] = "The synthetic final tree does not build."
        return ValidationReport(verdict=verdict, policy="general.peer@1", details=details)


@pytest.fixture
async def edit_case(tmp_path, monkeypatch):
    hub = await new_hub(tmp_path / "project", files=LIBRARY)
    now = [1_800_000_000_000]
    hub.clock = lambda: now[0]
    domain = Domain()
    hub._library_edit_plugin = lambda: domain
    monkeypatch.setattr(library_edit, "DOOR_POLL_SECONDS", 0.01)
    await hub.db.call(hub._enable_integrator, write=True)
    try:
        yield hub, now, domain, tmp_path
    finally:
        await hub.close()


def head(hub):
    return hub._repository().head()


def files_at(hub, commit):
    snapshot = hub._repository().snapshot(commit, hub.blobs)
    return {item["path"]: hub.blobs.get(item["sha256"]) for item in hub.blobs.get_json(snapshot)["files"]}


def source(tmp_path, files):
    directory = tmp_path / f"edit-{uuid4().hex[:8]}"
    for path, body in files.items():
        target = directory / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(body)
    directory.mkdir(exist_ok=True)
    return directory


async def stage(hub, tmp_path, files=None, *, deletions=None, base=None, summary="Correct the group page."):
    payload = {"base_commit": base or head(hub), "summary": summary}
    if files is not None:
        payload["source_dir"] = str(source(tmp_path, files))
    if deletions is not None:
        payload["deletions"] = deletions
    edit = await command(hub, "library.edit.stage", payload)
    assert edit["state"] == "checking"
    return await hub.drive_library_edit(edit["id"])


async def published(hub, edit, **options):
    await command(hub, "library.edit.publish", {"edit_id": edit["id"], **options})
    return await hub.drive_library_edit(edit["id"])


async def door(hub):
    return await hub.db.read(hub._library_door)


async def test_an_edit_adds_replaces_and_deletes_files(edit_case):
    hub, _, domain, tmp_path = edit_case
    before = head(hub)
    edit = await stage(hub, tmp_path, {"Algebra/Group.md": b"# Groups\n\nA group is a monoid whose elements are invertible.\n",
                                       "Algebra/Field.md": b"# Fields\n"},
                       deletions=["data/values.json"])
    assert edit["state"] == "checked", edit["error"]
    check = edit["check"]
    assert (check["target_head"], check["changed"], check["written"], check["deleted"]) == (before, 3, 2, 1)
    assert check["lean_changed"] is True  # It deletes a JSON file: more than Markdown.
    assert "three-way application to the head, refused on conflict" in check["checks"]["applied"]
    assert "the synthetic final-tree check" in check["checks"]["applied"]
    assert any("independent review" in item for item in check["checks"]["not_applied"])
    assert head(hub) == before  # A check publishes nothing.
    assert edit["source"]["deletions"] == ["data/values.json"]

    done = await published(hub, edit)
    assert done["state"] == "published" and await door(hub) is None
    after = head(hub)
    assert after == done["commit_sha"] == done["publication"]["commit_sha"] != before
    files = files_at(hub, after)
    assert files["Algebra/Group.md"].endswith(b"invertible.\n") and files["Algebra/Field.md"] == b"# Fields\n"
    assert "data/values.json" not in files and files["Algebra/Ring.md"] == LIBRARY["Algebra/Ring.md"]
    publication = done["publication"]
    assert (publication["previous_head"], publication["base_commit"], publication["paths"], publication["written"],
            publication["deleted"], publication["lean_changed"]) == (before, before, 3, 2, 1, 1)
    # The new head is recorded, so worker checkouts, Git sync and the Library's views move to it.
    assert await hub.db.read(lambda c: hub._repository_head_recorded(c, after))
    assert await hub.db.read(latest_recorded_publication) == after
    status = await hub.repository_status()
    assert status["head"] == after and not status["reconciliation_required"]
    assert [item["commit_sha"] for item in status["library_edits"]] == [after]
    events = await hub.db.read(lambda c: [row[0] for row in c.execute(
        "SELECT kind FROM events WHERE kind GLOB 'library.*' OR kind='repository.edit_published' ORDER BY sequence")])
    assert events == ["library.edit_staged", "library.edit_checked", "library.edit_publish_requested",
                      "library.edit_door_entered", "library.edit_committing", "repository.edit_published"]
    # The domain validated the exact tree that became the head, applied to that head.
    assert domain.calls[-1]["snapshot"] == hub._repository().snapshot(after, hub.blobs)
    assert domain.calls[-1]["head"] == before
    assert domain.calls[-1]["changed"] == ["Algebra/Field.md", "Algebra/Group.md", "data/values.json"]


async def test_a_conflict_is_refused_with_its_paths(edit_case):
    hub, _, _, tmp_path = edit_case
    base = head(hub)
    first = await stage(hub, tmp_path, {"Algebra/Group.md": b"# Groups, first wording\n"})
    second = await stage(hub, tmp_path, {"Algebra/Group.md": b"# Groups, second wording\n",
                                         "Algebra/Ring.md": b"# Rings, corrected\n"}, base=base)
    assert second["state"] == "checked"
    await published(hub, first)
    moved = head(hub)
    again = await command(hub, "library.edit.check", {"edit_id": second["id"]})
    assert again["state"] == "checking"
    refused = await hub.drive_library_edit(second["id"])
    assert refused["state"] == "refused"
    assert refused["check"]["conflicts"] == ["Algebra/Group.md"]
    assert "Algebra/Group.md" in refused["error"] and "<<<<<<<" not in refused["error"]
    assert head(hub) == moved
    with pytest.raises(HubError) as unchecked:
        await command(hub, "library.edit.publish", {"edit_id": second["id"]})
    assert unchecked.value.code == "LIBRARY_EDIT_NOT_CHECKED"


async def test_the_edit_is_applied_to_the_head_of_its_publication(edit_case):
    hub, _, domain, tmp_path = edit_case
    base = head(hub)
    group = await stage(hub, tmp_path, {"Algebra/Group.md": b"# Groups, corrected\n"})
    assert group["check"]["target_head"] == base
    ring = await stage(hub, tmp_path, {"Algebra/Ring.md": b"# Rings, corrected\n"})
    await published(hub, ring)
    between = head(hub)
    done = await published(hub, group)
    assert done["state"] == "published" and done["target_head"] == between
    files = files_at(hub, head(hub))
    assert files["Algebra/Group.md"] == b"# Groups, corrected\n" and files["Algebra/Ring.md"] == b"# Rings, corrected\n"
    assert domain.calls[-1]["head"] == between  # Validated again on the head it was applied to.
    assert done["publication"]["base_commit"] == base


async def test_an_edit_that_changes_nothing_or_names_a_bad_base_is_refused(edit_case):
    hub, _, _, tmp_path = edit_case
    same = await stage(hub, tmp_path, {"Algebra/Ring.md": LIBRARY["Algebra/Ring.md"]})
    assert same["state"] == "refused" and "changes nothing" in same["error"]
    absent = await stage(hub, tmp_path, deletions=["Algebra/Missing.md"])
    assert absent["state"] == "refused" and "its base does not hold" in absent["error"]
    unknown = await stage(hub, tmp_path, {"Algebra/Ring.md": b"# Rings\n\nMore.\n"}, base="1" * 40)
    assert unknown["state"] == "refused" and "not a commit" in unknown["error"]
    case = await stage(hub, tmp_path, {"algebra/group.md": b"# Lower case\n"})
    assert case["state"] == "refused" and "case collision" in case["error"]


async def test_the_operators_paths_follow_the_librarys_rules(edit_case):
    hub, _, _, tmp_path = edit_case
    for deletions in (["taskhub/state.json"], ["../outside.md"], [".git/config"], ["drafts/plan.md"]):
        with pytest.raises(HubError) as refused:
            await command(hub, "library.edit.stage", {"base_commit": head(hub), "summary": "Remove a file.",
                                                       "deletions": deletions})
        assert refused.value.code == "INVALID_PATH"
    reserved = await stage(hub, tmp_path, {"taskhub/notes.md": b"# Not the Library's\n"})
    assert reserved["state"] == "refused" and "taskhub/" in reserved["error"]
    both = await stage(hub, tmp_path, {"Algebra/Ring.md": b"# Rings, again\n"}, deletions=["Algebra/Ring.md"])
    assert both["state"] == "refused" and "both written and deleted" in both["error"]
    # What a snapshot leaves out of a directory is not read: a .git folder or build output.
    skipped = await stage(hub, tmp_path, {"Algebra/Ring.md": b"# Rings, edited\n", ".git/HEAD": b"ref\n",
                                          ".lake/build/x": b"compiled\n"})
    assert skipped["state"] == "checked" and skipped["check"]["changed"] == 1
    for payload in ({"summary": "No base.", "deletions": ["Algebra/Ring.md"]},
                    {"base_commit": head(hub), "summary": " ", "deletions": ["Algebra/Ring.md"]},
                    {"base_commit": head(hub), "summary": "Nothing."},
                    {"base_commit": head(hub), "summary": "Relative.", "source_dir": "relative/dir"},
                    {"base_commit": head(hub), "summary": "Unknown.", "deletions": ["Algebra/Ring.md"], "force": True}):
        with pytest.raises(HubError) as invalid:
            await command(hub, "library.edit.stage", payload)
        assert invalid.value.code == "INVALID_INPUT"


async def test_instance_wording_refuses_the_edit_before_validation(edit_case):
    hub, _, domain, tmp_path = edit_case
    edit = await stage(hub, tmp_path, {"Algebra/Group.md": b"# Groups\n\nWorker 12 proved this for Task 4031.\n"})
    assert edit["state"] == "refused"
    assert "this edit adds or changes in Library files" in edit["error"]
    assert "Correct these lines in the edit's source directory" in edit["error"]
    assert edit["check"]["instance_wording"]["lines"][0]["path"] == "Algebra/Group.md"
    assert domain.calls == []  # Refused before the domain's validation.


async def test_public_notes_keep_their_entry_point(edit_case):
    hub, _, _, tmp_path = edit_case
    edit = await stage(hub, tmp_path, deletions=["wiki/README.md"])
    assert edit["state"] == "refused" and "wiki/README.md" in edit["error"]
    page = await stage(hub, tmp_path, {"wiki/Groups.md": b"# Groups\n\nSee the Library's group page.\n"})
    assert page["state"] == "checked"
    assert any("public notes" in item for item in page["check"]["checks"]["applied"])
    assert page["check"]["lean_changed"] is False


async def test_only_the_operator_may_edit_the_library(edit_case):
    hub, _, _, tmp_path = edit_case
    edit = await stage(hub, tmp_path, {"Algebra/Ring.md": b"# Rings, corrected\n"})
    worker = await command(hub, "worker.register")
    for actor in (Actor(role=Role.WORKER, worker_id=worker["id"]), Actor(role=Role.RUNNER),
                  Actor(role=Role.VALIDATOR)):
        for name, payload in (("library.edit.stage", {"base_commit": head(hub), "summary": "Mine.",
                                                      "deletions": ["Algebra/Ring.md"]}),
                              ("library.edit.check", {"edit_id": edit["id"]}),
                              ("library.edit.publish", {"edit_id": edit["id"]}),
                              ("library.edit.cancel", {"edit_id": edit["id"]}),
                              ("library.edit.status", {})):
            with pytest.raises(HubError) as refused:
                await command(hub, name, payload, actor)
            assert refused.value.code == "FORBIDDEN"
    assert (await command(hub, "library.edit.status", {"edit_id": edit["id"]}))["state"] == "checked"


async def test_commands_are_idempotent_by_key(edit_case):
    hub, _, _, tmp_path = edit_case
    payload = {"base_commit": head(hub), "summary": "Delete the values.", "deletions": ["data/values.json"]}
    first = await command(hub, "library.edit.stage", payload, key="edit-key")
    again = await command(hub, "library.edit.stage", payload, key="edit-key")
    assert again["id"] == first["id"]
    assert await hub.db.read(lambda c: c.execute("SELECT count(*) FROM library_edits").fetchone()[0]) == 1
    with pytest.raises(HubError) as conflict:
        await command(hub, "library.edit.stage", {**payload, "summary": "Another."}, key="edit-key")
    assert conflict.value.code == "IDEMPOTENCY_CONFLICT"


async def test_a_failing_final_validation_publishes_nothing(edit_case):
    hub, _, domain, tmp_path = edit_case
    edit = await stage(hub, tmp_path, {"Algebra/Ring.md": b"# Rings, corrected\n"})
    assert edit["state"] == "checked"
    before = head(hub)
    domain.verdicts = ["rejected"]
    refused = await published(hub, edit)
    assert refused["state"] == "refused" and "does not build" in refused["error"]
    assert head(hub) == before and await door(hub) is None
    assert refused["publication"] is None and refused["check"]["verdict"] == "rejected"
    domain.verdicts = ["unavailable"]
    await command(hub, "library.edit.check", {"edit_id": edit["id"]})
    assert (await hub.drive_library_edit(edit["id"]))["state"] == "refused"
    assert head(hub) == before


async def test_a_check_builds_on_a_validations_lane_and_a_publication_on_the_integrators(edit_case):
    """A check holds nothing and may build for hours: on the Integrator's lane it would have the
    machine before every worker's check and count among the Integrator's own jobs. The publication
    holds the door, when no batch validates, and builds little after the check."""
    hub, _, domain, tmp_path = edit_case
    edit = await stage(hub, tmp_path, {"Algebra/Ring.md": b"# Rings, corrected\n"})
    assert [call["lane"] for call in domain.calls] == ["official"]
    await command(hub, "library.edit.check", {"edit_id": edit["id"]})
    await hub.drive_library_edit(edit["id"])
    assert (await published(hub, edit))["state"] == "published"
    assert [call["lane"] for call in domain.calls] == ["official", "official", "integrator"]


async def test_an_unexpected_failure_settles_the_edit_and_lets_go_of_the_door(edit_case):
    """A failure no check foresaw must not leave the work to be started again every scan: a
    check would repeat it for ever, and a publication would keep every batch out meanwhile."""
    hub, _, domain, tmp_path = edit_case
    domain.failure = RuntimeError("the validation broke")
    edit = await stage(hub, tmp_path, {"Algebra/Ring.md": b"# Rings, corrected\n"})
    assert edit["state"] == "refused" and "RuntimeError: the validation broke" in edit["error"]
    await command(hub, "library.edit.check", {"edit_id": edit["id"]})
    edit = await hub.drive_library_edit(edit["id"])
    assert edit["state"] == "checked"
    before = head(hub)
    domain.failure = RuntimeError("the validation broke again")
    back = await published(hub, edit)
    assert back["state"] == "checked" and "RuntimeError: the validation broke again" in back["error"]
    assert await door(hub) is None and head(hub) == before and back["publication"] is None
    assert (await published(hub, back))["state"] == "published"


def test_an_edit_does_not_change_the_files_that_name_a_lean_librarys_environment():
    """Their change is not judged by a validation that builds in the registered environment."""
    for name in ("lean-toolchain", "lean-environment.lock.json", "lake-manifest.json", "lakefile.lean",
                 "lakefile.toml", "Lean-Toolchain"):
        assert "environment" in library_edit.edit_path_problem(name, environment=True)
        assert library_edit.edit_path_problem(name) is None  # Another domain's Library has no such files.
    for path in ("notes/lean-toolchain", "Algebra/lakefile.lean", "lean-toolchain.md"):
        assert library_edit.edit_path_problem(path, environment=True) is None


async def test_an_unavailable_validation_returns_the_edit_for_another_try(edit_case):
    hub, _, domain, tmp_path = edit_case
    edit = await stage(hub, tmp_path, {"Algebra/Ring.md": b"# Rings, corrected\n"})
    domain.verdicts = ["unavailable"]
    attempts = []

    @contextmanager
    def validation_attempt(kind, identity, generation=0):
        attempts.append((kind, identity, generation))
        yield
    domain.validation_attempt = validation_attempt
    back = await published(hub, edit)
    assert back["state"] == "checked" and await door(hub) is None
    assert (await published(hub, back))["state"] == "published"
    # Each publish request binds its own Lean validation attempt, so a new request is never
    # answered with the job that ended unavailable; the tree and environment are the same.
    [(kind, first, one), (_, second, two)] = attempts
    assert kind == "library-edit" and first == second and first.startswith(edit["id"] + ":") and one < two


async def ready_batch(hub, now, run):
    """An accepted contribution and the Integrator assigned to its new batch, not yet prepared."""
    await ready(hub, run, "Independent contribution")
    now[0] += BATCH_DELAY_MS
    assignment = await choose(hub, run)
    assert assignment is not None
    return assignment


async def finish_batch(hub, assignment):
    await validate(hub, assignment)
    await submit(hub, assignment)
    await quiet(hub, assignment)
    return await hub.db.read(lambda c: dict(c.execute(
        "SELECT * FROM integration_batches ORDER BY created_at DESC LIMIT 1").fetchone()))


async def validate_frozen(hub, assignment):
    """The validation of the round freeze() froze."""
    batch = await hub.db.call(lambda c: hub._batch(c))
    reports = {item["candidate_id"]: {"verdict": "accepted", "policy": "general.peer@1", "qualifications": [],
                                      "details": {"integration_snapshot": batch["round"]["snapshot_sha"],
                                                  "fresh_integrated_validation": True}}
               for item in batch["items"] if item["state"] == "included"}
    return await command(hub, "integrator.validation", {"round_id": batch["round_id"], "reports": reports},
                         runner(assignment))


async def settled(hub, edit_id, phase="waiting"):
    for _ in range(500):
        view = await hub.db.read(lambda c: hub._library_edit_view(c, edit_id))
        if view["state"] == "publishing" and view["phase"] == phase:
            return view
        await asyncio.sleep(0.01)
    raise AssertionError(f"Edit {edit_id} never reached {phase}")


async def test_publication_waits_for_a_bound_batch_which_publishes_untouched(edit_case):
    hub, now, domain, tmp_path = edit_case
    run = await start(hub)
    assignment = await ready_batch(hub, now, run)
    await prepare(hub, assignment)
    bound = head(hub)
    edit = await stage(hub, tmp_path, {"Algebra/Ring.md": b"# Rings, corrected\n"})
    await command(hub, "library.edit.publish", {"edit_id": edit["id"]})
    work = asyncio.create_task(hub.drive_library_edit(edit["id"]))
    waiting = await settled(hub, edit["id"])
    assert waiting["door"]["waiting_for"]["reason"] == "a round of it is bound to the head"
    states = [waiting["door"]["waiting_for"]["state"]]
    for step in (freeze, validate_frozen, submit):  # Frozen, validated, publishing: it waits.
        await step(hub, assignment)
        await asyncio.sleep(0.05)  # Many polls of the door.
        view = await settled(hub, edit["id"])
        states.append(view["door"]["waiting_for"]["state"])
        assert view["door"]["waiting_for"]["reason"] == "a round of it is bound to the head"
    assert states == ["prepared", "frozen", "validated", "publishing"], states
    await quiet(hub, assignment)
    batch = await hub.db.read(lambda c: dict(c.execute(
        "SELECT * FROM integration_batches ORDER BY created_at DESC LIMIT 1").fetchone()))
    assert batch["state"] == "published" and head(hub) != bound  # The batch published as prepared.
    batch_head = head(hub)
    done = await asyncio.wait_for(work, 10)
    assert done["state"] == "published" and done["target_head"] == batch_head
    files = files_at(hub, head(hub))
    assert files["Algebra/Ring.md"] == b"# Rings, corrected\n"
    assert any(path.startswith("results/") for path in files)  # The batch's contribution stays.
    assert domain.calls[-1]["head"] == batch_head


async def test_an_integrator_working_on_an_unbound_batch_keeps_the_edit_out(edit_case):
    hub, now, _, tmp_path = edit_case
    run = await start(hub)
    assignment = await ready_batch(hub, now, run)
    edit = await stage(hub, tmp_path, {"Algebra/Ring.md": b"# Rings, corrected\n"})
    await command(hub, "library.edit.publish", {"edit_id": edit["id"]})
    work = asyncio.create_task(hub.drive_library_edit(edit["id"]))
    waiting = await settled(hub, edit["id"])
    assert waiting["door"]["waiting_for"]["reason"] == "the Integrator is working on it"
    # The batch was handed over before the request: it prepares and publishes as usual.
    await prepare(hub, assignment)
    await finish_batch(hub, assignment)
    done = await asyncio.wait_for(work, 10)
    assert done["state"] == "published"


async def test_no_batch_is_admitted_while_an_edit_holds_the_door(edit_case):
    hub, now, domain, tmp_path = edit_case
    run = await start(hub)
    await ready(hub, run, "Waiting contribution")
    now[0] += BATCH_DELAY_MS
    edit = await stage(hub, tmp_path, {"Algebra/Ring.md": b"# Rings, corrected\n"})
    await command(hub, "library.edit.publish", {"edit_id": edit["id"]})
    assert await choose(hub, run) is None  # Held from the request on.
    domain.gate = asyncio.Event()
    work = asyncio.create_task(hub.drive_library_edit(edit["id"]))
    await settled(hub, edit["id"], "validating")
    assert await choose(hub, run) is None
    assert (await hub.integration_queue())["library_edit"]["phase"] == "validating"
    domain.gate.set()
    assert (await asyncio.wait_for(work, 10))["state"] == "published"
    assignment = await choose(hub, run)
    assert assignment is not None  # Let go: the next batch starts on the edit's head.
    plan = await prepare(hub, assignment)
    assert plan["target_head"] == head(hub)


async def test_the_reserve_refuses_a_batch_while_an_edit_is_inside_the_door(edit_case):
    # Not reachable while the door works (an edit enters only while the Integrator works on no
    # batch): the reserve is the last guard of the head the edit is publishing.
    hub, now, _, tmp_path = edit_case
    run = await start(hub)
    assignment = await ready_batch(hub, now, run)
    edit = await stage(hub, tmp_path, {"Algebra/Ring.md": b"# Rings, corrected\n"})
    await command(hub, "library.edit.publish", {"edit_id": edit["id"]})
    await hub.db.call(lambda c: c.execute("UPDATE library_edits SET phase='applying' WHERE id=?", (edit["id"],)),
                      write=True)
    with pytest.raises(HubError) as refused:
        await prepare(hub, assignment)
    assert refused.value.code == "LIBRARY_EDIT_PUBLISHING"


async def test_cancel_releases_a_waiting_edit(edit_case):
    hub, now, _, tmp_path = edit_case
    run = await start(hub)
    assignment = await ready_batch(hub, now, run)
    await prepare(hub, assignment)
    edit = await stage(hub, tmp_path, {"Algebra/Ring.md": b"# Rings, corrected\n"})
    await command(hub, "library.edit.publish", {"edit_id": edit["id"]})
    work = asyncio.create_task(hub.drive_library_edit(edit["id"]))
    await settled(hub, edit["id"])
    cancelled = await command(hub, "library.edit.cancel", {"edit_id": edit["id"], "reason": "Not needed."})
    assert cancelled["state"] == "cancelled" and await door(hub) is None
    assert (await asyncio.wait_for(work, 10))["state"] == "cancelled"
    with pytest.raises(HubError) as ended:
        await command(hub, "library.edit.publish", {"edit_id": edit["id"]})
    assert ended.value.code == "LIBRARY_EDIT_NOT_CHECKED"
    await finish_batch(hub, assignment)  # The batch was never touched.


async def test_the_hold_ends_with_its_life(edit_case):
    hub, now, _, tmp_path = edit_case
    run = await start(hub)
    assignment = await ready_batch(hub, now, run)
    await prepare(hub, assignment)
    edit = await stage(hub, tmp_path, {"Algebra/Ring.md": b"# Rings, corrected\n"})
    await command(hub, "library.edit.publish", {"edit_id": edit["id"], "hold_minutes": 1})
    work = asyncio.create_task(hub.drive_library_edit(edit["id"]))
    await settled(hub, edit["id"])
    now[0] += 60_000
    back = await asyncio.wait_for(work, 10)
    assert back["state"] == "checked" and "hold's life ended" in back["error"] and await door(hub) is None
    for minutes in (0, library_edit.HOLD_MAX_MINUTES + 1, 2.5):
        with pytest.raises(HubError):
            await command(hub, "library.edit.publish", {"edit_id": edit["id"], "hold_minutes": minutes})


async def test_the_timer_ends_an_expired_hold_and_starts_due_work(edit_case):
    hub, now, _, tmp_path = edit_case
    payload = {"base_commit": head(hub), "summary": "Delete the values.", "deletions": ["data/values.json"]}
    edit = await command(hub, "library.edit.stage", payload)
    hub.tend_library_edits()
    for _ in range(500):
        if (await command(hub, "library.edit.status", {"edit_id": edit["id"]}))["state"] == "checked":
            break
        await asyncio.sleep(0.01)
    else:
        raise AssertionError("The timer did not check the staged edit")
    run = await start(hub)
    assignment = await ready_batch(hub, now, run)
    await prepare(hub, assignment)
    await command(hub, "library.edit.publish", {"edit_id": edit["id"], "hold_minutes": 1})
    hub.tend_library_edits()
    await settled(hub, edit["id"])
    now[0] += 60_000
    await asyncio.sleep(0.05)
    hub.__dict__["_library_edit_due"] = True
    for _ in range(500):
        hub.tend_library_edits()
        if await door(hub) is None:
            break
        await asyncio.sleep(0.01)
    assert (await command(hub, "library.edit.status", {"edit_id": edit["id"]}))["state"] == "checked"
    for task in hub.library_edit_tasks():
        await asyncio.wait_for(asyncio.gather(task, return_exceptions=True), 10)
    assert hub.library_edit_tasks() == []


async def test_a_restart_releases_the_door(tmp_path, monkeypatch):
    root = tmp_path / "project"
    hub = await new_hub(root, files=LIBRARY)
    hub._library_edit_plugin = lambda: Domain()
    try:
        edit = await stage(hub, tmp_path, {"Algebra/Ring.md": b"# Rings, corrected\n"})
        await command(hub, "library.edit.publish", {"edit_id": edit["id"]})
        await hub.db.call(lambda c: c.execute("UPDATE library_edits SET phase='validating' WHERE id=?",
                                              (edit["id"],)), write=True)
    finally:
        await hub.close()
    hub = Hub(root)
    try:
        view = await command(hub, "library.edit.status", {"edit_id": edit["id"]})
        assert view["state"] == "checked" and view["error"] == RESTARTED and view["phase"] is None
        assert await door(hub) is None
    finally:
        await hub.close()


async def test_a_crash_between_intent_and_branch_move_is_reconciled(tmp_path, monkeypatch):
    root = tmp_path / "project"
    hub = await new_hub(root, files=LIBRARY)
    hub._library_edit_plugin = lambda: Domain()
    before = head(hub)
    original = RepositoryStore.publish

    def crash(self, commit, expected_head):
        raise RuntimeError("TaskHub stopped here")
    try:
        edit = await stage(hub, tmp_path, {"Algebra/Ring.md": b"# Rings, corrected\n"})
        await command(hub, "library.edit.publish", {"edit_id": edit["id"]})
        monkeypatch.setattr(RepositoryStore, "publish", crash)
        with pytest.raises(RuntimeError):
            await hub.drive_library_edit(edit["id"])
        view = await command(hub, "library.edit.status", {"edit_id": edit["id"]})
        assert (view["state"], view["phase"], view["target_head"]) == ("publishing", "committing", before)
        assert head(hub) == before
    finally:
        await hub.close()
    monkeypatch.setattr(RepositoryStore, "publish", original)
    hub = Hub(root)
    hub._library_edit_plugin = lambda: Domain()
    try:
        # The recorded intent keeps the door over the restart, and is completed on the exact head.
        assert (await door(hub))["phase"] == "committing"
        with pytest.raises(HubError) as refused:
            await command(hub, "library.edit.cancel", {"edit_id": edit["id"]})
        assert refused.value.code == "LIBRARY_EDIT_COMMITTING"
        done = await hub.drive_library_edit(edit["id"])
        assert done["state"] == "published" and head(hub) == view["commit_sha"]
        assert await hub.db.read(lambda c: hub._repository_head_recorded(c, head(hub)))
    finally:
        await hub.close()


async def test_a_crash_between_branch_move_and_ledger_record_is_reconciled(edit_case, monkeypatch):
    hub, _, _, tmp_path = edit_case
    original = RepositoryStore.publish

    def moved_then_crash(self, commit, expected_head):
        original(self, commit, expected_head)
        raise RuntimeError("TaskHub stopped here")
    edit = await stage(hub, tmp_path, {"Algebra/Ring.md": b"# Rings, corrected\n"})
    await command(hub, "library.edit.publish", {"edit_id": edit["id"]})
    monkeypatch.setattr(RepositoryStore, "publish", moved_then_crash)
    with pytest.raises(RuntimeError):
        await hub.drive_library_edit(edit["id"])
    monkeypatch.setattr(RepositoryStore, "publish", original)
    view = await command(hub, "library.edit.status", {"edit_id": edit["id"]})
    assert view["phase"] == "committing" and head(hub) == view["commit_sha"]
    assert not await hub.db.read(lambda c: hub._repository_head_recorded(c, head(hub)))
    assert (await hub.repository_status())["reconciliation_required"]
    done = await hub.drive_library_edit(edit["id"])
    assert done["state"] == "published" and done["publication"]["commit_sha"] == head(hub)
    assert await hub.db.read(lambda c: hub._repository_head_recorded(c, head(hub)))


async def test_a_head_moved_outside_the_door_refuses_the_intent(edit_case):
    hub, _, _, tmp_path = edit_case
    edit = await stage(hub, tmp_path, {"Algebra/Ring.md": b"# Rings, corrected\n"})
    other = await stage(hub, tmp_path, {"Algebra/Group.md": b"# Groups, corrected\n"})
    await command(hub, "library.edit.publish", {"edit_id": edit["id"]})
    work = await hub.drive_library_edit(edit["id"])
    assert work["state"] == "published"
    # A recorded intent whose head is gone (moved by something outside the door) is refused.
    await command(hub, "library.edit.publish", {"edit_id": other["id"]})
    stale = "0" * 40
    await hub.db.call(lambda c: c.execute(
        "UPDATE library_edits SET phase='committing',target_head=?,commit_sha=?,validation_json='{}' WHERE id=?",
        (stale, "f" * 40, other["id"])), write=True)
    refused = await hub.drive_library_edit(other["id"])
    assert refused["state"] == "refused" and await door(hub) is None


async def test_a_contribution_on_an_older_base_meets_the_ordinary_conflict(edit_case):
    hub, now, _, tmp_path = edit_case
    run = await start(hub)
    author = await claim(hub, await publish(hub, "Revise the values"), run)
    candidate = await command(hub, "artifact.stage", file_payload(
        hub, author, data={"values": [1, 2, 4]}, path="data/values.json"), worker_actor(author))
    await machine(hub, candidate)
    base = (await hub.artifact(candidate["artifact_id"]))["repository"]["base_commit"]
    edit = await stage(hub, tmp_path, {"data/values.json": b"[1, 2, 3, 5]\n"})
    [overlap] = edit["check"]["overlaps"]
    assert (overlap["candidate_id"], overlap["paths"], overlap["stage"]) == (
        candidate["artifact_id"], ["data/values.json"], "staged")
    await published(hub, edit)
    reviewer = await select_review(hub, candidate["review_task_id"], run["id"])
    await accept(hub, reviewer)
    await hub.ordinary_turn_completed(reviewer["worker_id"], reviewer["id"])
    now[0] += BATCH_DELAY_MS
    assignment = await choose(hub, run)
    plan = await prepare(hub, assignment)
    assert plan["target_head"] == head(hub) != base
    conflicts = json.loads(plan["prepared_json"])["candidate_conflicts"]
    assert conflicts == [{"path": "data/values.json", "candidate_id": candidate["artifact_id"]}]


async def test_a_lean_edit_lets_a_fault_deferral_return(edit_case):
    hub, now, _, tmp_path = edit_case
    run = await start(hub)
    assignment = await ready_batch(hub, now, run)
    batch = await hub.db.read(lambda c: hub._batch(c))
    candidate = batch["items"][0]["candidate_id"]
    await command(hub, "integrator.defer", {"candidate_id": candidate, "reason": "The Lean service failed.",
                                            "retry_after_fault": True}, worker_actor(assignment))
    await command(hub, "integrator.finish_empty", {}, worker_actor(assignment))
    await quiet(hub, assignment)
    now[0] += 1
    assert await hub.db.call(hub._settle_deferred_retries, write=True) == []
    notes = await published(hub, await stage(hub, tmp_path, {"Algebra/Ring.md": b"# Rings, reworded\n"}))
    assert notes["publication"]["lean_changed"] == 0
    assert await hub.db.call(hub._settle_deferred_retries, write=True) == []  # Markdown builds nothing.
    lean = await published(hub, await stage(hub, tmp_path, {"data/values.json": b"[3]\n"}))
    assert lean["publication"]["lean_changed"] == 1
    assert await hub.db.call(hub._settle_deferred_retries, write=True) == [candidate]


async def test_status_names_the_door_and_the_latest_edits(edit_case):
    hub, now, _, tmp_path = edit_case
    run = await start(hub)
    assignment = await ready_batch(hub, now, run)
    await prepare(hub, assignment)
    edit = await stage(hub, tmp_path, {"Algebra/Ring.md": b"# Rings, corrected\n"})
    await command(hub, "library.edit.publish", {"edit_id": edit["id"]})
    other = await stage(hub, tmp_path, {"Algebra/Group.md": b"# Groups, corrected\n"})
    with pytest.raises(HubError) as held:
        await command(hub, "library.edit.publish", {"edit_id": other["id"]})
    assert held.value.code == "LIBRARY_DOOR_HELD"
    status = await command(hub, "library.edit.status")
    assert status["door"]["edit_id"] == edit["id"] and status["door"]["waiting_for"]["state"] == "prepared"
    assert {item["id"] for item in status["edits"]} == {edit["id"], other["id"]}
    assert (await hub.repository_status())["library_edit_door"]["edit_id"] == edit["id"]


async def test_the_comparison_reads_only_the_edits_files(edit_case, monkeypatch):
    hub, _, _, tmp_path = edit_case
    repository = hub._repository()
    repository.snapshot(head(hub), hub.blobs)  # The head's snapshot, as worker checkouts keep it.
    reads = []
    original = type(hub.blobs).read

    def counted(self, sha):
        reads.append(sha)
        return original(self, sha)
    monkeypatch.setattr(type(hub.blobs), "read", counted)
    monkeypatch.setattr(RepositoryStore, "_entries", lambda *args: (_ for _ in ()).throw(
        AssertionError("The whole tree was read")))
    edit = await stage(hub, tmp_path, {"Algebra/Ring.md": b"# Rings, corrected\n", "New/Page.md": b"# New\n"})
    assert edit["state"] == "checked"
    assert len(reads) == 2


async def test_a_local_command_does_not_wait_for_a_batch(edit_case):
    hub, now, _, tmp_path = edit_case
    run = await start(hub)
    assignment = await ready_batch(hub, now, run)
    await prepare(hub, assignment)
    edit = await stage(hub, tmp_path, {"Algebra/Ring.md": b"# Rings, corrected\n"})
    await command(hub, "library.edit.publish", {"edit_id": edit["id"]})
    back = await hub.drive_library_edit(edit["id"], wait_for_door=False)
    assert back["state"] == "checked" and "running TaskHub service" in back["error"] and await door(hub) is None


async def test_the_command_family_is_routed(edit_case):
    hub, _, _, _ = edit_case
    with pytest.raises(HubError) as unknown:
        await hub.execute(Command(name="library.edit.merge", key=uuid4().hex, payload={}), Actor(role=Role.OPERATOR))
    assert unknown.value.code == "UNKNOWN_COMMAND"
    with pytest.raises(HubError) as missing:
        await command(hub, "library.edit.check", {"edit_id": "absent"})
    assert missing.value.code == "NOT_FOUND"


def test_published_commit_reads_edits_and_ledgers_from_before(tmp_path):
    import sqlite3

    from formal_geyser.coordination.core_transfer import _published_commit

    old = sqlite3.connect(tmp_path / "old.sqlite3")
    old.execute("CREATE TABLE repository_publications(integration_id,candidate_id,reviewer_id,commit_sha,"
                "snapshot_sha,previous_head,review_json,created_at)")
    old.execute("CREATE TABLE events(kind,object_id,created_at)")
    old.execute("INSERT INTO repository_publications VALUES('i','c','r','a',NULL,NULL,'{}',5)")
    assert _published_commit(old) == "a"
    old.executescript(library_edit.LIBRARY_EDIT_SCHEMA)
    old.execute("INSERT INTO library_edits(id,state,base_commit,summary,source_json,created_at,updated_at) "
                "VALUES('e','published','a','s','{}',1,1)")
    old.execute("INSERT INTO library_edit_publications VALUES('b','e','a','a','s','x',1,1,0,0,'s',6,7)")
    assert _published_commit(old) == "b"


def edit_inputs(snapshot):
    """What the hub hands a Lean validation of an edit (LibraryEdits._library_edit_basis)."""
    contract = {"title": "Operator edit of the Library", "domain": "lean", "kind": "integration",
                "objective": "Validate the complete final Library tree of an operator edit.",
                "acceptance_policy": "lean.build@1", "inputs": ["environment-1"],
                "payload": {"environment_artifact": "environment-1"}}
    task = {"id": "library-edit-1", "revision": 1, "contract": contract}
    artifact = {"id": "library-edit-1", "kind": "library.edit", "task_id": "library-edit-1", "task_revision": 1,
                "producer": "operator", "snapshot": snapshot, "data": {}, "input_refs": ["environment-1"]}
    return task, artifact


async def test_lean_validates_an_edit_as_the_final_round_unless_it_changes_markdown_only(build_case, lean_service):
    from formal_geyser.plugin import LeanPlugin
    from tests.conftest import FakeRunner

    hub, _, built = build_case
    lean_service.runner = runner = FakeRunner()
    task, artifact = edit_inputs(built["snapshot"])
    pages = await LeanPlugin().validate_library_edit(hub, task, artifact, built["snapshot"], ["Baseline.md"])
    assert pages.verdict == "accepted", pages.details
    assert not runner.calls and not lean_service.specs  # No Lean for Markdown alone.
    assert any("the Lake build" in item for item in pages.details["not_applied"])
    assert "plain sources, no compiled files" in pages.details["checks"]
    lean = await LeanPlugin().validate_library_edit(hub, task, artifact, built["snapshot"], ["Baseline.lean"])
    assert lean.verdict == "accepted", lean.details
    [spec] = lean_service.specs
    assert (spec.lane, spec.owner, spec.label) == ("integrator", "integrator", "Integrated Library library-edit-1")
    assert spec.request.snapshot == built["snapshot"]
    assert "the Lake build of every module of the final tree (integrator lane)" in lean.details["checks"]
    deletion = await LeanPlugin().validate_library_edit(hub, task, artifact, built["snapshot"], ["Old.lean"])
    assert deletion.verdict == "accepted" and len(lean_service.specs) == 2  # A deleted module builds too.
    # An edit's check: a validation's lane under the operator's name, not the Integrator's place.
    check = await LeanPlugin().validate_library_edit(hub, task, artifact, built["snapshot"], ["Baseline.lean"],
                                                     lane="official")
    assert check.verdict == "accepted", check.details
    spec = lean_service.specs[-1]
    assert (spec.lane, spec.owner, spec.label) == ("official", "operator", "Build candidate library-edit-1")
    assert "the Lake build of every module of the final tree (official lane)" in check.details["checks"]


async def test_a_markdown_edit_still_keeps_every_lean_file_paired(build_case, lean_service):
    from formal_geyser.plugin import LeanPlugin

    hub, _, built = build_case
    files = [item for item in hub.blobs.get_json(built["snapshot"])["files"] if item["path"] != "Baseline.md"]
    snapshot = hub.blobs.put_json({"files": files})
    task, artifact = edit_inputs(snapshot)
    report = await LeanPlugin().validate_library_edit(hub, task, artifact, snapshot, ["Baseline.md"])
    assert report.verdict == "rejected" and "same-stem Markdown: Baseline.lean" in report.details["reason"]
    assert not lean_service.specs


def test_the_cli_stages_checks_and_publishes_an_edit_in_its_own_process(tmp_path):
    from typer.testing import CliRunner

    from formal_geyser.coordination.cli import app

    root = tmp_path / "project"

    async def create():
        hub = await new_hub(root, files=LIBRARY)
        try:
            return head(hub)
        finally:
            await hub.close()
    base = asyncio.run(create())
    deletions = tmp_path / "deletions.txt"
    deletions.write_text("# Paths to delete\ndata/values.json\n", encoding="utf-8")
    edit_source = source(tmp_path, {"Algebra/Field.md": b"# Fields\n", ".git/HEAD": b"ref: refs/heads/x\n"})
    runner = CliRunner()
    prefix = ["--project", str(root), "library", "edit"]
    staged = runner.invoke(app, [*prefix, "stage", "--base", base, "--summary", "Add the field page.",
                                 "--source", str(edit_source), "--deletions-file", str(deletions)])
    assert staged.exit_code == 0, staged.output
    edit = json.loads(staged.stdout)
    assert edit["state"] == "checked", edit  # This process did the check itself.
    assert (edit["written"], edit["deleted"]) == (1, 1)
    publishing = runner.invoke(app, [*prefix, "publish", edit["id"], "--hold-minutes", "5"])
    assert publishing.exit_code == 0, publishing.output
    done = json.loads(publishing.stdout)
    assert done["state"] == "published" and done["hold_minutes"] == 5
    status = runner.invoke(app, [*prefix, "status"])
    assert status.exit_code == 0, status.output
    listing = json.loads(status.stdout)
    assert listing["door"] is None and [item["id"] for item in listing["edits"]] == [edit["id"]]
    assert listing["publications"][0]["commit_sha"] == done["commit_sha"]
    single = runner.invoke(app, [*prefix, "status", edit["id"]])
    assert json.loads(single.stdout)["publication"]["previous_head"] == base
    ended = runner.invoke(app, [*prefix, "cancel", edit["id"]])
    assert ended.exit_code == 1 and "LIBRARY_EDIT_ENDED" in ended.output
    assert runner.invoke(app, [*prefix, "publish", edit["id"], "--hold-minutes", "0"]).exit_code == 2

    async def files():
        hub = Hub(root)
        try:
            return files_at(hub, done["commit_sha"])
        finally:
            await hub.close()
    after = asyncio.run(files())
    assert after["Algebra/Field.md"] == b"# Fields\n" and "data/values.json" not in after and ".git/HEAD" not in after


def test_the_cli_sends_edits_to_the_service_and_polls_until_they_settle(tmp_path, monkeypatch):
    from typer.testing import CliRunner

    from formal_geyser.coordination import cli

    calls, states = [], iter(["checking", "checked"])

    def capture(settings, method, path, **kwargs):
        calls.append((method, path, kwargs))
        if method == "POST":
            return {"id": "edit-1", "state": "checking" if kwargs["json"]["name"].endswith("stage") else "publishing"}
        return {"id": "edit-1", "state": next(states, "checked")}

    monkeypatch.setattr(cli, "_request", capture)
    monkeypatch.setattr(cli, "EDIT_POLL_SECONDS", 0)
    runner = CliRunner()
    prefix = ["--project", str(tmp_path), "--url", "http://127.0.0.1:8765", "library", "edit"]
    edit = tmp_path / "edit"
    edit.mkdir()
    staged = runner.invoke(app := cli.app, [*prefix, "stage", "--base", "a" * 40, "--summary", "Fix two pages.",
                                            "--source", str(edit), "--delete", "Old.md", "--delete", "Older.md",
                                            "--key", "edit-key", "--wait", "60"])
    assert staged.exit_code == 0, staged.output
    assert json.loads(staged.stdout)["state"] == "checked"
    assert calls[0] == ("POST", "/v1/commands", {"json": {"name": "library.edit.stage", "key": "edit-key", "payload": {
        "base_commit": "a" * 40, "summary": "Fix two pages.", "source_dir": str(edit.resolve()),
        "deletions": ["Old.md", "Older.md"]}}})
    assert calls[1:] == [("GET", "/v1/library/edits", {"params": {"edit_id": "edit-1"}})] * 2
    calls.clear()
    publishing = runner.invoke(app, [*prefix, "publish", "edit-1", "--hold-minutes", "30"])
    assert json.loads(publishing.stdout)["state"] == "publishing"  # No --wait: it returns at once.
    assert [call[2]["json"]["payload"] for call in calls] == [{"edit_id": "edit-1", "hold_minutes": 30}]
    calls.clear()
    runner.invoke(app, [*prefix, "cancel", "edit-1", "--reason", "Superseded."])
    runner.invoke(app, [*prefix, "status"])
    assert calls[0][2]["json"]["name"] == "library.edit.cancel"
    assert calls[0][2]["json"]["payload"] == {"edit_id": "edit-1", "reason": "Superseded."}
    assert calls[1] == ("GET", "/v1/library/edits", {"params": {}})


async def test_the_service_reads_edits_without_a_command(edit_case):
    hub, _, _, tmp_path = edit_case
    edit = await stage(hub, tmp_path, {"Algebra/Field.md": b"# Fields\n"})
    receipts =await hub.db.read(lambda c: c.execute("SELECT COUNT(*) FROM receipts").fetchone()[0])
    assert (await hub.library_edit_status(edit["id"]))["state"] == "checked"
    assert (await hub.library_edit_status())["edits"][0]["id"] == edit["id"]
    assert await hub.db.read(lambda c: c.execute("SELECT COUNT(*) FROM receipts").fetchone()[0]) == receipts


def test_the_edits_endpoint_is_the_operators(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    from formal_geyser.coordination.api import create_app
    from formal_geyser.coordination.config import initialize
    from formal_geyser.coordination.models import ProjectConfig

    asked = []

    class EditsHub:
        async def library_edit_status(self, edit_id=None):
            asked.append(edit_id)
            return {"door": None, "edits": []} if edit_id is None else {"id": edit_id, "state": "checked"}

    initialize(tmp_path, ProjectConfig())
    with TestClient(create_app(tmp_path, hub=EditsHub(), runner_factory=lambda hub: None)) as client:
        assert client.get("/v1/library/edits").json() == {"door": None, "edits": []}
        assert client.get("/v1/library/edits", params={"edit_id": "e1"}).json()["state"] == "checked"
        monkeypatch.setattr("formal_geyser.coordination.api.operator_request", lambda request, token: False)
        assert client.get("/v1/library/edits").status_code == 401
    assert asked == [None, "e1"]
