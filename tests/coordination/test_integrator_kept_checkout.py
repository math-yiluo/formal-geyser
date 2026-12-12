"""A batch's source tree reads each contribution's own files, and a deferral keeps the
batch's checkout: the next preparation moves it in place. No model runs."""
from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest

from formal_geyser.coordination.batch_integration import BATCH_DELAY_MS
from formal_geyser.coordination.errors import HubError
from formal_geyser.coordination.models import Actor, Role
from formal_geyser.coordination.repository import RepositoryError, RepositoryStore
from formal_geyser.coordination.storage import BlobStore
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
from tests.coordination.test_integrator_batches import choose
from tests.coordination.test_repository import contents, manifest, workspace

pytestmark = pytest.mark.skipif(shutil.which("git") is None, reason="Native Git is required")

BASE = {"Library/A.txt": b"a\n", "Library/B.txt": b"b\n", "Library/C.txt": b"c\n", "Notes/Old.md": b"old\n"}


@pytest.fixture
def store(tmp_path):
    blobs = BlobStore(tmp_path / "state" / "blobs")
    return RepositoryStore(tmp_path / "state"), blobs


def tree(blobs, changes):
    """The whole Library with `changes` made (None removes), and the changed paths."""
    files = {**BASE, **{name: body for name, body in changes.items() if body is not None}}
    for name, body in changes.items():
        if body is None:
            files.pop(name, None)
    return manifest(blobs, files), sorted(changes)


def test_a_prepared_checkout_moves_to_another_candidate_tree_in_place(store, tmp_path):
    repository, blobs = store
    head = repository.initialize(blobs, manifest(blobs, BASE))["head"]
    work = workspace(tmp_path, "batch")
    first, first_paths = tree(blobs, {"Library/A.txt": b"a of one\n", "Library/B.txt": b"b of two\n",
                                      "New/Three.txt": b"three\n", "New/Deep/Four.txt": b"four\n",
                                      "Gone/Deep/Only.txt": b"only\n", "Notes/Old.md": None})
    prepared = repository.prepare(blobs, first, head, work, first_paths)
    assert "checkout" not in prepared and (work / "Gone" / "Deep" / "Only.txt").is_file()
    marker = work / "Library" / "C.txt"
    untouched = marker.stat().st_mtime_ns
    (work / "Library" / "C.txt.note").write_bytes(b"untracked note")
    (work / "Library" / "B.txt").write_bytes(b"b of two, repaired\n")       # An edit that stays.
    (work / "New" / "Three.txt").write_bytes(b"three, repaired\n")          # An edit of a file that goes.
    repository.resolve(work, ["Library/B.txt"])
    frozen = repository.finalize(work, blobs)
    assert contents(blobs, frozen["snapshot"])["New/Three.txt"] == b"three, repaired\n"

    # The contributions of A.txt, Three.txt, Only.txt and Old.md leave the batch.
    second, second_paths = tree(blobs, {"Library/B.txt": b"b of two\n", "New/Deep/Four.txt": b"four\n"})
    with pytest.raises(RepositoryError, match="cannot be reused"):
        repository.prepare(blobs, second, head, work, second_paths)
    moved = repository.prepare(blobs, second, head, work, second_paths, True)
    assert moved["workspace"] == str(work) and moved["target_head"] == head and moved["conflicts"] == []
    assert moved["candidate_commit"] != prepared["candidate_commit"]
    checkout = moved["checkout"]
    assert checkout["kept"] is True
    assert checkout["rewritten"] == ["Gone/Deep/Only.txt", "Library/A.txt", "New/Three.txt", "Notes/Old.md"]
    assert not (work / "Gone").exists()  # No emptied directory stays.
    assert checkout["kept_edits"] == ["Library/B.txt"]
    [discarded] = checkout["discarded_edits"]
    assert discarded["path"] == "New/Three.txt" and blobs.get(discarded["sha256"]) == b"three, repaired\n"
    assert (work / "Library" / "A.txt").read_bytes() == b"a\n"
    assert not (work / "New" / "Three.txt").exists() and (work / "New" / "Deep" / "Four.txt").is_file()
    assert (work / "Notes" / "Old.md").read_bytes() == b"old\n"
    assert (work / "Library" / "B.txt").read_bytes() == b"b of two, repaired\n"
    assert (work / "Library" / "C.txt.note").read_bytes() == b"untracked note"
    assert marker.stat().st_mtime_ns == untouched  # No other file was written again.
    session = repository.status(work)
    assert session["candidate_commit"] == moved["candidate_commit"] and not session["finalized"]

    again = repository.prepare(blobs, second, head, work, second_paths, True)  # Nothing more to move.
    assert again["candidate_commit"] == moved["candidate_commit"] and "checkout" not in again

    final = repository.finalize(work, blobs)
    assert contents(blobs, final["snapshot"]) == {
        **BASE, "Library/B.txt": b"b of two, repaired\n", "New/Deep/Four.txt": b"four\n"}
    repository.publish(final["commit"], head)
    assert repository.head() == final["commit"]


def test_a_moved_checkout_freezes_the_tree_a_fresh_one_does(store, tmp_path):
    repository, blobs = store
    head = repository.initialize(blobs, manifest(blobs, BASE))["head"]
    first, first_paths = tree(blobs, {"Library/A.txt": b"a of one\n", "New/Three.txt": b"three\n",
                                      "Library/C.txt": None})
    second, second_paths = tree(blobs, {"Library/A.txt": b"a of five\n", "New/Six.txt": b"six\n"})
    kept, fresh = workspace(tmp_path, "kept"), workspace(tmp_path, "fresh")
    repository.prepare(blobs, first, head, kept, first_paths)
    moved = repository.prepare(blobs, second, head, kept, second_paths, True)
    assert moved["checkout"]["rewritten"] == ["Library/A.txt", "Library/C.txt", "New/Six.txt", "New/Three.txt"]
    assert moved["checkout"]["discarded_edits"] == [] and moved["checkout"]["kept_edits"] == []
    direct = repository.prepare(blobs, second, head, fresh, second_paths)
    assert direct["target_head"] == moved["target_head"] == head
    one, other = repository.finalize(kept, blobs), repository.finalize(fresh, blobs)
    assert one["snapshot"] == other["snapshot"] and one["tree"] == other["tree"]
    assert one["changed_paths"] == other["changed_paths"]


def test_a_move_that_stopped_part_way_is_taken_up(store, tmp_path):
    repository, blobs = store
    head = repository.initialize(blobs, manifest(blobs, BASE))["head"]
    work = workspace(tmp_path, "batch")
    first, first_paths = tree(blobs, {"Library/A.txt": b"a of one\n", "Library/B.txt": b"b of two\n"})
    repository.prepare(blobs, first, head, work, first_paths)
    second, second_paths = tree(blobs, {"Library/B.txt": b"b of two\n"})
    (work / "Library" / "A.txt").write_bytes(b"a\n")  # As a move stopped after this file left it.
    moved = repository.prepare(blobs, second, head, work, second_paths, True)
    assert moved["checkout"]["rewritten"] == ["Library/A.txt"] and moved["checkout"]["discarded_edits"] == []
    assert contents(blobs, repository.finalize(work, blobs)["snapshot"]) == {**BASE, "Library/B.txt": b"b of two\n"}


def test_a_checkout_is_not_moved_once_the_head_has_moved(store, tmp_path):
    repository, blobs = store
    head = repository.initialize(blobs, manifest(blobs, BASE))["head"]
    work, other = workspace(tmp_path, "batch"), workspace(tmp_path, "other")
    first, first_paths = tree(blobs, {"Library/A.txt": b"a of one\n", "Library/B.txt": b"b of two\n"})
    repository.prepare(blobs, first, head, work, first_paths)
    published = tree(blobs, {"Notes/New.md": b"new\n"})
    repository.prepare(blobs, published[0], head, other, published[1])
    repository.publish(repository.finalize(other, blobs)["commit"], head)
    moved_head = repository.head()
    files = {**BASE, "Notes/New.md": b"new\n", "Library/B.txt": b"b of two\n"}
    with pytest.raises(RepositoryError, match="head is not the commit"):
        repository.prepare(blobs, manifest(blobs, files), moved_head, work, ["Library/B.txt"], True)
    assert (work / "Library" / "A.txt").read_bytes() == b"a of one\n"  # Left as it stood.


def test_a_checkout_whose_record_no_longer_describes_it_is_not_moved(store, tmp_path):
    repository, blobs = store
    head = repository.initialize(blobs, manifest(blobs, BASE))["head"]
    work = workspace(tmp_path, "batch")
    first, first_paths = tree(blobs, {"Library/A.txt": b"a of one\n", "Library/B.txt": b"b of two\n"})
    repository.prepare(blobs, first, head, work, first_paths)
    (work / ".git" / "HEAD").write_bytes(b"0" * 40 + b"\n")
    second, second_paths = tree(blobs, {"Library/B.txt": b"b of two\n"})
    with pytest.raises(RepositoryError):
        repository.prepare(blobs, second, head, work, second_paths, True)


@pytest.fixture
async def batch_case(tmp_path):
    hub = await new_hub(tmp_path, files={"results/shared.json": b"{}\n", "results/kept.json": b"{}\n"})
    now = [1_800_000_000_000]
    hub.clock = lambda: now[0]
    await hub.db.call(hub._enable_integrator, write=True)
    run = await start(hub)
    try:
        yield hub, run, now
    finally:
        await hub.close()


async def contribute(hub, run, title, path=None, data=None):
    """An accepted contribution of one file; its candidate's ID and path."""
    author = await claim(hub, await publish(hub, title), run)
    payload = file_payload(hub, author, data=data or {"result": title}, path=path, coauthors=[])
    candidate = await command(hub, "artifact.stage", payload, worker_actor(author))
    await machine(hub, candidate)
    reviewer = await select_review(hub, candidate["review_task_id"], run["id"])
    await accept(hub, reviewer)
    await hub.ordinary_turn_completed(reviewer["worker_id"], reviewer["id"])
    return candidate["artifact_id"], payload["repository_paths"][0]


async def batch_of(hub, run, now, contributions):
    made = [await contribute(hub, run, *contribution) for contribution in contributions]
    now[0] += BATCH_DELAY_MS
    assignment = await choose(hub, run)
    actor = worker_actor(assignment)

    async def call(name, payload, *, actor=actor, suffix=""):
        return await command(hub, name, payload, actor)

    runtime = Actor(role=Role.RUNNER, worker_id=actor.worker_id, attempt_id=actor.attempt_id,
                    fencing_token=actor.fencing_token)
    return made, assignment, actor, runtime, call


def reference_source_tree(hub, plan):
    """The source tree as it was computed from the whole snapshot of every contribution and of
    every base: what the tree made from the selected files must equal."""
    repository = hub._repository()
    target = repository.head()
    original = {x["path"]: x["sha256"]
                for x in hub.blobs.get_json(repository.snapshot(target, hub.blobs))["files"]}
    files = dict(original)
    conflicts = []
    for source in plan["sources"]:
        artifact, binding = source["candidate"], source["repository"]
        baseline = {x["path"]: x["sha256"] for x in hub.blobs.get_json(
            repository.snapshot(binding["base_commit"], hub.blobs))["files"]}
        incoming = {x["path"]: x["sha256"] for x in hub.blobs.get_json(artifact["snapshot"])["files"]}
        for path in binding["paths"]:
            before, current, new = baseline.get(path), files.get(path), incoming.get(path)
            if current == new or new == before:
                continue
            if current == before:
                if new is None:
                    files.pop(path, None)
                else:
                    files[path] = new
            else:
                ours = hub.blobs.get(current).decode("utf-8") if current else ""
                theirs = hub.blobs.get(new).decode("utf-8") if new else ""
                body = (f"<<<<<<< Batch before {artifact['id']}\n{ours}\n=======\n{theirs}\n"
                        f">>>>>>> Accepted {artifact['id']}\n")
                files[path] = hub.blobs.put(body.encode())
                conflicts.append({"path": path, "candidate_id": artifact["id"]})
    snapshot = hub.blobs.put_json({"files": [{"path": p, "sha256": s} for p, s in sorted(files.items())]})
    changed = sorted(p for p in set(original) | set(files) if original.get(p) != files.get(p))
    return snapshot, target, changed, conflicts


async def test_staging_records_the_files_a_batch_takes_and_the_source_tree_is_unchanged(batch_case, monkeypatch):
    hub, run, now = batch_case
    made, _, actor, _, call = await batch_of(hub, run, now, [
        ("First", None), ("Second on a shared file", "results/shared.json", {"by": "second"}),
        ("Third on the shared file", "results/shared.json", {"by": "third"}), ("Fourth", None)])
    rows = await hub.db.call(lambda c: {row["candidate_id"]: dict(row) for row in c.execute(
        "SELECT * FROM integration_candidate_files")})
    assert set(rows) == {candidate for candidate, _ in made}
    for candidate, path in made:
        artifact = await hub.db.call(lambda c, candidate=candidate: dict(hub._get(c, "artifacts", candidate)))
        listed = {x["path"]: x["sha256"] for x in hub.blobs.get_json(artifact["snapshot"])["files"]}
        assert rows[candidate]["snapshot"] == artifact["snapshot"]
        assert json.loads(rows[candidate]["files_json"]) == {path: listed[path]}

    plan = await call("integrator.prepare.reserve", {})
    assert all(source["files"] is not None for source in plan["sources"]) and plan["workspace_kept"] is False
    expected = reference_source_tree(hub, plan)
    assert [conflict["path"] for conflict in expected[3]] == ["results/shared.json"]
    snapshots = {source["candidate"]["snapshot"] for source in plan["sources"]}
    read = []
    get_json = hub.blobs.get_json
    monkeypatch.setattr(hub.blobs, "get_json", lambda sha: read.append(sha) or get_json(sha))
    *made_tree, learned = hub._batch_source_tree(plan)
    assert tuple(made_tree) == expected and learned == {}
    assert not snapshots.intersection(read)  # No contribution's whole snapshot was read.

    # A contribution staged before its files were recorded: read once, then recorded.
    await hub.db.call(lambda c: c.execute("DELETE FROM integration_candidate_files"), write=True)
    bare = await call("integrator.prepare.reserve", {})
    assert all(source["files"] is None for source in bare["sources"]) and bare["workspace_kept"] is True
    read.clear()
    *made_tree, learned = hub._batch_source_tree(bare)
    assert tuple(made_tree) == expected and set(learned) == set(rows)
    assert snapshots.issubset(read)
    await hub.prepare_integration_batch(actor, call)
    again = await hub.db.call(lambda c: {row["candidate_id"]: dict(row) for row in c.execute(
        "SELECT * FROM integration_candidate_files")})
    assert again == rows


async def test_a_deferral_keeps_the_checkout_and_the_next_preparation_moves_it(batch_case):
    hub, run, now = batch_case
    made, assignment, actor, runtime, call = await batch_of(hub, run, now, [
        ("Deferred later", None), ("Repaired by the Integrator", None), ("Untouched", None)])
    (deferred, deferred_path), (_, repaired_path), (_, untouched_path) = made
    prepared = await hub.prepare_integration_batch(actor, call)
    location = Path(prepared["workspace"])
    assert "checkout" not in json.loads(prepared["prepared_json"])
    (location / repaired_path).write_bytes(b"{\"repaired\": true}\n")
    (location / "Integrator-note.md").write_bytes(b"A link fixed while preparing.")
    frozen = await hub.freeze_integration_batch(actor)
    batch = await command(hub, "integrator.freeze.store",
                          {"workspace_id": prepared["workspace_id"], "frozen": frozen}, runtime)
    round_id = batch["round_id"]

    batch = await command(hub, "integrator.defer", {"candidate_id": deferred, "reason": "It needs a module "
                                                    "that is not in the Library."}, actor)
    assert batch["state"] == "preparing" and batch["workspace_id"] == prepared["workspace_id"]
    assert batch["round_id"] is None and batch["target_head"] is None
    state = await hub.db.call(lambda c: c.execute(
        "SELECT state FROM integration_batch_rounds WHERE id=?", (round_id,)).fetchone()[0])
    assert state == "invalidated"
    assert not hub.integration_workspaces_due()  # The batch still uses its checkout.
    assert (await hub.reclaim_integration_workspaces())["workspaces"] == [] and location.is_dir()
    with pytest.raises(HubError) as caught:  # It still holds the deferred contribution's file.
        await hub.freeze_integration_batch(actor)
    assert caught.value.code == "BATCH_NOT_PREPARED"

    again = await hub.prepare_integration_batch(actor, call)
    assert again["state"] == "prepared" and again["workspace"] == str(location)
    checkout = json.loads(again["prepared_json"])["checkout"]
    assert checkout["rewritten"] == [deferred_path] and checkout["discarded_edits"] == []
    assert checkout["kept_edits"] == [repaired_path]
    assert not (location / deferred_path).exists()
    assert (location / repaired_path).read_bytes() == b"{\"repaired\": true}\n"
    assert (location / "Integrator-note.md").is_file()

    frozen = await hub.freeze_integration_batch(actor)
    files = contents(hub.blobs, frozen["snapshot"])
    assert deferred_path not in files and files[repaired_path] == b"{\"repaired\": true}\n"
    assert untouched_path in files
    batch = await command(hub, "integrator.freeze.store",
                          {"workspace_id": again["workspace_id"], "frozen": frozen}, runtime)
    included = [item["candidate_id"] for item in batch["items"] if item["state"] == "included"]
    assert deferred not in included and len(included) == 2
    policies = await hub.db.call(lambda c: {
        candidate: hub._candidate_binding(c, candidate)["policy"] for candidate in included})
    reports = {candidate: {"verdict": "accepted", "policy": policy, "qualifications": [],
                           "details": {"integration_snapshot": frozen["snapshot"]}}
               for candidate, policy in policies.items()}
    await command(hub, "integrator.validation", {"round_id": batch["round_id"], "reports": reports}, runtime)
    await command(hub, "integrator.publish", {"round_id": batch["round_id"]}, actor)
    await quiet(hub, assignment)
    assert hub._repository().head() == frozen["commit"]
    assert (await hub.artifact(deferred))["status"] != "accepted"
    report = await hub.reclaim_integration_workspaces()  # The ended batch lets its checkout go.
    # Its note was never part of the frozen tree: the receipt records the checkout as it stood.
    assert [item["state"] for item in report["workspaces"]] == ["reclaimed_modified"] and not location.exists()


async def test_a_checkout_that_cannot_be_moved_gives_way_to_a_fresh_one(batch_case):
    hub, run, now = batch_case
    made, _, actor, _, call = await batch_of(hub, run, now, [("Deferred later", None), ("Staying", None)])
    (deferred, deferred_path), (_, staying_path) = made
    prepared = await hub.prepare_integration_batch(actor, call)
    location = Path(prepared["workspace"])
    (location / "Integrator-note.md").write_bytes(b"Left in the old checkout.")
    await command(hub, "integrator.defer", {"candidate_id": deferred, "reason": "Waiting for its source."}, actor)
    (location / ".git" / "HEAD").write_bytes(b"0" * 40 + b"\n")  # No longer the session its record describes.

    again = await hub.prepare_integration_batch(actor, call)
    fresh = Path(again["workspace"])
    assert again["state"] == "prepared" and fresh != location
    assert "checkout" not in json.loads(again["prepared_json"])
    assert (fresh / staying_path).is_file() and not (fresh / deferred_path).exists()
    assert not (fresh / "Integrator-note.md").exists()
    assert hub.integration_workspaces_due()  # The old checkout was let go.
    report = await hub.reclaim_integration_workspaces()
    [item] = report["workspaces"]
    assert item["state"] == "reclaimed_unfrozen" and not location.exists() and fresh.is_dir()
    assert contents(hub.blobs, item["snapshot"])["Integrator-note.md"] == b"Left in the old checkout."


async def test_a_fault_while_moving_the_checkout_gives_way_to_a_fresh_one(batch_case, monkeypatch):
    hub, run, now = batch_case
    made, _, actor, _, call = await batch_of(hub, run, now, [("Deferred later", None), ("Staying", None)])
    (deferred, deferred_path), (_, staying_path) = made
    prepared = await hub.prepare_integration_batch(actor, call)
    await command(hub, "integrator.defer", {"candidate_id": deferred, "reason": "Waiting for its source."}, actor)

    def broken(self, *args):
        raise KeyError("candidate_snapshot")  # Not an error the repository names: any fault gives way.
    monkeypatch.setattr(RepositoryStore, "_retarget", broken)
    again = await hub.prepare_integration_batch(actor, call)
    fresh = Path(again["workspace"])
    assert again["state"] == "prepared" and str(fresh) != prepared["workspace"]
    assert (fresh / staying_path).is_file() and not (fresh / deferred_path).exists()


async def test_a_withdrawn_contribution_leaves_a_prepared_checkout_in_place(batch_case):
    hub, run, now = batch_case
    made, _, actor, _, call = await batch_of(hub, run, now, [("Withdrawn later", None), ("Staying", None)])
    (withdrawn, withdrawn_path), (_, staying_path) = made
    prepared = await hub.prepare_integration_batch(actor, call)
    location = Path(prepared["workspace"])
    await command(hub, "artifact.withdraw", {"artifact_id": withdrawn, "reason": "The route was abandoned."})
    with pytest.raises(HubError) as caught:
        await hub.prepare_integration_batch(actor, call)
    assert caught.value.code == "BATCH_INPUT_CHANGED"
    batch = await command(hub, "integrator.defer", {"candidate_id": withdrawn, "reason": "Withdrawn."}, actor)
    assert batch["state"] == "preparing" and batch["workspace_id"] == prepared["workspace_id"]
    again = await hub.prepare_integration_batch(actor, call)
    assert again["workspace"] == str(location) and again["state"] == "prepared"
    assert json.loads(again["prepared_json"])["checkout"]["rewritten"] == [withdrawn_path]
    assert (location / staying_path).is_file() and not (location / withdrawn_path).exists()
