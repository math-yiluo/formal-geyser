"""A task whose result the published Library already holds is completed by naming the
declaration: this instance has no artifact for it."""
from __future__ import annotations

import hashlib
import json
from uuid import uuid4

import pytest

from formal_geyser.coordination.config import initialize
from formal_geyser.coordination.errors import HubError
from formal_geyser.coordination.hub import Hub
from formal_geyser.coordination.models import Actor, Command, ProjectConfig, Role

OPERATOR, RUNNER = Actor(role=Role.OPERATOR), Actor(role=Role.RUNNER)
COMMIT = "c0ffee"
PATH = "Project/Topic/TargetProof.lean"
PROOF = """import Project.Topic.TargetStatement

/-! The proof of the target; `Project.Topic.mentioned` is only named here. -/

namespace Project.Topic

/-- The target. -/
@[simp]
protected theorem target : TargetStatement := by
  exact helper

theorem targetOfInputs.{u} (h : True) : TargetStatement := target

noncomputable def Derived.value : Nat := 0

end Project.Topic
"""
SHA256 = hashlib.sha256(PROOF.encode("utf-8")).hexdigest()


async def command(hub, name, payload=None, actor=OPERATOR):
    return await hub.execute(Command(name=name, payload=payload or {}, key=uuid4().hex), actor)


@pytest.fixture
async def hub(tmp_path):
    initialize(tmp_path, ProjectConfig())
    result = Hub(tmp_path)
    try:
        yield result
    finally:
        await result.close()


def library(hub, files):
    """The published Library's current view, with these files."""
    root = hub.content.library_root
    for path, text in files.items():
        target = root / COMMIT / "files" / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(text.encode("utf-8"))
    (root / "current.json").write_text(json.dumps({
        "schema_version": 1, "commit": COMMIT, "root": f"{COMMIT}/files", "manifest_sha256": "0" * 64}),
        encoding="utf-8")


def reference(declaration, path=PATH):
    return {"path": path, "declaration": declaration}


async def publish(hub, title):
    return await command(hub, "task.publish", {"contract": {
        "title": title, "objective": "Prove the " + title + " target."}})


async def working(hub, task, run):
    worker = await command(hub, "worker.register")
    attempt = await command(hub, "task.claim", {
        "task_id": task["id"], "revision": task["revision"], "worker_id": worker["id"], "run_id": run["id"]})
    return Actor(role=Role.WORKER, worker_id=worker["id"], attempt_id=attempt["id"],
                 fencing_token=attempt["fencing_token"])


async def declare(hub, task, actor, evidence):
    return await command(hub, "task.complete.declare", {
        "task_id": task["id"], "revision": task["revision"], "evidence": evidence}, actor)


@pytest.mark.parametrize("name", ["Project.Topic.target", "target", "Project.Topic.targetOfInputs",
                                  "Project.Topic.Derived.value"])
async def test_a_declaration_of_the_published_library_is_found_by_its_last_name(hub, name):
    library(hub, {PATH: PROOF})
    assert hub._library_reference(reference(name)) == {
        "path": PATH, "declaration": name, "commit": COMMIT, "sha256": SHA256}


@pytest.mark.parametrize("item,code", [
    (reference("Project.Topic.targetOf"), "LIBRARY_EVIDENCE_MISSING"),  # The start of a longer name.
    (reference("Project.Topic.mentioned"), "LIBRARY_EVIDENCE_MISSING"),  # Named in a comment.
    (reference("Project.Topic.TargetStatement"), "LIBRARY_EVIDENCE_MISSING"),  # Used, not declared here.
    (reference("Project.Topic.target", "Project/Topic/Absent.lean"), "LIBRARY_EVIDENCE_MISSING"),
    (reference("Project.Topic.target", "../outside.lean"), "LIBRARY_EVIDENCE_INVALID"),
    (reference("Project.Topic.target", "/etc/passwd.lean"), "LIBRARY_EVIDENCE_INVALID"),
    (reference("Project.Topic.target", "Project/Topic/TargetProof.md"), "LIBRARY_EVIDENCE_INVALID"),
    (reference("two words"), "LIBRARY_EVIDENCE_INVALID"),
    ({"path": PATH}, "LIBRARY_EVIDENCE_INVALID"),
    ({**reference("Project.Topic.target"), "note": "extra"}, "LIBRARY_EVIDENCE_INVALID"),
    ("Project.Topic.target", "LIBRARY_EVIDENCE_INVALID"),
])
async def test_what_the_library_does_not_declare_is_no_evidence(hub, item, code):
    library(hub, {PATH: PROOF, "outside.lean": PROOF})
    with pytest.raises(HubError) as refused:
        hub._library_reference(item)
    assert refused.value.code == code


async def test_without_a_published_library_nothing_is_evidence(hub):
    with pytest.raises(HubError) as refused:
        hub._library_reference(reference("Project.Topic.target"))
    assert refused.value.code == "LIBRARY_EVIDENCE_MISSING"


async def test_a_task_whose_target_the_library_proves_is_completed_without_an_artifact(hub):
    run = await command(hub, "run.start")
    await publish(hub, "root")
    task = await publish(hub, "carried")
    actor = await working(hub, task, run)
    library(hub, {PATH: PROOF})
    with pytest.raises(HubError) as refused:
        await declare(hub, task, actor, {"objective": {"explanation": "Nothing is named."}})
    assert refused.value.code == "ACCEPTANCE_EVIDENCE_REQUIRED"
    with pytest.raises(HubError) as refused:
        await declare(hub, task, actor, {"objective": {
            "explanation": "Not in the Library.", "library": [reference("Project.Topic.absent")]}})
    assert refused.value.code == "LIBRARY_EVIDENCE_MISSING"
    declared = await declare(hub, task, actor, {"objective": {
        "explanation": "The published theorem has the target statement as its type.",
        "library": [reference("Project.Topic.target")]}})
    saved = declared["evidence"]["objective"]
    assert saved["results"] == []
    assert saved["library"] == [{**reference("Project.Topic.target"), "commit": COMMIT, "sha256": SHA256}]
    await command(hub, "task.complete.finalize", {
        "declaration_id": declared["id"], "reason": "The Library proves the exact target."}, actor)
    await command(hub, "runtime.quiescent", {
        "worker_id": actor.worker_id, "snapshot": hub.blobs.snapshot(hub.workspace(actor.worker_id))}, RUNNER)
    assert (await hub.task(task["id"]))["state"] == "done"


async def test_a_declaration_that_left_the_library_before_the_task_closed_does_not_close_it(hub):
    run = await command(hub, "run.start")
    await publish(hub, "root")
    task = await publish(hub, "carried")
    actor = await working(hub, task, run)
    library(hub, {PATH: PROOF})
    declared = await declare(hub, task, actor, {"objective": {
        "explanation": "The published theorem has the target statement as its type.",
        "library": [reference("Project.Topic.target")]}})
    library(hub, {PATH: PROOF.replace("protected theorem target", "protected theorem renamed")})
    with pytest.raises(HubError) as refused:
        await command(hub, "task.complete.finalize", {
            "declaration_id": declared["id"], "reason": "The Library proves the exact target."}, actor)
    assert refused.value.code == "LIBRARY_EVIDENCE_MISSING"
    assert (await hub.task(task["id"]))["state"] != "done"


REQUIRED = "Project.Topic.target"


async def from_library(hub, task, actor, conditions=("objective",)):
    """Close `task` with the published declaration as the evidence of each condition."""
    declared = await declare(hub, task, actor, {key: {
        "explanation": "The published theorem has the target statement as its type.",
        "library": [reference(REQUIRED)]} for key in conditions})
    await command(hub, "task.complete.finalize", {
        "declaration_id": declared["id"], "reason": "The Library proves the exact target."}, actor)
    await command(hub, "runtime.quiescent", {
        "worker_id": actor.worker_id, "snapshot": hub.blobs.snapshot(hub.workspace(actor.worker_id))}, RUNNER)
    assert (await hub.task(task["id"]))["state"] == "done"
    return declared


def needs(task):
    return {"key": "result", "task_id": task["id"], "task_revision": task["revision"]}


async def test_a_task_closed_from_the_library_meets_the_requirements_that_name_it(hub):
    # A task closed this way has no accepted artifact of its own; its completion still meets the
    # requirements on it.
    from formal_geyser.coordination.monitoring import read_database

    run = await command(hub, "run.start")
    await publish(hub, "root")
    carried = await publish(hub, "carried")
    dependent = await command(hub, "task.publish", {"contract": {
        "title": "dependent", "objective": "Prove the dependent target.", "requirements": [needs(carried)]}})
    library(hub, {PATH: PROOF})

    def met():
        return hub.db.call(lambda c: hub._requirement(c, needs(carried)))

    def observed():
        return next(task for task in read_database(hub.root, run["id"])["tasks"] if task["id"] == dependent["id"])
    actor = await working(hub, carried, run)
    assert not await met() and not observed()["requirements_satisfied"]
    with pytest.raises(HubError) as refused:
        await working(hub, dependent, run)
    assert refused.value.code == "PREREQUISITES_MISSING"
    closed = await from_library(hub, carried, actor)
    assert await met()
    assert observed()["requirements_satisfied"] and not observed()["blocked_reasons"]
    assert await hub.db.call(lambda c: hub._requirement_artifacts(c, [needs(carried)])) == []
    follower = await working(hub, dependent, run)
    packet = await hub.context(follower.worker_id)
    [shown] = packet["requirements"]
    assert shown["satisfied"] and shown["artifact_ids"] == []
    assert shown["completion"] == {"declaration_id": closed["id"], "task_revision": 1, "artifact_ids": [], "library": [
        {**reference(REQUIRED), "commit": COMMIT, "sha256": SHA256}]}
    # The dependent closes as well: its first contract's requirement stays among its conditions.
    await from_library(hub, dependent, follower, conditions=("objective", "requirement:result"))


async def test_which_revisions_a_completion_answers(hub):
    run = await command(hub, "run.start")
    await publish(hub, "root")
    retitled, changed, replaced = await publish(hub, "retitled"), await publish(hub, "changed"), await publish(hub, "replaced")
    library(hub, {PATH: PROOF})

    async def revise(task, revision, reason, **contract):
        return await command(hub, "task.revise", {
            "task_id": task["id"], "revision": revision, "reason": reason,
            "contract": {"title": task["contract"]["title"], "objective": task["contract"]["objective"], **contract}})
    renamed = await revise(retitled, 1, "The title said too little.", title="retitled, with a clearer title")
    await revise(changed, 1, "A constraint was missing.", constraints=["Use no axiom."])
    third = await revise(changed, 2, "The constraint was the wrong one.", constraints=["Use no new definition."])
    other = await revise(replaced, 1, "The first target is false.", objective="Prove the corrected target.")
    assert renamed["revision"] == 2 and third["revision"] == 3 and other["revision"] == 2
    await from_library(hub, renamed, await working(hub, renamed, run))
    await from_library(hub, third, await working(hub, third, run), conditions=("objective", "current-constraint:0"))
    await from_library(hub, other, await working(hub, other, run), conditions=("objective", "current-objective"))

    def met(task, revision):
        return hub.db.call(lambda c: hub._requirement(c, {"key": "result", "task_id": task["id"], "task_revision": revision}))
    assert await met(retitled, 1) and await met(retitled, 2)
    # Closed at a revision that differs from the first in a constraint only, the task answers for
    # the first: the completion mapped the first revision's conditions too. The second revision
    # asked for something that the third no longer asks.
    assert await met(changed, 1) and not await met(changed, 2) and await met(changed, 3)
    # A task whose objective was replaced closed on another question than its first revision's.
    assert not await met(replaced, 1) and await met(replaced, 2)


async def test_the_closed_declaration_of_a_task_is_found_by_an_index(hub):
    # Every waiting requirement on a task is read on each wake-up and each dashboard refresh.
    statements: list[str] = []

    def check(c):
        c.set_trace_callback(statements.append)
        try:
            return hub._requirement(c, {"key": "result", "task_id": "t", "task_revision": 1})
        finally:
            c.set_trace_callback(None)
    assert not await hub.db.call(check)
    [query] = [sql for sql in statements if "task_completion_declarations" in sql]
    found = await hub.db.call(lambda c: " ".join(row[3] for row in c.execute("EXPLAIN QUERY PLAN " + query)))
    assert "completion_declaration_task" in found and "SCAN d " not in found + " "
