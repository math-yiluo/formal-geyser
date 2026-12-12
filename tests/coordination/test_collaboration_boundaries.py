"""Independent publication, dependency, and recovery boundary regressions."""
from __future__ import annotations

from uuid import uuid4

import pytest

from formal_geyser.coordination.collaboration import (
    completion_requirement,
    replaced_requirements,
    standing_requirements,
)
from formal_geyser.coordination.errors import HubError
from formal_geyser.coordination.models import Actor, Command, Role
from formal_geyser.coordination.monitoring import read_database
from formal_geyser.coordination.plugins import load_plugin
from formal_geyser.coordination.storage import canonical
from tests.coordination.lifecycle_helpers import finish_ordinary, select_review
from tests.coordination.publication_helpers import file_payload, new_hub, publish_batch

OP = Actor(role=Role.OPERATOR)
RUNNER = Actor(role=Role.RUNNER)
VALIDATOR = Actor(role=Role.VALIDATOR)


async def command(hub, name, payload=None, actor=OP, key=None):
    return await hub.execute(Command(name=name, payload=payload or {}, key=key or uuid4().hex), actor)


@pytest.fixture
async def hub(tmp_path):
    result = await new_hub(tmp_path)
    yield result
    await result.close()


async def publish(hub, title, **contract):
    return await command(hub, "task.publish", {"contract": {
        "title": title, "objective": "Produce and review a bounded software record.", **contract}})


async def start(hub):
    return await command(hub, "run.start")


async def claim(hub, task, run):
    if task["contract"]["kind"] == "review":
        attempt = await select_review(hub, task["id"], run["id"])
        return Actor(role=Role.WORKER, worker_id=attempt["worker_id"], attempt_id=attempt["id"],
                     fencing_token=attempt["fencing_token"])
    worker = await command(hub, "worker.register")
    attempt = await command(hub, "task.claim", {"task_id": task["id"], "revision": task["revision"],
                                               "worker_id": worker["id"], "run_id": run["id"]})
    return Actor(role=Role.WORKER, worker_id=worker["id"], attempt_id=attempt["id"],
                 fencing_token=attempt["fencing_token"])


async def quiet(hub, actor):
    snapshot = hub.blobs.snapshot(hub.workspace(actor.worker_id))
    return await command(hub, "runtime.quiescent", {
        "worker_id": actor.worker_id, "snapshot": snapshot}, RUNNER)


async def machine_accept(hub, candidate):
    task = await hub.task(candidate["task_id"])
    report = await load_plugin("general").validate_candidate(hub, task, candidate)
    assert report.verdict == "accepted"
    return await command(hub, "artifact.accept", {"artifact_id": candidate["id"], **report.model_dump()}, VALIDATOR)


async def publish_accepted(hub, reviewer, run):
    """End the accepted reviewer's turn and publish it in one Integrator batch."""
    await hub.ordinary_turn_completed(reviewer.worker_id, reviewer.attempt_id)
    await publish_batch(hub, run["id"])


async def peer_accept(hub, candidate, run, *, publish=True):
    review = await hub.task(candidate["review_task_id"])
    reviewer = await claim(hub, review, run)
    binding = review["collaboration"]["review"]
    await command(hub, "review.accept", {
        **{key: binding[key] for key in ("candidate_id", "candidate_hash", "task_revision", "input_refs", "policy")},
        "verdict": "approve", "rationale": "The exact bounded record meets the requested claim.",
        "evidence": ["Checked the candidate fields against its fixed objective."], "qualifications": [],
    }, reviewer)
    if publish:
        await publish_accepted(hub, reviewer, run)
    return reviewer


@pytest.mark.parametrize("peer_first", [False, True])
async def test_partial_publication_does_not_satisfy_task_completion_dependency(hub, peer_first):
    host = await publish(hub, "Shared producer")
    run = await start(hub)
    author = await claim(hub, host, run)
    candidate = await command(hub, "artifact.stage", file_payload(
        hub, author, kind="record", data={"partial": "A useful component"}), author)
    if peer_first:
        reviewer = await peer_accept(hub, candidate, run, publish=False)
        assert not (await hub.artifact(candidate["id"]))["accepted"]
        await machine_accept(hub, candidate)
        await publish_accepted(hub, reviewer, run)
    else:
        await machine_accept(hub, candidate)
        assert not (await hub.artifact(candidate["id"]))["accepted"]
        await peer_accept(hub, candidate, run)
    assert (await hub.artifact(candidate["id"]))["accepted"]
    assert (await hub.task(host["id"]))["state"] != "done"
    consumer = await publish(hub, "Consumer of the completed task", requirements=[{
        "key": "complete-result", "task_id": host["id"], "task_revision": host["revision"]}])
    with pytest.raises(HubError) as missing:
        await claim(hub, consumer, run)
    assert missing.value.code == "PREREQUISITES_MISSING"
    snapshot = read_database(hub.root, run["id"])
    observed = next(task for task in snapshot["tasks"] if task["id"] == consumer["id"])
    assert not observed["requirements_satisfied"]
    partial_consumer = await publish(hub, "Consumer of the explicit partial artifact", requirements=[{
        "key": "component", "artifact_id": candidate["id"]}])
    assert (await claim(hub, partial_consumer, run)).attempt_id


async def test_monitoring_reads_a_requirement_on_a_task_as_the_hub_does(hub):
    # Monitoring does not ask for a candidate recorded as completing the task, which none is: a
    # requirement on a task is met on the dashboard once the task is done.
    await publish(hub, "Task 0")  # Completing it would stop the project.
    host = await publish(hub, "Shared producer")
    consumer = await publish(hub, "Consumer", requirements=[
        {"key": "result", "task_id": host["id"], "task_revision": host["revision"]}])
    run = await start(hub)

    def observed():
        return next(task for task in read_database(hub.root, run["id"])["tasks"] if task["id"] == consumer["id"])
    assert not observed()["requirements_satisfied"]
    author = await claim(hub, host, run)
    candidate = await command(hub, "artifact.stage", file_payload(
        hub, author, kind="record", data={"result": "The shared record"}), author)
    await machine_accept(hub, candidate)
    await peer_accept(hub, candidate, run)
    assert not observed()["requirements_satisfied"]  # Accepted, but its task is not completed.
    await finish_ordinary(hub, host["id"], author, artifact_ids=[candidate["id"]])
    await quiet(hub, author)
    assert (await hub.task(host["id"]))["state"] == "done"
    assert observed()["requirements_satisfied"] and not observed()["blocked_reasons"]
    assert (await claim(hub, consumer, run)).attempt_id


async def closed_on_anothers_result(hub, run):
    """A producer closed on its own accepted record, and a summary task closed on that same record:
    the record, the producer and the summary."""
    producer, summary = await publish(hub, "Producer"), await publish(hub, "Summary of the producer")
    author = await claim(hub, producer, run)
    candidate = await command(hub, "artifact.stage", file_payload(
        hub, author, kind="record", data={"result": "The shared record"}), author)
    await machine_accept(hub, candidate)
    await peer_accept(hub, candidate, run)
    await finish_ordinary(hub, producer["id"], author, artifact_ids=[candidate["id"]])
    await quiet(hub, author)
    closer = await claim(hub, summary, run)
    await finish_ordinary(hub, summary["id"], closer, artifact_ids=[candidate["id"]])
    await quiet(hub, closer)
    assert (await hub.task(summary["id"]))["state"] == "done"
    return candidate, producer, summary


def needs(task):
    return {"key": "result", "task_id": task["id"], "task_revision": task["revision"]}


async def test_a_task_completed_with_another_tasks_result_meets_the_requirements_that_name_it(hub):
    # A completion that cites no result of its own task is itself what meets a requirement on that
    # task, while the results it cites stand (completion_requirement).
    await publish(hub, "Task 0")  # Completing it would stop the project.
    run = await start(hub)
    pending = await publish(hub, "Summary still open")
    early = await publish(hub, "Early consumer", requirements=[needs(pending)])

    def observed(task):
        return next(row for row in read_database(hub.root, run["id"])["tasks"] if row["id"] == task["id"])

    def met(requirement):
        return hub.db.call(lambda c: hub._requirement(c, requirement))
    assert not await met(needs(pending)) and not observed(early)["requirements_satisfied"]
    candidate, producer, summary = await closed_on_anothers_result(hub, run)
    # The producer's completion cites its own result: its artifact is what meets a requirement on it.
    assert await hub.db.call(lambda c: hub._results_meeting(c, needs(producer))) == [candidate["id"]]
    consumer = await publish(hub, "Consumer", requirements=[needs(summary)])
    assert await met(needs(summary)) and observed(consumer)["requirements_satisfied"]
    cited = await hub.db.call(lambda c: completion_requirement(c, needs(summary)))
    assert cited["artifact_ids"] == [candidate["id"]] and cited["library"] == []
    # The attempt binds what the completion cites, and so does what it stages.
    follower = await claim(hub, consumer, run)
    [shown] = (await hub.context(follower.worker_id))["requirements"]
    assert shown["satisfied"] and shown["artifact_ids"] == [candidate["id"]] and shown["completion"] == cited
    built = await command(hub, "artifact.stage", file_payload(
        hub, follower, kind="record", data={"result": "Built on the summary"}), follower)
    assert candidate["id"] in (await hub.artifact(built["id"]))["input_refs"]
    # A cited result withdrawn: the completion no longer stands, for this requirement either; what
    # was built on it is withdrawn with it, and the consumer's executor reconsiders.
    await command(hub, "artifact.withdraw", {"artifact_id": candidate["id"], "reason": "The record was wrong."})
    assert not await met(needs(summary)) and not observed(consumer)["requirements_satisfied"]
    assert (await hub.artifact(built["id"]))["status"] == "withdrawn"
    waits = await hub.db.call(lambda c: [tuple(row) for row in c.execute(
        "SELECT state,wake_reason FROM continuations WHERE task_id=? AND preferred_worker=?",
        (consumer["id"], follower.worker_id))])
    assert waits == [("reconsider", "artifact_withdrawn")]


async def test_a_requirement_on_a_first_revision_is_met_by_the_later_completion_of_its_task(hub):
    await publish(hub, "Task 0")  # Completing it would stop the project.
    run = await start(hub)
    definitions = await publish(hub, "Definitions", constraints=["Leave every published file unchanged."])
    consumer = await publish(hub, "Consumer of the definitions", requirements=[needs(definitions)])

    def observed():
        return next(row for row in read_database(hub.root, run["id"])["tasks"] if row["id"] == consumer["id"])

    def met():
        return hub.db.call(lambda c: hub._requirement(c, needs(definitions)))
    author = await claim(hub, definitions, run)
    candidate = await command(hub, "artifact.stage", file_payload(
        hub, author, kind="record", data={"result": "The definitions"}), author)
    await machine_accept(hub, candidate)
    await peer_accept(hub, candidate, run)
    revised = await command(hub, "task.revise", {
        "task_id": definitions["id"], "revision": 1, "reason": "A review found that one published file must be corrected.",
        "contract": {**definitions["contract"], "constraints": ["Leave every published file unchanged, with one exception."]}})
    assert revised["revision"] == 2 and (await hub.artifact(candidate["id"]))["status"] == "accepted"
    await quiet(hub, author)  # The revision ended its attempt; it goes on at the second revision.
    again = await command(hub, "task.claim", {"task_id": definitions["id"], "revision": 2,
                                              "worker_id": author.worker_id, "run_id": run["id"]})
    closer = Actor(role=Role.WORKER, worker_id=author.worker_id, attempt_id=again["id"],
                   fencing_token=again["fencing_token"])
    assert not await met()
    await finish_ordinary(hub, definitions["id"], closer, artifact_ids=[candidate["id"]])
    await quiet(hub, closer)
    assert (await hub.task(definitions["id"]))["state"] == "done"
    # No result of the current revision exists; the completion answers for the first revision.
    assert await hub.db.call(lambda c: hub._results_meeting(c, needs(definitions))) == []
    assert await met() and observed()["requirements_satisfied"]
    follower = await claim(hub, consumer, run)
    [shown] = (await hub.context(follower.worker_id))["requirements"]
    assert shown["satisfied"] and shown["artifact_ids"] == [candidate["id"]]
    # The consumer closes as well: the requirement of its first contract is among its conditions.
    built = await command(hub, "artifact.stage", file_payload(
        hub, follower, kind="record", data={"result": "Built on the definitions"}), follower)
    await machine_accept(hub, built)
    await peer_accept(hub, built, run)
    await finish_ordinary(hub, consumer["id"], follower, artifact_ids=[built["id"]])
    await quiet(hub, follower)
    assert (await hub.task(consumer["id"]))["state"] == "done"


async def test_a_first_requirement_repointed_to_a_later_revision_is_met_through_the_current_one(hub):
    await publish(hub, "Task 0")  # Completing it would stop the project.
    run = await start(hub)
    definitions = await publish(hub, "Definitions")
    repointed = await publish(hub, "Consumer re-pointed under the same key", requirements=[needs(definitions)])
    renamed = await publish(hub, "Consumer re-pointed under another key", requirements=[needs(definitions)])
    author = await claim(hub, definitions, run)
    await command(hub, "task.revise", {
        "task_id": definitions["id"], "revision": 1, "reason": "The definitions are needed for a narrower case.",
        "contract": {**definitions["contract"], "objective": "Produce and review a bounded record, narrower."}})
    await quiet(hub, author)
    again = await command(hub, "task.claim", {"task_id": definitions["id"], "revision": 2,
                                              "worker_id": author.worker_id, "run_id": run["id"]})
    closer = Actor(role=Role.WORKER, worker_id=author.worker_id, attempt_id=again["id"],
                   fencing_token=again["fencing_token"])
    candidate = await command(hub, "artifact.stage", file_payload(
        hub, closer, kind="record", data={"result": "The narrower definitions"}), closer)
    await machine_accept(hub, candidate)
    await peer_accept(hub, candidate, run)
    await finish_ordinary(hub, definitions["id"], closer, artifact_ids=[candidate["id"]])
    await quiet(hub, closer)
    current = await hub.task(definitions["id"])
    assert current["state"] == "done" and current["revision"] == 2
    # The objective was replaced: nothing meets the requirement on the first revision.
    assert not await hub.db.call(lambda c: hub._requirement(c, needs(definitions)))
    assert await hub.db.call(lambda c: hub._requirement(c, needs(current)))

    async def revise_and_finish(task, key):
        await command(hub, "task.revise", {
            "task_id": task["id"], "revision": 1, "reason": "Depend on the narrower definitions.",
            "contract": {**task["contract"], "requirements": [{**needs(current), "key": key}]}})
        worker = await claim(hub, await hub.task(task["id"]), run)
        built = await command(hub, "artifact.stage", file_payload(
            hub, worker, kind="record", data={"result": "Built on the narrower definitions"}), worker)
        await machine_accept(hub, built)
        await peer_accept(hub, built, run)
        await finish_ordinary(hub, task["id"], worker, artifact_ids=[built["id"]])
        await quiet(hub, worker)

    # Re-pointed under the same key: the current requirement stands for the first one.
    await revise_and_finish(repointed, "result")
    assert (await hub.task(repointed["id"]))["state"] == "done"
    # Under another key the first requirement is a requirement of its own, and stays unmet.
    with pytest.raises(HubError) as refused:
        await revise_and_finish(renamed, "narrower-result")
    assert refused.value.code == "PREREQUISITES_MISSING"


def test_standing_requirements_drop_only_first_requirements_repointed_to_a_later_revision():
    first = [{"key": "a", "task_id": "t", "task_revision": 1}, {"key": "b", "task_id": "u", "task_revision": 2},
             {"key": "c", "artifact_id": "x"}, {"key": "d", "task_id": "v", "task_revision": 3}]
    current = [{"key": "a", "task_id": "t", "task_revision": 3}, {"key": "b", "task_id": "u", "task_revision": 2},
               {"key": "c", "artifact_id": "y"}, {"key": "d", "task_id": "w", "task_revision": 4}]
    # Only `a` is re-pointed: `b` names the same revision, `c` an artifact, `d` another task.
    assert standing_requirements(first, current) == first[1:] + current
    # The operator replaced `d` by the requirement on another task: the current one stands for it.
    assert standing_requirements(first, current, frozenset({"d"})) == first[1:3] + current


def test_a_replacement_counts_only_while_both_contracts_still_carry_what_it_records():
    first = [{"key": "a", "task_id": "t", "task_revision": 1}]
    current = [{"key": "a", "task_id": "w", "task_revision": 2}]
    row = {"key": "a", "original_json": canonical(first[0]), "replacement_json": canonical(current[0])}
    assert replaced_requirements([row], first, current) == frozenset({"a"})
    # A later revision changed the requirement under the key again, or dropped it.
    assert replaced_requirements([row], first, [{"key": "a", "task_id": "x", "task_revision": 1}]) == frozenset()
    assert replaced_requirements([row], first, []) == frozenset()
    assert replaced_requirements([row], first, current + [{"key": "a", "task_id": "x", "task_revision": 1}]) == frozenset()
    # The row is of another first requirement than the one the first contract has.
    assert replaced_requirements([row], [{"key": "a", "task_id": "u", "task_revision": 1}], current) == frozenset()
    assert replaced_requirements([], first, current) == frozenset()


async def test_the_operator_replaces_a_first_requirement_by_one_on_another_task(hub):
    # A task requires the whole of a long programme, though the one statement it needs is the
    # target of a child task whose proof is accepted, and unfinished tasks name it in their first
    # contracts. A revision that only names the child task lets it be claimed and never be closed.
    await publish(hub, "Task 0")  # Completing it would stop the project.
    run = await start(hub)
    programme = await publish(hub, "A long programme")  # It does not close here.
    child = await publish(hub, "The one statement of the programme that is needed")
    plain = await publish(hub, "Behind the programme, revised without a replacement", requirements=[needs(programme)])
    middle = await publish(hub, "Behind the programme", requirements=[needs(programme)])
    consumer = await publish(hub, "Names the task behind the programme in its first contract",
                             requirements=[needs(middle)])
    author = await claim(hub, child, run)
    proved = await command(hub, "artifact.stage", file_payload(
        hub, author, kind="record", data={"result": "The statement"}), author)
    await machine_accept(hub, proved)
    await peer_accept(hub, proved, run)
    await finish_ordinary(hub, child["id"], author, artifact_ids=[proved["id"]])
    await quiet(hub, author)
    on_child = [needs(await hub.task(child["id"]))]  # Under the same key as the first requirement.

    async def revise(task, **more):
        return await command(hub, "task.revise", {
            "task_id": task["id"], "revision": 1, "reason": "The child task's statement is all this task needs.",
            "contract": {**task["contract"], "requirements": on_child}, **more})

    async def finish(task):
        worker = await claim(hub, await hub.task(task["id"]), run)
        built = await command(hub, "artifact.stage", file_payload(
            hub, worker, kind="record", data={"result": "Built on the statement"}), worker)
        await machine_accept(hub, built)
        await peer_accept(hub, built, run)
        await finish_ordinary(hub, task["id"], worker, artifact_ids=[built["id"]])
        await quiet(hub, worker)

    # What `replaces` may name: a key of the first contract's requirements on a task, for which
    # the revised contract has one requirement, on another task.
    for wrong, contract in ((["absent"], {"requirements": on_child}), ([], {"requirements": on_child}),
                            (["result", "result"], {"requirements": on_child}),
                            (["result"], {"requirements": [needs(programme)]}),
                            (["result"], {"requirements": [{"key": "result", "artifact_id": proved["id"]}]}),
                            (["result"], {"requirements": []})):
        with pytest.raises(HubError) as refused:
            await command(hub, "task.revise", {
                "task_id": middle["id"], "revision": 1, "reason": "Not a replacement.",
                "contract": {**middle["contract"], **contract}, "replaces": wrong})
        assert refused.value.code in {"REQUIREMENT_NOT_REPLACEABLE", "INVALID_INPUT"}
    assert (await hub.task(middle["id"]))["revision"] == 1

    # Without `replaces` the first requirement stands: the task is claimed, and cannot close.
    await revise(plain)
    with pytest.raises(HubError) as refused:
        await finish(plain)
    assert refused.value.code == "PREREQUISITES_MISSING"

    # With it, the requirement on the child task is the one a completion answers.
    revised = await revise(middle, replaces=["result"])
    assert revised["revision"] == 2
    conditions = await hub.db.call(lambda c: hub._conditions(c, hub._task(c, middle["id"])))
    assert "requirement:result" not in conditions and "current-requirement:result" in conditions
    events = await hub.db.call(lambda c: [row["payload_json"] for row in c.execute(
        "SELECT payload_json FROM events WHERE kind='task.requirement_replaced' AND object_id=?", (middle["id"],))])
    assert len(events) == 1 and programme["id"] in events[0] and child["id"] in events[0]
    assert not await hub.db.call(lambda c: hub._requirement(c, needs(middle)))
    await finish(middle)
    assert (await hub.task(middle["id"]))["state"] == "done"
    # The task that names it at its first revision is met by its completion at the second, which
    # differs from the first in its requirements only.
    assert await hub.db.call(lambda c: hub._requirement(c, needs(middle)))
    await finish(consumer)
    assert (await hub.task(consumer["id"]))["state"] == "done"


async def test_only_the_operator_replaces_a_first_requirement(hub):
    await publish(hub, "Task 0")  # Completing it would stop the project.
    run = await start(hub)
    programme = await publish(hub, "A long programme")
    other = await publish(hub, "Another task")
    middle = await publish(hub, "Behind the programme", requirements=[needs(programme)])
    host = await publish(hub, "An open task")
    publisher = await claim(hub, host, run)
    owned = await command(hub, "task.publish", {"contract": {
        "title": "A worker's own task", "objective": "Produce and review a bounded software record.",
        "requirements": [needs(programme)]}}, publisher)
    # Its publisher may revise it, and may not take a requirement of its first contract away.
    with pytest.raises(HubError) as refused:
        await command(hub, "task.revise", {
            "task_id": owned["id"], "revision": 1, "reason": "Depend on another task instead.",
            "contract": {**owned["contract"], "requirements": [needs(other)]}, "replaces": ["result"]}, publisher)
    assert refused.value.code == "FORBIDDEN"
    assert (await hub.task(owned["id"]))["revision"] == 1
    # A later revision that changes the requirement again lets the first one stand as before.
    await command(hub, "task.revise", {
        "task_id": middle["id"], "revision": 1, "reason": "Another task gives what is needed.",
        "contract": {**middle["contract"], "requirements": [needs(other)]}, "replaces": ["result"]})

    def replaced():
        return hub.db.call(lambda c: hub._replaced_requirements(
            c, middle["id"], hub._original_task(c, middle["id"])["contract"]["requirements"],
            hub._task(c, middle["id"])["contract"]["requirements"]))
    assert await replaced() == frozenset({"result"})
    await command(hub, "task.revise", {
        "task_id": middle["id"], "revision": 2, "reason": "A third task after all.",
        "contract": {**middle["contract"], "requirements": [needs(host)]}})
    assert await replaced() == frozenset()
    # Replaced anew by the operator, the newest replacement is the one that counts.
    await command(hub, "task.revise", {
        "task_id": middle["id"], "revision": 3, "reason": "The third task, as a replacement.",
        "contract": {**middle["contract"], "requirements": [needs(host)], "title": "Behind the programme, again"},
        "replaces": ["result"]})
    assert await replaced() == frozenset({"result"})


async def test_an_invalidated_completion_meets_no_requirement_through_a_result_of_an_earlier_revision(hub):
    # An invalidation is recorded at the revision the task closed at; its accepted result may be
    # of an earlier one, which must not go on meeting requirements on the task.
    await publish(hub, "Task 0")  # Completing it would stop the project.
    run = await start(hub)
    cited, _, _ = await closed_on_anothers_result(hub, run)
    host = await publish(hub, "Host")
    author = await claim(hub, host, run)
    own = await command(hub, "artifact.stage", file_payload(
        hub, author, kind="record", data={"result": "The host's own record"}), author)
    await machine_accept(hub, own)
    await peer_accept(hub, own, run)
    retitled = await command(hub, "task.revise", {
        "task_id": host["id"], "revision": 1, "reason": "A clearer title.",
        "contract": {**host["contract"], "title": "Host, retitled"}})
    await quiet(hub, author)
    again = await command(hub, "task.claim", {"task_id": host["id"], "revision": retitled["revision"],
                                              "worker_id": author.worker_id, "run_id": run["id"]})
    closer = Actor(role=Role.WORKER, worker_id=author.worker_id, attempt_id=again["id"],
                   fencing_token=again["fencing_token"])
    await finish_ordinary(hub, host["id"], closer, artifact_ids=[own["id"], cited["id"]])
    await quiet(hub, closer)
    consumer = await publish(hub, "Consumer of the host", requirements=[needs(host)])

    def met():
        return hub.db.call(lambda c: [hub._requirement(c, {**needs(host), "task_revision": revision}) for revision in (1, 2)])

    def observed():
        return next(row for row in read_database(hub.root, run["id"])["tasks"] if row["id"] == consumer["id"])
    assert await met() == [True, True] and observed()["requirements_satisfied"]
    await command(hub, "artifact.withdraw", {"artifact_id": cited["id"], "reason": "The record was wrong."})
    assert (await hub.artifact(own["id"]))["status"] == "accepted"
    assert await met() == [False, False]
    assert [reason["code"] for reason in observed()["blocked_reasons"]] == ["provider_evidence_invalidated"]


async def test_an_interrupted_attempt_resumes_on_the_results_a_completion_cites(hub):
    # Parking and resuming check that the attempt bound what the completion cites; an attempt that
    # had bound something else is not moved onto it.
    from tests.coordination.test_interruptions import interrupted

    await publish(hub, "Task 0")  # Completing it would stop the project.
    first = await start(hub)
    candidate, _, summary = await closed_on_anothers_result(hub, first)
    await command(hub, "run.pause", {"run_id": first["id"]})
    old_run, task, worker, origin, payload = await interrupted(hub, contract={
        "title": "Interrupted consumer", "objective": "Produce and review a bounded software record.",
        "requirements": [needs(summary)]})
    assert origin["input_refs_json"] == '["' + candidate["id"] + '"]'
    parked = await command(hub, "runtime.park_interrupted", payload, RUNNER)
    [ticket] = read_database(hub.root, old_run["id"])["interruptions"]["tickets"]
    assert "original_requirement_evidence_changed" not in ticket["blocked_reasons"]

    def unbound(c):
        return hub._interruption_inputs(c, {**origin, "input_refs_json": "[]"}, hub._task(c, task["id"]))
    with pytest.raises(HubError) as refused:
        await hub.db.call(unbound)
    assert refused.value.code == "PREREQUISITES_MISSING"
    attempt = await command(hub, "interruption.resume", {
        "interruption_id": parked["interruption_id"], "run_id": (await start(hub))["id"]}, RUNNER)
    assert attempt["worker_id"] == worker["id"] and attempt["id"] != origin["id"]


async def test_staging_retry_does_not_duplicate_review_and_review_must_bind_inputs(hub):
    host, run = await publish(hub, "Immutable contribution"), await start(hub)
    author = await claim(hub, host, run)
    payload = file_payload(hub, author, kind="record", data={"component": "same immutable content"})
    candidate = await command(hub, "artifact.stage", payload, author, key="stage-once")
    replay = await command(hub, "artifact.stage", payload, author, key="stage-once")
    assert replay["id"] == candidate["id"]
    reviews = [task for task in await hub.list_tasks() if task["contract"]["kind"] == "review"]
    assert len(reviews) == 1
    with pytest.raises(HubError):
        await command(hub, "task.claim", {"task_id": reviews[0]["id"], "revision": 1,
                                          "worker_id": author.worker_id, "run_id": run["id"]})
    reviewer = await claim(hub, reviews[0], run)
    binding = reviews[0]["collaboration"]["review"]
    with pytest.raises(HubError) as wrong:
        await command(hub, "review.accept", {
            **{key: binding[key] for key in ("candidate_id", "candidate_hash", "task_revision", "input_refs", "policy")},
            "candidate_hash": "0" * 64, "verdict": "approve", "rationale": "Incorrect binding.",
            "evidence": ["A claim about another candidate."], "qualifications": [],
        }, reviewer)
    assert wrong.value.code == "REVIEW_BINDING_MISMATCH"
    assert (await hub.worker(reviewer.worker_id))["state"] == "running"
    assert not (await hub.artifact(candidate["id"]))["accepted"]


async def test_operator_validation_cannot_make_private_record_public(hub):
    host, run = await publish(hub, "Private diagnostic isolation"), await start(hub)
    author = await claim(hub, host, run)
    private = await command(hub, "record.private", {"kind": "diagnostic", "data": {"log": "Local observation"}}, author)
    with pytest.raises(HubError) as denied:
        await command(hub, "artifact.accept", {"artifact_id": private["id"], "policy": "general.peer@1",
                                               "verdict": "accepted", "details": {}, "qualifications": []})
    assert denied.value.code == "PRIVATE_RECORD"
    assert (await hub.artifact(private["id"]))["status"] == "private"
    assert len(await hub.list_tasks()) == 1
