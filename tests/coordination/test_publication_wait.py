"""A worker waits for a candidate of its own task to reach an outcome: published by the
Integrator, or rejected, deferred, withdrawn or superseded. The check is mechanical."""
from __future__ import annotations

from pathlib import Path

import pytest

from formal_geyser.coordination.batch_integration import (
    BATCH_DELAY_MS,
    FAULT_RETRY_MS,
    RETRY_ABANDON_MS,
)
from formal_geyser.coordination.errors import HubError
from formal_geyser.coordination.models import Actor, Role
from tests.coordination.lifecycle_helpers import select_review
from tests.coordination.publication_helpers import new_hub
from tests.coordination.review_helpers import accept
from tests.coordination.test_collaborative_core import (
    VALIDATOR,
    claim,
    command,
    machine,
    publish,
    quiet,
    review,
    stage,
    start,
    worker_actor,
)

CHECKPOINT = {"summary": "The candidate is staged.", "next_action": "Act on its outcome.", "input_refs": []}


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


async def pause(hub, attempt, *candidates):
    return await command(hub, "task.pause", {"reason": "Wait for the candidate's outcome.", "checkpoint": CHECKPOINT,
                                             "predicate": {"publications": list(candidates)}}, worker_actor(attempt))


async def wait_of(hub, attempt):
    [row] = [item for item in await hub.list_continuations() if item["origin_attempt"] == attempt["id"]]
    return row


async def notices(hub, task_id, candidate_id):
    return await hub.db.call(lambda c: [row["reason"] for row in c.execute(
        "SELECT reason FROM notifications WHERE task_id=? AND object_id=? ORDER BY created_at,id",
        (task_id, candidate_id))])


async def staged(hub, run, title):
    task = await publish(hub, title)
    author = await claim(hub, task, run)
    return task, author, await stage(hub, author)


async def accepted(hub, run, candidate):
    await machine(hub, candidate)
    reviewer = await select_review(hub, candidate["review_task_id"], run["id"])
    await accept(hub, reviewer)
    await hub.ordinary_turn_completed(reviewer["worker_id"], reviewer["id"])
    return reviewer


async def integrator(hub, run, now):
    now[0] += BATCH_DELAY_MS
    return await hub.db.call(lambda c: hub._batch_assignment(c, run["id"], None), write=True)


async def publish_batch(hub, assignment):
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


async def test_the_wait_holds_through_review_and_ends_at_publication(case):
    hub, run, now = case
    task, author, candidate = await staged(hub, run, "Published contribution")
    await pause(hub, author, candidate["artifact_id"])
    await quiet(hub, author)
    wait = await wait_of(hub, author)
    assert wait["state"] == "waiting"
    # Mechanical: no answer deadline, and no Waker decision.
    assert await hub.db.call(lambda c: c.execute("SELECT count(*) FROM wait_deadlines").fetchone()[0]) == 0
    await accepted(hub, run, candidate)
    assert (await wait_of(hub, author))["state"] == "waiting"  # Accepted, not yet published.
    await publish_batch(hub, await integrator(hub, run, now))
    wait = await wait_of(hub, author)
    assert (wait["state"], wait["wake_reason"]) == ("reconsider", "candidate_published")
    told = await notices(hub, task["id"], candidate["artifact_id"])
    assert any("was published to the Library by the Integrator" in text for text in told)
    assert await hub.db.call(lambda c: c.execute("SELECT count(*) FROM helper_intents WHERE kind='wake'").fetchone()[0]) == 0


async def test_a_review_rejection_ends_the_waits_of_the_author_and_a_co_executor(case):
    hub, run, _ = case
    task = await publish(hub, "Rejected contribution")
    author, peer = await claim(hub, task, run), await claim(hub, task, run)
    candidate = await stage(hub, author)
    await pause(hub, author, candidate["artifact_id"])
    await pause(hub, peer, candidate["artifact_id"])
    await machine(hub, candidate)
    reviewer = await select_review(hub, candidate["review_task_id"], run["id"])
    await review(hub, reviewer, "request_changes")
    await quiet(hub, reviewer)  # The verdict commits once the review turn is quiescent.
    for attempt in (author, peer):
        wait = await wait_of(hub, attempt)
        assert (wait["state"], wait["wake_reason"]) == ("reconsider", "candidate_rejected")
    told = await notices(hub, task["id"], candidate["artifact_id"])
    assert [text for text in told if "was rejected in review" in text] == [told[-1]]  # Told once.


async def test_a_deferral_ends_the_wait_and_says_why(case):
    hub, run, now = case
    task, author, candidate = await staged(hub, run, "Deferred contribution")
    await pause(hub, author, candidate["artifact_id"])
    await accepted(hub, run, candidate)
    assignment = await integrator(hub, run, now)
    await command(hub, "integrator.defer", {"candidate_id": candidate["artifact_id"],
                                            "reason": "Waiting for its source page."}, worker_actor(assignment))
    wait = await wait_of(hub, author)
    assert (wait["state"], wait["wake_reason"]) == ("reconsider", "candidate_deferred")
    told = await notices(hub, task["id"], candidate["artifact_id"])
    assert any("deferred" in text and "Waiting for its source page." in text for text in told)


async def test_a_machine_rejection_and_a_withdrawal_end_the_wait(case):
    hub, run, _ = case
    task, author, candidate = await staged(hub, run, "Invalid contribution")
    await pause(hub, author, candidate["artifact_id"])
    await command(hub, "artifact.accept", {"artifact_id": candidate["artifact_id"],
                                           "policy": candidate["publication_policy"], "verdict": "rejected",
                                           "details": {"scope": "test domain evidence"}, "qualifications": []},
                  VALIDATOR)
    wait = await wait_of(hub, author)
    assert (wait["state"], wait["wake_reason"]) == ("reconsider", "candidate_rejected")
    assert any("rejected by its machine validation" in text
               for text in await notices(hub, task["id"], candidate["artifact_id"]))

    other, writer, withdrawn = await staged(hub, run, "Abandoned contribution")
    await pause(hub, writer, withdrawn["artifact_id"])
    await command(hub, "artifact.withdraw", {"artifact_id": withdrawn["artifact_id"], "reason": "Route abandoned."})
    wait = await wait_of(hub, writer)
    assert (wait["state"], wait["wake_reason"]) == ("reconsider", "candidate_withdrawn")


async def test_only_an_unsettled_candidate_of_the_own_task_is_awaited(case):
    hub, run, _ = case
    _, author, candidate = await staged(hub, run, "Own contribution")
    _, stranger, foreign = await staged(hub, run, "Foreign contribution")
    for named in (foreign["artifact_id"], "no-such-candidate"):
        with pytest.raises(HubError) as refused:
            await pause(hub, author, named)
        assert refused.value.code == "PUBLICATION_NOT_OWN"
    await command(hub, "artifact.withdraw", {"artifact_id": candidate["artifact_id"], "reason": "Superseded draft."})
    with pytest.raises(HubError) as refused:
        await pause(hub, author, candidate["artifact_id"])
    assert refused.value.code == "PUBLICATION_SETTLED" and "was withdrawn" in refused.value.message
    assert [item for item in await hub.list_continuations() if item["origin_attempt"] == author["id"]] == []
    with pytest.raises(HubError) as refused:
        await command(hub, "task.pause", {"reason": "Nothing.", "checkpoint": CHECKPOINT, "predicate": {}},
                      worker_actor(stranger))
    assert refused.value.code == "WAIT_CONDITION_REQUIRED" and "publications" in refused.value.message


async def deferred(hub, run, now, candidate, **retry):
    """The accepted candidate, deferred by the Integrator in a batch that then ends empty."""
    assignment = await integrator(hub, run, now)
    await command(hub, "integrator.defer", {"candidate_id": candidate["artifact_id"],
                                            "reason": "Lake could not start.", **retry}, worker_actor(assignment))
    status = await command(hub, "integrator.status", {}, worker_actor(assignment))
    await command(hub, "integrator.finish_empty", {}, worker_actor(assignment))
    await quiet(hub, assignment)
    return status["deferred"]


async def retries(hub):
    return await hub.db.call(lambda c: c.execute("SELECT count(*) FROM integration_retries").fetchone()[0])


async def test_a_deferral_for_a_fault_keeps_the_wait_and_ends_by_itself(case):
    hub, run, now = case
    task, author, candidate = await staged(hub, run, "Sound contribution")
    await pause(hub, author, candidate["artifact_id"])
    await accepted(hub, run, candidate)
    [listed] = await deferred(hub, run, now, candidate, retry_after_fault=True)
    assert listed["retry"] == {"fault": True, "candidates": []}
    assert (await wait_of(hub, author))["state"] == "waiting"
    told = await notices(hub, task["id"], candidate["artifact_id"])
    assert any("Lake could not start." in text and "queue by itself once the service works again" in text
               for text in told)
    # Nothing was published since, and six hours have not passed.
    assert await integrator(hub, run, now) is None and await retries(hub) == 1
    now[0] += FAULT_RETRY_MS
    await publish_batch(hub, await integrator(hub, run, now))
    wait = await wait_of(hub, author)
    assert (wait["state"], wait["wake_reason"]) == ("reconsider", "candidate_published")
    assert await retries(hub) == 0


async def test_a_deferral_for_a_fault_ends_once_mathematics_has_been_published_since(case):
    hub, run, now = case
    _, author, candidate = await staged(hub, run, "Sound contribution")
    _, _, other = await staged(hub, run, "Later contribution")
    await pause(hub, author, candidate["artifact_id"])
    await accepted(hub, run, candidate)
    await deferred(hub, run, now, candidate, retry_after_fault=True)
    await accepted(hub, run, other)
    await publish_batch(hub, await integrator(hub, run, now))  # The service works: the other is published.
    assert (await wait_of(hub, author))["state"] == "waiting"
    await publish_batch(hub, await integrator(hub, run, now))
    assert (await wait_of(hub, author))["wake_reason"] == "candidate_published"


async def test_a_deferral_that_waits_for_another_contribution_ends_when_that_one_is_published(case):
    hub, run, now = case
    task, author, candidate = await staged(hub, run, "Dependent contribution")
    _, _, needed = await staged(hub, run, "Needed contribution")
    await pause(hub, author, candidate["artifact_id"])
    await accepted(hub, run, candidate)
    [listed] = await deferred(hub, run, now, candidate, retry_after=[needed["artifact_id"]])
    assert listed["retry"] == {"fault": False, "candidates": [needed["artifact_id"]]}
    told = await notices(hub, task["id"], candidate["artifact_id"])
    assert any(f"once {needed['artifact_id']} is published" in text for text in told)
    now[0] += FAULT_RETRY_MS
    assert await integrator(hub, run, now) is None  # What it needs is not published: time does not end it.
    await accepted(hub, run, needed)
    await publish_batch(hub, await integrator(hub, run, now))
    assert (await wait_of(hub, author))["state"] == "waiting"
    await publish_batch(hub, await integrator(hub, run, now))
    assert (await wait_of(hub, author))["wake_reason"] == "candidate_published"


async def test_an_automatic_retry_is_given_up_when_what_it_waits_for_will_not_be_published(case):
    hub, run, now = case
    task, author, candidate = await staged(hub, run, "Dependent contribution")
    _, _, needed = await staged(hub, run, "Needed contribution")
    _, writer, late = await staged(hub, run, "Late contribution")
    for attempt, waited in ((author, candidate), (writer, late)):
        await pause(hub, attempt, waited["artifact_id"])
    await accepted(hub, run, candidate)
    await accepted(hub, run, late)
    assignment = await integrator(hub, run, now)
    for item, awaited in ((candidate, needed), (late, candidate)):
        await command(hub, "integrator.defer", {"candidate_id": item["artifact_id"], "reason": "Needs a module.",
                                                "retry_after": [awaited["artifact_id"]]}, worker_actor(assignment))
    await command(hub, "integrator.finish_empty", {}, worker_actor(assignment))
    await quiet(hub, assignment)
    await command(hub, "artifact.withdraw", {"artifact_id": needed["artifact_id"], "reason": "Route abandoned."})
    assert await integrator(hub, run, now) is None
    wait = await wait_of(hub, author)
    assert (wait["state"], wait["wake_reason"]) == ("reconsider", "candidate_deferred")
    told = await notices(hub, task["id"], candidate["artifact_id"])
    assert any("was given up" in text and needed["artifact_id"] in text for text in told)
    # The contribution that waits for the deferred one waits on: that one may still be published.
    assert (await wait_of(hub, writer))["state"] == "waiting" and await retries(hub) == 1
    now[0] += RETRY_ABANDON_MS
    assert await integrator(hub, run, now) is None
    assert (await wait_of(hub, writer))["wake_reason"] == "candidate_deferred" and await retries(hub) == 0


async def test_a_retry_by_hand_ends_an_automatic_one_and_a_deferral_names_real_contributions(case):
    hub, run, now = case
    _, author, candidate = await staged(hub, run, "Sound contribution")
    await accepted(hub, run, candidate)
    assignment = await integrator(hub, run, now)
    for retry, code in (({"retry_after": [candidate["artifact_id"]]}, "INVALID_INTEGRATOR_INPUT"),
                        ({"retry_after": ["no-such-candidate"]}, "NOT_FOUND"),
                        ({"retry_after_fault": "yes"}, "INVALID_INTEGRATOR_INPUT"),
                        ({"retry_after": "all"}, "INVALID_INTEGRATOR_INPUT")):
        with pytest.raises(HubError) as refused:
            await command(hub, "integrator.defer", {"candidate_id": candidate["artifact_id"],
                                                    "reason": "Lake could not start.", **retry},
                          worker_actor(assignment))
        assert refused.value.code == code
    await command(hub, "integrator.defer", {"candidate_id": candidate["artifact_id"],
                                            "reason": "Lake could not start.", "retry_after_fault": True},
                  worker_actor(assignment))
    await command(hub, "integrator.finish_empty", {}, worker_actor(assignment))
    await quiet(hub, assignment)
    await pause(hub, author, candidate["artifact_id"])  # A wait on it is accepted: it is on its way.
    await command(hub, "integrator.retry", {"candidate_id": candidate["artifact_id"],
                                            "reason": "The service was repaired."})
    assert await retries(hub) == 0
    await publish_batch(hub, await integrator(hub, run, now))
    assert (await wait_of(hub, author))["wake_reason"] == "candidate_published"
