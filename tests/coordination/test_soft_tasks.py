"""Tasks as soft direction of labour: requirements that are hints, a publisher's retirement of
its own task, and waits that end on a result whoever published it."""
from __future__ import annotations

import pytest

from formal_geyser.coordination.errors import HubError
from formal_geyser.coordination.models import ProjectConfig

from .lifecycle_helpers import finish_ordinary
from .publication_helpers import file_payload, new_hub
from .test_hub import (
    OP,
    RUNNER,
    accept,
    checkpoint,
    claim,
    command,
    contract,
    publish,
    requirement,
    start,
    submit,
    worker,
)

pytestmark = pytest.mark.asyncio


@pytest.fixture
async def gating(tmp_path):
    result = await new_hub(tmp_path)
    try:
        yield result
    finally:
        await result.close()


@pytest.fixture
async def advisory(tmp_path):
    result = await new_hub(tmp_path, config=ProjectConfig(requirements="advisory"))
    try:
        yield result
    finally:
        await result.close()


async def open_titles(hub, pinned=None):
    return await hub.db.call(lambda c: [item["title"] for item in hub._open_opportunities(c, pinned=pinned)])


# -- requirements as hints ------------------------------------------------------------------


async def test_a_gating_project_keeps_a_task_with_an_unmet_requirement_closed(gating):
    provider = await publish(gating, "Provider")
    consumer = await publish(gating, "Consumer", requirements=[requirement(provider)])
    run = await start(gating)
    assert gating.config.requirements == "gating"
    assert await open_titles(gating) == ["Provider"]
    with pytest.raises(HubError) as refused:
        await claim(gating, consumer, await worker(gating), run)
    assert refused.value.code == "PREREQUISITES_MISSING"


async def test_where_requirements_are_hints_a_task_is_claimed_staged_from_and_completed(advisory):
    provider = await publish(advisory, "Provider")
    consumer = await publish(advisory, "Consumer", requirements=[requirement(provider)])
    run = await start(advisory)
    attempt, actor = await claim(advisory, consumer, await worker(advisory), run)
    # The worker reads which requirement does not hold; nothing refuses its work for it.
    packet = await advisory.context(actor.worker_id)
    assert [item["satisfied"] for item in packet["requirements"]] == [False]
    result = await command(advisory, "artifact.stage", file_payload(
        advisory, actor, data={"result": "built without the provider's result"}), actor)
    await accept(advisory, result["artifact_id"])
    assert (await advisory.artifact(result["artifact_id"]))["status"] == "accepted"
    await finish_ordinary(advisory, consumer["id"], actor, artifact_ids=[result["artifact_id"]])
    await command(advisory, "runtime.quiescent", {
        "worker_id": actor.worker_id,
        "snapshot": advisory.blobs.snapshot(advisory.workspace(actor.worker_id))}, RUNNER)
    assert (await advisory.task(consumer["id"]))["state"] == "done"
    assert (await advisory.task(provider["id"]))["state"] == "ready"


async def test_tasks_whose_requirements_do_not_hold_are_admitted_after_those_that_can_be_worked_on(advisory):
    provider = await publish(advisory, "Provider", priority=3)
    # Published first and of the first priority, yet behind every task that can start now.
    waiting = await publish(advisory, "Needs the provider", priority=0, requirements=[requirement(provider)])
    await publish(advisory, "Free work", priority=3)
    assert await open_titles(advisory) == ["Provider", "Free work", "Needs the provider"]
    # A pin is the operator's word: it goes first whatever its requirements.
    await command(advisory, "task.set_pinned", {"task_id": waiting["id"], "pinned": True})
    assert await open_titles(advisory) == ["Needs the provider", "Provider", "Free work"]
    assert await open_titles(advisory, pinned=False) == ["Provider", "Free work"]


async def test_admission_keys_put_unready_tasks_last_within_the_unpinned(advisory):
    key = advisory._admission_key
    candidate = {"priority": 1, "published_at": 5, "task_id": "t", "pinned_at": None}
    assert key(candidate) == key(candidate, ready=True) < key(candidate, ready=False)
    # Ready and waited on by nobody still precedes unready and of an earlier priority.
    assert key({**candidate, "priority": 3}) < key({**candidate, "priority": 0}, ready=False)
    pinned = {**candidate, "pinned_at": 9}
    assert key(pinned, ready=False) == key(pinned) < key(candidate)


# -- a publisher retires its own task -------------------------------------------------------


async def published_child(hub):
    """A task that one worker published from its own task and another worker executes."""
    parent = await publish(hub, "Parent")
    run = await start(hub)
    _, publisher = await claim(hub, parent, await worker(hub), run)
    child = await command(hub, "task.publish", {"contract": contract("Child")}, publisher)
    _, executor = await claim(hub, child, await worker(hub), run)
    return run, parent, child, publisher, executor


def retirement(task, **fields):
    return {"task_id": task["id"], "revision": task["revision"], **fields}


async def test_the_publisher_retires_its_task_and_the_executor_reads_why(advisory):
    hub = advisory
    _, _, child, publisher, executor = await published_child(hub)
    reason = "Its target was proved under another task."
    retired = await command(hub, "task.retire", retirement(child, reason=reason), publisher)
    assert retired["state"] == "retired"
    [event] = [item for item in await hub.events(limit=1000) if item["kind"] == "task.retire"]
    assert event["payload"] == {"retired_by": publisher.worker_id, "reason": reason}
    messages = await hub.db.call(lambda c: [dict(row) for row in c.execute(
        "SELECT sender_id,recipient_id FROM peer_messages")])
    assert messages == [{"sender_id": publisher.worker_id, "recipient_id": executor.worker_id}]
    # Its task is gone, so the message itself turns the executor to it.
    assert (await hub.db.call(lambda c: c.execute(
        "SELECT pending_wake FROM workers WHERE id=?", (executor.worker_id,)).fetchone()[0])) == 1
    with pytest.raises(HubError) as again:
        await command(hub, "task.retire", retirement(retired, reason=reason), publisher)
    assert again.value.code == "TASK_TERMINAL"


async def test_only_the_publisher_retires_and_only_with_a_reason(gating):
    hub = gating
    _, parent, child, publisher, executor = await published_child(hub)
    with pytest.raises(HubError) as stranger:
        await command(hub, "task.retire", retirement(child, reason="I would rather not do it."), executor)
    assert stranger.value.code == "PUBLISHER_REQUIRED"
    # The operator published the parent: its executor is no publisher of it.
    with pytest.raises(HubError) as own:
        await command(hub, "task.retire", retirement(parent, reason="Done with it."), publisher)
    assert own.value.code == "PUBLISHER_REQUIRED"
    for reason in (None, "", "   ", "x" * 4001):
        with pytest.raises(HubError) as silent:
            await command(hub, "task.retire", retirement(child, **({} if reason is None else {"reason": reason})),
                          publisher)
        assert silent.value.code == "REASON_REQUIRED"
    with pytest.raises(HubError) as stale:
        await command(hub, "task.retire", {"task_id": child["id"], "revision": child["revision"] + 1,
                                           "reason": "Stale."}, publisher)
    assert stale.value.code == "STALE_REVISION"
    assert (await hub.task(child["id"]))["state"] != "retired"
    # The operator retires any task, as before, and owes no reason.
    assert (await command(hub, "task.retire", retirement(child), OP))["state"] == "retired"


async def test_a_task_with_a_pending_candidate_is_not_retired_by_its_publisher(gating):
    hub = gating
    _, _, child, publisher, executor = await published_child(hub)
    staged = await command(hub, "artifact.stage", file_payload(hub, executor, data={"result": "almost there"}),
                           executor)
    assert (await hub.artifact(staged["artifact_id"]))["status"] == "staged"
    with pytest.raises(HubError) as pending:
        await command(hub, "task.retire", retirement(child, reason="No longer wanted."), publisher)
    assert pending.value.code == "CANDIDATES_PENDING" and staged["artifact_id"] in pending.value.message
    assert (await hub.artifact(staged["artifact_id"]))["status"] == "staged"
    await command(hub, "artifact.withdraw", {"artifact_id": staged["artifact_id"]})
    retired = await command(hub, "task.retire", retirement(child, reason="No longer wanted."), publisher)
    assert retired["state"] == "retired"


# -- a wait ends on a result whoever published it ----------------------------------------------

WANTED = "Langlands.Test.WantedResultStatement"


async def waiting_on(hub, need):
    """A worker that waits on a provider task for `need`, and another task's author."""
    provider = await publish(hub, "Provider")
    other, waiting = await publish(hub, "Other task"), await publish(hub, "Waiting work")
    run = await start(hub)
    _, author = await claim(hub, other, await worker(hub), run)
    _, waiter = await claim(hub, waiting, await worker(hub), run)
    parked = await command(hub, "task.pause", {
        "reason": "Wait for the provider.", "checkpoint": checkpoint(),
        "predicate": {"subscriptions": [{"task_id": provider["id"], "need": need}]}}, waiter)
    return run, provider, other, author, parked


async def wake_intents(hub):
    return await hub.db.call(lambda c: [hub._helper(c, row["id"]) for row in c.execute(
        "SELECT id FROM helper_intents WHERE kind='wake' ORDER BY created_at,rowid")])


async def test_a_need_that_names_what_another_task_published_is_put_to_the_waker(gating):
    hub = gating
    run, provider, other, author, parked = await waiting_on(hub, f"A Library proof of {WANTED}.")
    result = await submit(hub, author, statement_declaration=WANTED, declaration="Langlands.Test.wantedResult")
    await accept(hub, result["artifact_id"])
    [intent] = await wake_intents(hub)
    assert intent["candidates"]["pairs"] == [{"continuation_id": parked["continuation_id"], "task_id": provider["id"],
                                              "elsewhere": [result["artifact_id"]]}]
    packet = await hub.wake_packet(intent)
    assert "published elsewhere" in packet["instruction"]
    [task] = packet["tasks"]
    assert task == {"task": "task_1", "title": "Provider", "published": []}
    [pair] = packet["pairs"]
    [published] = pair["published_elsewhere"]
    assert published["statement_declaration"] == WANTED and published["declaration"] == "Langlands.Test.wantedResult"
    assert published["kind"] and published["published_at"] and "candidate_id" not in published
    # The waker's yes ends the wait as a publication of the subscribed task would.
    decided = await hub.complete_wake(intent["id"], {"pair_1": True})
    assert decided == {"outcome": "decided", "woken": [parked["continuation_id"]]}
    [wait] = [item for item in await hub.list_continuations() if item["id"] == parked["continuation_id"]]
    assert (wait["state"], wait["wake_reason"]) == ("reconsider", "subscribed_task_changed")


@pytest.mark.parametrize("need,published", [
    ("Its accepted result.", {"statement_declaration": WANTED}),                    # The need names nothing.
    (f"A proof of {WANTED}Extended.", {"statement_declaration": WANTED}),             # Another, longer name.
    ("A proof of Langlands.Test.Short.", {"statement_declaration": "Langlands.Test.Short"}),  # Too short to mean it.
    (f"A proof of {WANTED}.", {"result": "no declaration"}),                         # Nothing declared.
])
async def test_other_publications_ask_the_waker_nothing(gating, need, published):
    hub = gating
    _, _, _, author, parked = await waiting_on(hub, need)
    result = await submit(hub, author, **published)
    await accept(hub, result["artifact_id"])
    assert await wake_intents(hub) == []
    [wait] = [item for item in await hub.list_continuations() if item["id"] == parked["continuation_id"]]
    assert wait["state"] == "waiting"


async def test_the_subscribed_task_s_own_publication_is_one_pair_as_before(gating):
    hub = gating
    provider, waiting = await publish(hub, "Provider"), await publish(hub, "Waiting work")
    run = await start(hub)
    _, author = await claim(hub, provider, await worker(hub), run)
    _, waiter = await claim(hub, waiting, await worker(hub), run)
    parked = await command(hub, "task.pause", {
        "reason": "Wait for the provider.", "checkpoint": checkpoint(),
        "predicate": {"subscriptions": [{"task_id": provider["id"], "need": f"A proof of {WANTED}."}]}}, waiter)
    result = await submit(hub, author, statement_declaration=WANTED)
    await accept(hub, result["artifact_id"])
    [intent] = await wake_intents(hub)
    assert intent["candidates"]["pairs"] == [{"continuation_id": parked["continuation_id"], "task_id": provider["id"]}]
    [pair] = (await hub.wake_packet(intent))["pairs"]
    assert "published_elsewhere" not in pair
