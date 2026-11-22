"""A question that the worker asked read without answering, while its asker waits on the answer, is
delivered again, twice at most, and then closed so that the asker goes on."""
from __future__ import annotations

from uuid import uuid4

import pytest

from formal_geyser.coordination.config import initialize
from formal_geyser.coordination.hub import Hub
from formal_geyser.coordination.models import (
    Actor,
    Command,
    Limits,
    ProjectConfig,
    Role,
    WaitConfig,
)

OP, RUNNER = Actor(role=Role.OPERATOR), Actor(role=Role.RUNNER)
CHECKPOINT = {"summary": "Saved progress", "next_action": "Continue from the saved progress", "input_refs": []}
DAY = 24 * 60 * 60_000


class Clock:
    def __init__(self):
        self.now = 1_000_000

    def __call__(self):
        return self.now


@pytest.fixture
def clock():
    return Clock()


@pytest.fixture
async def hub(tmp_path, clock):
    initialize(tmp_path, ProjectConfig(limits=Limits(), waits=WaitConfig(answer_deadline_minutes=8000)))
    result = Hub(tmp_path, clock=clock)
    yield result
    await result.close()


async def command(hub, name, payload=None, actor=OP):
    return await hub.execute(Command(name=name, key=uuid4().hex, payload=payload or {}), actor)


async def two_workers(hub):
    """Two workers, each working on a task of its own: their actors, and the run."""
    run = await command(hub, "run.start")
    actors = []
    for title in ("Asker", "Expert"):
        task = await command(hub, "task.publish", {"contract": {"title": title, "objective": f"Do the {title} work."}})
        worker = await command(hub, "worker.register")
        attempt = await command(hub, "task.claim", {
            "task_id": task["id"], "revision": 1, "worker_id": worker["id"], "run_id": run["id"]})
        actors.append(Actor(role=Role.WORKER, worker_id=worker["id"], attempt_id=attempt["id"],
                            fencing_token=attempt["fencing_token"]))
    return (*actors, run)


async def ask_and_wait(hub, asker, expert):
    question = await command(hub, "talk.send", {
        "message_id": uuid4().hex, "text": "Which module accounts for the count?", "recipient_id": expert.worker_id,
        "kind": "question"}, asker)
    await command(hub, "task.pause", {"reason": "Wait for the answer.", "checkpoint": CHECKPOINT,
                                      "predicate": {"answers": [question["id"]]}}, asker)
    return question["id"]


async def read(hub, expert):
    """The expert's turn takes delivery of its unread messages and acknowledges them."""
    page = await hub.peer_unread(expert, worker_id=expert.worker_id)
    if page["delivery_id"]:
        await command(hub, "talk.ack", {"delivery_id": page["delivery_id"]}, expert)
    return [message["id"] for message in page["messages"]]


async def end_turn(hub, expert):
    """The expert's turn ends without an answer; it pauses on something else."""
    request = await command(hub, "message.request", {
        "request_key": uuid4().hex, "title": "Edition", "text": "Which edition is meant?"}, expert)
    await command(hub, "task.pause", {"reason": "Wait for the operator.", "checkpoint": CHECKPOINT,
                                      "predicate": request["wait_predicate"]}, expert)
    await command(hub, "runtime.quiescent", {
        "worker_id": expert.worker_id, "snapshot": hub.blobs.snapshot(hub.workspace(expert.worker_id))}, RUNNER)


async def check(hub):
    hub._overdue_check_at = 0.0
    await hub.end_overdue_waits()


async def offers(hub, question):
    return await hub.db.call(lambda c: [tuple(row) for row in c.execute(
        "SELECT offers,closed_at IS NOT NULL FROM peer_question_offers WHERE question_id=?", (question,))])


async def waits_of(hub, actor):
    return [(wait["state"], wait["wake_reason"]) for wait in await hub.list_continuations()
            if wait["preferred_worker"] == actor.worker_id]


async def test_a_question_read_in_a_turn_that_did_not_answer_it_is_delivered_again(hub, clock):
    asker, expert, _ = await two_workers(hub)
    question = await ask_and_wait(hub, asker, expert)
    await check(hub)
    assert await offers(hub, question) == []  # Not read yet.
    assert await read(hub, expert) == [question]
    await check(hub)
    assert await offers(hub, question) == []  # Read, and the expert is still at work.
    await end_turn(hub, expert)
    clock.now += Hub.QUESTION_OFFER_MS - 1
    await check(hub)
    assert await offers(hub, question) == [] and not (await hub.worker(expert.worker_id))["pending_wake"]
    clock.now += 1
    await check(hub)
    assert await offers(hub, question) == [(1, 0)]
    assert (await hub.worker(expert.worker_id))["pending_wake"]
    # Unread again: the next delivery to the expert carries it.
    assert [message["id"] for message in (await hub.peer_unread(OP, worker_id=expert.worker_id))["messages"]] == [question]
    assert await waits_of(hub, asker) == [("waiting", None)]
    # Not offered a second time while this delivery is still to come.
    clock.now += DAY
    await check(hub)
    assert await offers(hub, question) == [(1, 0)]


async def test_an_answer_after_the_second_delivery_ends_the_wait_as_usual(hub, clock):
    asker, expert, run = await two_workers(hub)
    question = await ask_and_wait(hub, asker, expert)
    await read(hub, expert)
    await end_turn(hub, expert)
    clock.now += Hub.QUESTION_OFFER_MS
    await check(hub)
    turn = await hub.next_assignment(run["id"])
    assert turn["worker_id"] == expert.worker_id
    woken = Actor(role=Role.WORKER, worker_id=expert.worker_id, attempt_id=turn["id"],
                  fencing_token=turn["fencing_token"])
    assert await read(hub, woken) == [question]
    await command(hub, "talk.send", {"message_id": uuid4().hex, "text": "Module X.", "kind": "answer",
                                     "answers": question}, woken)
    assert await waits_of(hub, asker) == [("eligible", "requirements_satisfied")]
    clock.now += DAY
    await check(hub)
    assert await offers(hub, question) == [(1, 0)]  # Answered: nothing more happens to it.


async def test_a_question_never_answered_is_closed_after_two_more_deliveries(hub, clock):
    asker, expert, run = await two_workers(hub)
    question = await ask_and_wait(hub, asker, expert)
    await read(hub, expert)
    await end_turn(hub, expert)
    for delivered in (1, 2):
        clock.now += Hub.QUESTION_OFFER_MS
        await check(hub)
        assert await offers(hub, question) == [(delivered, 0)]
        turn = await hub.next_assignment(run["id"])
        woken = Actor(role=Role.WORKER, worker_id=expert.worker_id, attempt_id=turn["id"],
                      fencing_token=turn["fencing_token"])
        assert await read(hub, woken) == [question]
        await hub.ordinary_turn_completed(expert.worker_id, turn["id"])
    clock.now += Hub.QUESTION_OFFER_MS
    await check(hub)
    assert await offers(hub, question) == [(2, 1)]
    assert await waits_of(hub, asker) == [("reconsider", "question_unanswered")]
    told = await hub.db.call(lambda c: [row[0] for row in c.execute(
        "SELECT reason FROM notifications WHERE object_id=?", (question,))])
    assert len(told) == 1 and "read it 3 times without answering" in told[0]
    assert not (await hub.worker(expert.worker_id))["pending_wake"]
    clock.now += DAY
    await check(hub)
    assert await offers(hub, question) == [(2, 1)]


async def test_a_question_nobody_waits_on_is_left_alone(hub, clock):
    asker, expert, _ = await two_workers(hub)
    question = await command(hub, "talk.send", {
        "message_id": uuid4().hex, "text": "Which edition?", "recipient_id": expert.worker_id, "kind": "question"}, asker)
    await read(hub, expert)
    await end_turn(hub, expert)
    clock.now += DAY
    await check(hub)
    assert await offers(hub, question["id"]) == []
    assert (await hub.peer_unread(OP, worker_id=expert.worker_id))["messages"] == []
