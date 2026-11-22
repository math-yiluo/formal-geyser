"""The operator places a task in admission: a priority in place of its contract's, and a pin to
the top. Neither revises the task. A task that another task waits on goes before the tasks nobody
waits on."""
from __future__ import annotations

import json
from uuid import uuid4

import pytest

from formal_geyser.coordination.config import initialize
from formal_geyser.coordination.errors import HubError
from formal_geyser.coordination.hub import Hub
from formal_geyser.coordination.models import Actor, Command, ProjectConfig, Role
from formal_geyser.coordination.run_driver import WAKE_COMMANDS
from formal_geyser.coordination.task_browser import task_detail, task_page
from formal_geyser.coordination.wait_graph import LIVE_WAITS_SQL, Awaited, awaited_tasks

OPERATOR, RUNNER = Actor(role=Role.OPERATOR), Actor(role=Role.RUNNER)
CHECKPOINT = {"summary": "Saved progress", "next_action": "Continue from the saved progress", "input_refs": []}
NOBODY_WAITS = {"awaited_by": [], "awaited_count": 0, "awaited_pinned_at": None}


async def command(hub, name, payload=None, actor=OPERATOR):
    return await hub.execute(Command(name=name, payload=payload or {}, key=uuid4().hex), actor)


@pytest.fixture
async def hub(tmp_path):
    initialize(tmp_path, ProjectConfig())
    result = Hub(tmp_path)
    now = [1_000_000]

    def clock():  # Each task is published a second after the one before.
        now[0] += 1000
        return now[0]
    result.clock = clock
    try:
        yield result
    finally:
        await result.close()


async def publish(hub, title, priority=1):
    return await command(hub, "task.publish", {"contract": {
        "title": title, "objective": "Produce the " + title + " result.", "priority": priority}})


async def pool(hub, pinned=None):
    """The titles of the open new tasks, in the order admission takes them."""
    return await hub.db.call(lambda c: [item["title"] for item in hub._open_opportunities(c, pinned=pinned)])


async def working(hub, task, run):
    """A new worker that has claimed `task`, as its actor."""
    worker = await command(hub, "worker.register")
    attempt = await command(hub, "task.claim", {
        "task_id": task["id"], "revision": task["revision"], "worker_id": worker["id"], "run_id": run["id"]})
    return Actor(role=Role.WORKER, worker_id=worker["id"], attempt_id=attempt["id"],
                 fencing_token=attempt["fencing_token"])


async def wait_on(hub, actor, *tasks):
    """The worker pauses its task with a subscription to each of `tasks`, and its turn ends."""
    parked = await command(hub, "task.pause", {
        "reason": "Wait for the results this task builds on.", "checkpoint": CHECKPOINT,
        "predicate": {"subscriptions": [{"task_id": task["id"], "need": "Its published results."} for task in tasks]}},
        actor)
    await command(hub, "runtime.quiescent", {
        "worker_id": actor.worker_id, "snapshot": hub.blobs.snapshot(hub.workspace(actor.worker_id))}, RUNNER)
    return parked


async def numbers(hub, *tasks):
    """The Task numbers of `tasks`."""
    return await hub.db.call(lambda c: [c.execute(
        "SELECT task_number FROM tasks WHERE id=?", (task["id"],)).fetchone()[0] for task in tasks])


async def test_new_tasks_are_taken_by_priority_then_the_earliest_published(hub):
    # Priority comes before the time a task opened: a task of priority 0 does not wait behind
    # every task published before it.
    await publish(hub, "early ordinary")
    urgent = await publish(hub, "late urgent", 0)
    await publish(hub, "later urgent", 0)
    assert await pool(hub) == ["late urgent", "later urgent", "early ordinary"]
    run = await command(hub, "run.start")
    assert (await hub.next_assignment(run["id"]))["task_id"] == urgent["id"]


async def test_the_operator_sets_a_priority_and_pins_tasks_without_revising_them(hub):
    first, second, third = [await publish(hub, title) for title in ("first", "second", "third")]
    assert await command(hub, "task.set_priority", {"task_id": third["id"], "priority": 0}) == {
        "task_id": third["id"], "priority": 0, "contract_priority": 1, "operator_priority": 0, "pinned_at": None,
        **NOBODY_WAITS}
    assert await pool(hub) == ["third", "first", "second"]
    pinned = await command(hub, "task.set_pinned", {"task_id": second["id"], "pinned": True})
    again = await command(hub, "task.set_pinned", {"task_id": second["id"], "pinned": True})
    assert pinned["pinned_at"] is not None and again["pinned_at"] == pinned["pinned_at"]
    await command(hub, "task.set_pinned", {"task_id": first["id"], "pinned": True})
    assert await pool(hub) == ["second", "first", "third"]  # Pinned ones as they were pinned.
    await command(hub, "task.set_pinned", {"task_id": second["id"], "pinned": False})
    await command(hub, "task.set_priority", {"task_id": third["id"], "priority": None})
    assert await pool(hub) == ["first", "second", "third"]
    assert [(await hub.task(task["id"]))["revision"] for task in (first, second, third)] == [1, 1, 1]
    assert [event["kind"] for event in await hub.events(limit=1000) if event["kind"] in {
        "task.priority_set", "task.pinned", "task.unpinned"}] == [
        "task.priority_set", "task.pinned", "task.pinned", "task.pinned", "task.unpinned", "task.priority_set"]
    assert {"task.set_priority", "task.set_pinned"} <= WAKE_COMMANDS  # Admission looks again at once.


async def test_a_pinned_task_goes_before_tasks_of_a_higher_priority(hub):
    await publish(hub, "urgent", 0)
    later = await publish(hub, "later", 3)
    await command(hub, "task.set_pinned", {"task_id": later["id"], "pinned": True})
    run = await command(hub, "run.start")
    assert (await hub.next_assignment(run["id"]))["task_id"] == later["id"]
    # Saved work and reviews are listed with pins first as well.
    assert await hub.db.call(lambda c: [hub._admission_candidates(c, reviews=reviews, pinned=pinned)
                                        for reviews, pinned in ((False, True), (False, False), (True, None))]) == [[], [], []]


async def test_only_the_operator_places_an_unfinished_task(hub):
    task = await publish(hub, "placed")
    for name, payload in (("task.set_priority", {"priority": 4}), ("task.set_priority", {"priority": "0"}),
                          ("task.set_priority", {"priority": True}), ("task.set_priority", {}),
                          ("task.set_pinned", {"pinned": 1}), ("task.set_pinned", {})):
        with pytest.raises(HubError) as error:
            await command(hub, name, {"task_id": task["id"], **payload})
        assert error.value.code == "INVALID_INPUT"
    for name, payload in (("task.set_priority", {"priority": 0}), ("task.set_pinned", {"pinned": True})):
        with pytest.raises(HubError) as error:
            await command(hub, name, {"task_id": task["id"], **payload}, Actor(role=Role.RUNNER))
        assert error.value.status == 403
    await command(hub, "task.retire", {"task_id": task["id"], "revision": 1, "reason": "No longer needed."})
    with pytest.raises(HubError) as error:
        await command(hub, "task.set_pinned", {"task_id": task["id"], "pinned": True})
    assert error.value.code == "TASK_FINISHED"


async def test_the_task_pool_lists_tasks_in_admission_order_with_their_place(hub):
    ordinary, urgent = await publish(hub, "ordinary"), await publish(hub, "urgent", 0)
    page = await task_page(hub, view="pool")
    assert [item["id"] for item in page["items"]] == [urgent["id"], ordinary["id"]]
    await command(hub, "task.set_pinned", {"task_id": ordinary["id"], "pinned": True})
    page = await task_page(hub, view="pool")
    assert [item["id"] for item in page["items"]] == [ordinary["id"], urgent["id"]]
    assert page["items"][0]["admission"]["pinned_at"] is not None
    assert page["items"][1]["admission"] == {
        "priority": 0, "contract_priority": 0, "operator_priority": None, "pinned_at": None, **NOBODY_WAITS}
    assert [item["id"] for item in (await task_page(hub, view="pool", query="urgent"))["items"]] == [urgent["id"]]
    assert (await task_page(hub, view="pool", limit=1, offset=1))["items"][0]["id"] == urgent["id"]
    assert (await task_detail(hub, ordinary["id"]))["admission"]["pinned_at"] is not None


async def test_a_task_another_waits_on_goes_after_pinned_tasks_and_before_tasks_nobody_waits_on(hub):
    run = await command(hub, "run.start")
    await publish(hub, "nobody waits, urgent", 0)
    needed, needed_by_pinned = await publish(hub, "needed", 2), await publish(hub, "needed by a pinned task", 3)
    pinned, pinned_waiting, waiting = [await publish(hub, title) for title in ("pinned", "pinned, waiting", "waiting")]
    await wait_on(hub, await working(hub, waiting, run), needed)
    await wait_on(hub, await working(hub, pinned_waiting, run), needed_by_pinned)
    # Among the tasks one task waits on, the usual order: priority, then the earliest published.
    assert await pool(hub) == ["needed", "needed by a pinned task", "nobody waits, urgent", "pinned"]
    await command(hub, "task.set_pinned", {"task_id": pinned_waiting["id"], "pinned": True})
    await command(hub, "task.set_pinned", {"task_id": pinned["id"], "pinned": True})
    assert await pool(hub) == ["pinned", "needed by a pinned task", "needed", "nobody waits, urgent"]
    # A task that a pinned task waits on is not pinned: it is the first of the others.
    assert await pool(hub, pinned=True) == ["pinned"]
    assert await pool(hub, pinned=False) == ["needed by a pinned task", "needed", "nobody waits, urgent"]
    await command(hub, "task.set_pinned", {"task_id": pinned["id"], "pinned": False})
    assert (await hub.next_assignment(run["id"]))["task_id"] == needed_by_pinned["id"]


async def test_a_task_is_awaited_only_while_a_wait_on_it_is_live(hub):
    run = await command(hub, "run.start")
    await publish(hub, "nobody waits, urgent", 0)
    needed, waiting = await publish(hub, "needed"), await publish(hub, "waiting")
    actor = await working(hub, waiting, run)
    parked = await wait_on(hub, actor, needed)
    assert await pool(hub) == ["needed", "nobody waits, urgent"]
    # The wait has ended and its worker is not back yet: it has not said what it does next.
    assert await hub.db.call(lambda c: hub._end_subscription_wait(c, parked["continuation_id"], needed["id"]),
                             write=True)
    assert await pool(hub) == ["needed", "nobody waits, urgent"]
    await command(hub, "continuation.resume", {"continuation_id": parked["continuation_id"], "run_id": run["id"]},
                  RUNNER)
    assert await pool(hub) == ["nobody waits, urgent", "needed"]
    assert (await task_detail(hub, needed["id"]))["admission"]["awaited_count"] == 0
    assert await hub.db.call(awaited_tasks) == {}


async def test_the_task_more_tasks_wait_on_goes_first_counting_those_that_wait_through_other_waits(hub):
    run = await command(hub, "run.start")
    single, base = await publish(hub, "one task waits on it", 0), await publish(hub, "a chain waits on it", 3)
    first, second, other = [await publish(hub, title) for title in ("first", "second", "other")]
    await wait_on(hub, await working(hub, second, run), base)
    await wait_on(hub, await working(hub, first, run), second)  # First waits on second, which waits on base.
    await wait_on(hub, await working(hub, other, run), single)
    assert await pool(hub) == ["a chain waits on it", "one task waits on it"]
    awaited = await hub.db.call(awaited_tasks)
    assert set(awaited) == {base["id"], second["id"], single["id"]}
    # The nearest first: the task that subscribes to it, then the task waiting on that one.
    assert awaited[base["id"]] == Awaited((second["id"], first["id"]), tuple(await numbers(hub, second, first)), None)
    assert awaited[single["id"]].by == (other["id"],)

    # A pin reaches the task its task waits on through another wait, by the earliest such pin.
    async def pin(task, pinned=True):
        return (await command(hub, "task.set_pinned", {"task_id": task["id"], "pinned": pinned}))["pinned_at"]
    earliest = await pin(second)
    await pin(other)
    await pin(first)
    assert (await hub.db.call(awaited_tasks))[base["id"]].pinned_at == earliest
    assert await pool(hub) == ["a chain waits on it", "one task waits on it"]
    await pin(second, False)
    assert await pool(hub) == ["one task waits on it", "a chain waits on it"]
    assert await pool(hub, pinned=True) == []


async def test_a_wait_on_several_tasks_puts_each_of_them_before_tasks_nobody_waits_on(hub):
    run = await command(hub, "run.start")
    await publish(hub, "nobody waits, urgent", 0)
    one, two, waiting = await publish(hub, "one", 2), await publish(hub, "two"), await publish(hub, "waiting")
    await wait_on(hub, await working(hub, waiting, run), one, two)
    assert await pool(hub) == ["two", "one", "nobody waits, urgent"]
    assert (await hub.next_assignment(run["id"]))["task_id"] == two["id"]


async def test_a_cycle_of_waits_or_an_unreadable_wait_does_not_stop_admission(hub):
    run = await command(hub, "run.start")
    await publish(hub, "nobody waits, urgent", 0)
    needed, first, second = [await publish(hub, title) for title in ("needed", "first", "second")]
    await wait_on(hub, await working(hub, second, run), needed)
    await wait_on(hub, await working(hub, first, run), second)

    async def rewrite(task, predicate_json):
        await hub.db.call(lambda c: c.execute("UPDATE continuations SET predicate_json=? WHERE task_id=?",
                                              (predicate_json, task["id"])), write=True)
    # A subscription that closes a cycle is refused when it is made; a ledger may still hold one.
    await rewrite(second, json.dumps({"subscriptions": [
        {"task_id": needed["id"], "need": "Its results."}, {"task_id": first["id"], "need": "Its results."}]}))
    awaited = await hub.db.call(awaited_tasks)
    assert awaited[needed["id"]].by == (second["id"], first["id"])
    assert awaited[first["id"]].by == (second["id"],) and awaited[second["id"]].by == (first["id"],)
    assert await pool(hub) == ["needed", "nobody waits, urgent"]
    # A wait that cannot be read names no task.
    for unreadable in ("{", "[]", '{"subscriptions": "all"}', '{"subscriptions": ["needed", {"task_id": 7}]}'):
        await rewrite(second, unreadable)
        assert set(await hub.db.call(awaited_tasks)) == {second["id"]}
        assert await pool(hub) == ["nobody waits, urgent", "needed"]


async def test_who_waits_is_read_once_in_a_pass_and_only_when_it_can_decide_an_order(hub):
    run = await command(hub, "run.start")
    plain, needed, waiting = [await publish(hub, title) for title in ("nobody waits", "needed", "waiting")]
    await wait_on(hub, await working(hub, waiting, run), needed)
    for title in ("pinned", "pinned later"):
        await command(hub, "task.set_pinned", {"task_id": (await publish(hub, title))["id"], "pinned": True})

    async def reads(pinned=None):
        def traced(c):
            statements: list[str] = []
            c.set_trace_callback(statements.append)
            try:
                hub._open_opportunities(c, pinned=pinned)
            finally:
                c.set_trace_callback(None)
            return statements.count(LIVE_WAITS_SQL)
        return await hub.db.call(traced)
    assert [await reads(), await reads(False), await reads(True)] == [1, 1, 0]  # Pinned tasks go by their pins.
    await command(hub, "task.retire", {"task_id": plain["id"], "revision": 1, "reason": "No longer needed."})
    assert await pool(hub, pinned=False) == ["needed"] and await reads(False) == 0  # One opening has no order.


async def test_the_task_pool_and_a_task_say_which_tasks_wait_on_it(hub):
    run = await command(hub, "run.start")
    urgent, needed, waiting = await publish(hub, "urgent", 0), await publish(hub, "needed"), await publish(hub, "waiting")
    await wait_on(hub, await working(hub, waiting, run), needed)
    page = await task_page(hub, view="pool")
    assert [item["id"] for item in page["items"]] == [needed["id"], urgent["id"]]
    awaited = {"awaited_by": await numbers(hub, waiting), "awaited_count": 1, "awaited_pinned_at": None}
    assert page["items"][0]["admission"] == {
        "priority": 1, "contract_priority": 1, "operator_priority": None, "pinned_at": None, **awaited}
    assert page["items"][1]["admission"]["awaited_count"] == 0
    assert (await task_detail(hub, needed["id"]))["admission"] == {
        "task_id": needed["id"], **page["items"][0]["admission"]}
    pinned = await command(hub, "task.set_pinned", {"task_id": waiting["id"], "pinned": True})
    assert (await task_detail(hub, needed["id"]))["admission"]["awaited_pinned_at"] == pinned["pinned_at"]
    listed = {item["id"]: item for item in (await task_page(hub, view="all"))["items"]}
    assert listed[needed["id"]]["admission"]["awaited_pinned_at"] == pinned["pinned_at"]
    assert listed[waiting["id"]]["admission"]["awaited_count"] == 0


async def test_a_task_that_an_open_tasks_contract_requires_goes_before_tasks_nobody_waits_on(hub):
    await publish(hub, "nobody waits, urgent", 0)
    needed = await publish(hub, "needed", 2)
    requiring = await command(hub, "task.publish", {"contract": {
        "title": "requiring", "objective": "Produce the requiring result.",
        "requirements": [{"key": "base", "task_id": needed["id"], "task_revision": needed["revision"]}]}})
    assert await pool(hub) == ["needed", "nobody waits, urgent"]  # Nobody can take the requiring task yet.
    assert await hub.db.call(awaited_tasks) == {
        needed["id"]: Awaited((requiring["id"],), tuple(await numbers(hub, requiring)), None)}
    assert (await task_detail(hub, needed["id"]))["admission"]["awaited_count"] == 1
    pinned = await command(hub, "task.set_pinned", {"task_id": requiring["id"], "pinned": True})
    assert (await hub.db.call(awaited_tasks))[needed["id"]].pinned_at == pinned["pinned_at"]
    # The requirement counts while both tasks are open.
    await command(hub, "task.retire", {"task_id": requiring["id"], "revision": requiring["revision"],
                                       "reason": "No longer needed."})
    assert await hub.db.call(awaited_tasks) == {}
    assert await pool(hub) == ["nobody waits, urgent", "needed"]
