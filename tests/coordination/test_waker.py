"""The waker: after an integration publishes from a subscribed task, it judges each subscribed
wait, and a wake ends the wait."""
from __future__ import annotations

import asyncio
import json

import pytest

from formal_geyser.coordination import waker as waker_module
from formal_geyser.coordination.errors import HubError
from formal_geyser.coordination.runtime import ScriptedHarness, ScriptedTurn, WorkerRunner
from formal_geyser.coordination.runtime import helpers as decision_helpers
from formal_geyser.coordination.runtime.helpers import decision_failed
from formal_geyser.coordination.waker import (
    WAKE_ASKED_AGAIN,
    WAKE_ATTEMPTS,
    WAKE_GAVE_UP,
    WAKE_RETRY_REASON,
    wake_parts,
)

from .publication_helpers import new_hub
from .test_hub import accept, checkpoint, claim, command, publish, start, submit, worker

NEED = "The provider's exact result record."


@pytest.fixture
async def hub(tmp_path):
    result = await new_hub(tmp_path)
    try:
        yield result
    finally:
        await result.close()


def answering(*answers):
    """A harness factory whose decisions answer `answers` in turn, and the models it was opened with."""
    pending, opened = list(answers), []

    class Answering(ScriptedHarness):
        async def open(self, **options):
            opened.append(options)
            return await super().open(**options)

    def factory():
        answer = pending.pop(0)
        return Answering([ScriptedTurn([], visible_output=answer if isinstance(answer, str) else json.dumps(answer))])
    return factory, opened


async def subscribed_publication(hub):
    """A worker waiting on a provider task that has just published its result; the run, the
    wait and the result."""
    provider, waiting = await publish(hub, "Provider"), await publish(hub, "Waiting work")
    run = await start(hub)
    _, author = await claim(hub, provider, await worker(hub), run)
    _, waiter = await claim(hub, waiting, await worker(hub), run)
    parked = await command(hub, "task.pause", {"reason": "Wait for the provider.", "checkpoint": checkpoint(),
                                               "predicate": {"subscriptions": [{"task_id": provider["id"], "need": NEED}]}},
                           waiter)
    result = await submit(hub, author, result="ready")
    await accept(hub, result["artifact_id"])  # Reviewed and published in an Integrator batch.
    return run, provider, parked, result


async def wake_intents(hub):
    return await hub.db.call(lambda c: [hub._helper(c, row["id"]) for row in c.execute(
        "SELECT id FROM helper_intents WHERE kind='wake' ORDER BY created_at,rowid")])


async def test_a_publication_asks_the_waker_about_the_waits_subscribed_to_its_task(hub):
    run, provider, parked, result = await subscribed_publication(hub)
    [intent] = await wake_intents(hub)
    assert intent["state"] == "prepared" and intent["source_task_id"] is None
    assert intent["candidates"]["attempt"] == 1
    assert intent["candidates"]["pairs"] == [{"continuation_id": parked["continuation_id"], "task_id": provider["id"]}]
    assert (await hub.worker(intent["source_worker_id"]))["display_name"] == "Waker"
    packet = await hub.wake_packet(intent)
    [task] = packet["tasks"]
    [pair] = packet["pairs"]
    assert pair.pop("waiting_since") and pair == {"pair": "pair_1", "need": NEED, "task": "task_1"}
    [published] = task.pop("published")
    assert task == {"task": "task_1", "title": "Provider"}
    # Only what the model reads: no artifact id, no title repeated.
    assert set(published) <= {"kind", "declaration", "statement_declaration", "entry_module", "published_at"}
    assert published["kind"] and published["published_at"]
    # Until a waker model is chosen, its decisions wait.
    assert await hub.due_wake_intents(run["id"]) == []
    await command(hub, "runtime.set_waker_model", {"model": "gpt-6.1-terra", "effort": "medium"})
    assert [item["id"] for item in await hub.due_wake_intents(run["id"])] == [intent["id"]]


async def test_a_wake_ends_the_wait_and_says_only_that_the_task_changed(hub):
    run, provider, parked, _ = await subscribed_publication(hub)
    await command(hub, "runtime.set_waker_model", {"model": "gpt-6.1-terra", "effort": "medium"})
    with pytest.raises(HubError):
        await command(hub, "runtime.set_waker_model", {"model": "gpt-6.1-terra", "effort": "most"})
    assert (await command(hub, "runtime.set_waker_model", {"model": "gpt-6.1-terra", "effort": "ultra"}))["effort"] == "ultra"
    await command(hub, "runtime.set_waker_model", {"model": "gpt-6.1-terra", "effort": "medium"})
    [intent] = await hub.due_wake_intents(run["id"])
    factory, opened = answering({"pair_1": True})
    runner = WorkerRunner(hub, factory)
    models = []
    original = runner._new_harness

    async def new_harness(backend="codex", **options):
        models.append(options)
        return await original(backend, **options)
    runner._new_harness = new_harness
    result = await runner.run_helper(intent)
    assert result["directive"] == "wake_decided"
    assert result["result"] == {"outcome": "decided", "woken": [parked["continuation_id"]]}
    assert models == [{"model": "gpt-6.1-terra", "effort": "medium", "decision": True}]
    assert opened[0]["tools"] == [] and opened[0]["read_only"] is True
    [wait] = [item for item in await hub.list_continuations() if item["id"] == parked["continuation_id"]]
    assert (wait["state"], wait["wake_reason"]) == ("reconsider", "subscribed_task_changed")
    notices = [event for event in await hub.events(limit=1000) if event["kind"] == "attention.required"
               and event["payload"] == {"reason": "subscribed_task_changed"}]
    assert [event["object_id"] for event in notices] == [provider["id"]]
    assert await hub.due_wake_intents(run["id"]) == []


async def test_a_pair_answered_false_keeps_waiting(hub):
    run, _, parked, _ = await subscribed_publication(hub)
    await command(hub, "runtime.set_waker_model", {"model": "gpt-6.1-terra", "effort": "medium"})
    [intent] = await hub.due_wake_intents(run["id"])
    result = await WorkerRunner(hub, answering({"pair_1": False})[0]).run_helper(intent)
    assert result["result"] == {"outcome": "decided", "woken": []}
    [wait] = [item for item in await hub.list_continuations() if item["id"] == parked["continuation_id"]]
    assert wait["state"] == "waiting"


async def test_a_wait_that_ended_meanwhile_is_not_judged(hub):
    run, provider, parked, _ = await subscribed_publication(hub)
    await command(hub, "runtime.set_waker_model", {"model": "gpt-6.1-terra", "effort": "medium"})
    [intent] = await hub.due_wake_intents(run["id"])
    await command(hub, "task.retire", {"task_id": provider["id"], "revision": provider["revision"]})

    def no_model():
        raise AssertionError("No wait is left to judge")
    result = await WorkerRunner(hub, no_model).run_helper(intent)
    assert result["result"] == {"outcome": "decided", "woken": []}


async def test_answers_outside_the_schema_ask_again_then_wait_for_the_operator(hub):
    run, _, parked, _ = await subscribed_publication(hub)
    await command(hub, "runtime.set_waker_model", {"model": "gpt-6.1-terra", "effort": "medium"})
    answers = ["not JSON", {"pair_1": "yes"}, {"pair_2": True}, {}, {"pair_1": True, "reason": "ready"}]
    assert len(answers) == WAKE_ATTEMPTS
    factory, _ = answering(*answers)
    for attempt in range(1, WAKE_ATTEMPTS + 1):
        [intent] = await hub.due_wake_intents(run["id"])
        assert intent["candidates"]["attempt"] == attempt
        await WorkerRunner(hub, factory).run_helper(intent)
    assert await hub.due_wake_intents(run["id"]) == []
    intents = await wake_intents(hub)
    assert [item["state"] for item in intents] == ["completed"] * (WAKE_ATTEMPTS - 1) + ["uncertain"]
    assert f"{WAKE_ATTEMPTS} times" in intents[-1]["reason"]
    [wait] = [item for item in await hub.list_continuations() if item["id"] == parked["continuation_id"]]
    assert wait["state"] == "waiting"


async def stopped_by_a_restart(hub, run):
    """The wake decision as a restart leaves it: running when its process stopped, without an
    answer, and its process quiet for longer than recovery waits."""
    [intent] = await hub.due_wake_intents(run["id"])

    def stop(c):
        c.execute("UPDATE helper_intents SET state='uncertain' WHERE id=?", (intent["id"],))
        hub._event(c, "helper.execution_closed", intent["id"], {"process_quiet": True})
        c.execute("UPDATE events SET created_at=created_at-60000 WHERE kind='helper.execution_closed' AND object_id=?",
                  (intent["id"],))
    await hub.db.call(stop, write=True)
    return intent


async def recover(hub, run):
    await hub.db.call(lambda c: hub._retry_quiet_helpers(c, run["id"], None), write=True)


async def test_a_wake_decision_a_restart_stopped_is_asked_again_once(hub):
    run, _, parked, _ = await subscribed_publication(hub)
    await command(hub, "runtime.set_waker_model", {"model": "gpt-6.1-terra", "effort": "medium"})
    stopped = await stopped_by_a_restart(hub, run)
    await recover(hub, run)
    old, new = await wake_intents(hub)
    assert (old["state"], old["reason"], new["state"]) == ("cancelled", WAKE_ASKED_AGAIN, "prepared")
    # The same attempt, about the same waits: a restart is no failure of the waker.
    assert new["candidates"] == stopped["candidates"]
    asked = [event for event in await hub.events(limit=1000) if event["kind"] == "wake.asked_again"]
    assert [(event["object_id"], event["payload"]) for event in asked] == [(old["id"], {"next_helper_id": new["id"]})]
    await recover(hub, run)  # Recovery runs again: nothing is asked twice.
    assert len(await wake_intents(hub)) == 2
    [due] = await hub.due_wake_intents(run["id"])
    result = await WorkerRunner(hub, answering({"pair_1": True})[0]).run_helper(due)
    assert result["result"] == {"outcome": "decided", "woken": [parked["continuation_id"]]}


async def test_a_wake_decision_cancelled_before_it_was_asked_again_is_asked_once(hub):
    run, _, parked, _ = await subscribed_publication(hub)
    await command(hub, "runtime.set_waker_model", {"model": "gpt-6.1-terra", "effort": "medium"})
    [first] = await hub.due_wake_intents(run["id"])
    # Cancelled for a retry before it was asked again.
    await hub.db.call(lambda c: c.execute("UPDATE helper_intents SET state='cancelled',reason=? WHERE id=?",
                                          (WAKE_RETRY_REASON, first["id"])), write=True)
    await recover(hub, run)
    old, new = await wake_intents(hub)
    assert old["reason"] == WAKE_ASKED_AGAIN and new["state"] == "prepared"
    assert new["candidates"]["pairs"] == [{"continuation_id": parked["continuation_id"], "task_id": first["candidates"]["pairs"][0]["task_id"]}]
    # One whose waits all ended meanwhile asks nothing, and is not looked at again.
    await hub.db.call(lambda c: c.execute(
        "UPDATE helper_intents SET state='cancelled',reason=?,candidates_json=? WHERE id=?",
        (WAKE_RETRY_REASON, json.dumps({"origin": None, "attempt": 1, "pairs": [
            {"continuation_id": "gone", "task_id": "gone"}]}), new["id"])), write=True)
    await recover(hub, run)
    assert [(item["state"], item["reason"]) for item in await wake_intents(hub)] == [
        ("cancelled", WAKE_ASKED_AGAIN), ("cancelled", WAKE_ASKED_AGAIN)]


async def two_waits_on_one_publication(hub):
    """Two workers waiting on one provider task that has just published; the run, both waits."""
    provider = await publish(hub, "Provider")
    waiting = [await publish(hub, "First waiting work"), await publish(hub, "Second waiting work")]
    run = await start(hub)
    _, author = await claim(hub, provider, await worker(hub), run)
    parked = []
    for task in waiting:
        _, waiter = await claim(hub, task, await worker(hub), run)
        parked.append(await command(hub, "task.pause", {
            "reason": "Wait for the provider.", "checkpoint": checkpoint(),
            "predicate": {"subscriptions": [{"task_id": provider["id"], "need": NEED}]}}, waiter))
    result = await submit(hub, author, result="ready")
    await accept(hub, result["artifact_id"])
    return run, parked


async def test_waits_on_one_task_share_its_listing(hub):
    _, parked = await two_waits_on_one_publication(hub)
    [intent] = await wake_intents(hub)
    packet = await hub.wake_packet(intent)
    [task] = packet["tasks"]
    assert task["task"] == "task_1" and len(task["published"]) == 1
    assert [(pair["pair"], pair["task"]) for pair in packet["pairs"]] == [("pair_1", "task_1"), ("pair_2", "task_1")]


def counting_reads(hub, monkeypatch):
    """Count what a wake packet reads: records, whole artifacts, coordination calls."""
    records, artifacts, calls = [], [], []
    record_body, artifact, call = hub._record_body, hub._artifact, hub.db.call

    def counted_body(c, record, **options):
        records.append(record["id"])
        return record_body(c, record, **options)

    def counted_artifact(c, key):
        artifacts.append(key)
        return artifact(c, key)

    async def counted_call(function, *args, **options):
        calls.append(function)
        return await call(function, *args, **options)
    monkeypatch.setattr(hub, "_record_body", counted_body)
    monkeypatch.setattr(hub, "_artifact", counted_artifact)
    monkeypatch.setattr(hub.db, "call", counted_call)
    return records, artifacts, calls


async def test_the_listing_reads_each_record_once_and_takes_no_coordination_call(hub, monkeypatch):
    """The decision's input takes the record of each publication it lists, once for all the
    waits, on a read connection: no publication is fetched as a whole artifact in a
    coordination call of its own."""
    _, parked = await two_waits_on_one_publication(hub)
    [intent] = await wake_intents(hub)
    records, artifacts, calls = counting_reads(hub, monkeypatch)
    packet = await hub.wake_packet(intent)
    [task] = packet["tasks"]
    assert len(task["published"]) == 1 and len(packet["pairs"]) == 2
    assert len(records) == 1 and artifacts == [] and calls == []


async def test_a_long_listing_is_read_in_parts_and_keeps_its_order(hub, monkeypatch):
    providers = [await publish(hub, "First provider"), await publish(hub, "Second provider")]
    waiting = await publish(hub, "Waiting work")
    run = await start(hub)
    authors = [(await claim(hub, provider, await worker(hub), run))[1] for provider in providers]
    _, waiter = await claim(hub, waiting, await worker(hub), run)
    parked = await command(hub, "task.pause", {
        "reason": "Wait for both providers.", "checkpoint": checkpoint(),
        "predicate": {"subscriptions": [{"task_id": provider["id"], "need": NEED} for provider in providers]}}, waiter)
    results = [await submit(hub, authors[0], result="ready"),
               await submit(hub, authors[1], result="ready too", declaration="Langlands.Test.secondResult")]
    for result in results:
        await accept(hub, result["artifact_id"])
    # One decision about both subscriptions of the wait, as a batch that published from both asks.
    intent = {"candidates": {"pairs": [{"continuation_id": parked["continuation_id"], "task_id": provider["id"]}
                                       for provider in providers]}}
    monkeypatch.setattr(waker_module, "WAKE_RECORDS_PER_READ", 1)
    records, artifacts, calls = counting_reads(hub, monkeypatch)
    packet = await hub.wake_packet(intent)
    assert [task["title"] for task in packet["tasks"]] == ["First provider", "Second provider"]
    assert [[item.get("declaration") for item in task["published"]] for task in packet["tasks"]] == [
        [None], ["Langlands.Test.secondResult"]]
    assert records == [result["artifact_id"] for result in results] and artifacts == [] and calls == []


def test_wake_parts_keep_a_task_with_its_pairs_and_split_only_when_too_long():
    packet = {"instruction": "Decide.", "tasks": [{"task": "task_1", "published": ["a" * 100]},
                                                  {"task": "task_2", "published": ["b" * 100]}],
              "pairs": [{"pair": "pair_1", "task": "task_1"}, {"pair": "pair_2", "task": "task_2"},
                        {"pair": "pair_3", "task": "task_1"}]}

    def size(tasks, pairs):
        return len(json.dumps({**packet, "tasks": tasks, "pairs": pairs}))
    assert wake_parts(packet, 10_000, json.dumps) == [["pair_1", "pair_2", "pair_3"]]
    # A task's pairs go together, and only their task goes with them.
    task_1 = size(packet["tasks"][:1], [packet["pairs"][0], packet["pairs"][2]])
    assert wake_parts(packet, task_1, json.dumps) == [["pair_1", "pair_3"], ["pair_2"]]
    # A task whose pairs are too long together is split pair by pair.
    one_pair = size(packet["tasks"][:1], packet["pairs"][:1])
    assert wake_parts(packet, one_pair, json.dumps) == [["pair_1"], ["pair_3"], ["pair_2"]]
    # A pair too long by itself is a part of its own.
    assert wake_parts(packet, 1, json.dumps) == [["pair_1"], ["pair_3"], ["pair_2"]]


async def test_a_decision_too_long_for_one_call_becomes_one_for_each_part(hub, monkeypatch):
    run, parked = await two_waits_on_one_publication(hub)
    await command(hub, "runtime.set_waker_model", {"model": "gpt-6.1-terra", "effort": "medium"})
    monkeypatch.setattr(decision_helpers, "WAKE_INPUT_CHARS", 1)
    [intent] = await hub.due_wake_intents(run["id"])

    def no_model():
        raise AssertionError("A split asks no model")
    result = await WorkerRunner(hub, no_model).run_helper(intent)
    assert result["directive"] == "wake_split"
    old, *new = await wake_intents(hub)
    assert (old["id"], old["state"]) == (intent["id"], "completed")
    assert old["result"] == {"outcome": "split", "next_helper_ids": [item["id"] for item in new]}
    # The same attempt about the same waits, one part each.
    assert [item["candidates"] for item in new] == [
        {**intent["candidates"], "pairs": [pair]} for pair in intent["candidates"]["pairs"]]
    # A part of one pair is asked as it is, however long.
    factory, _ = answering({"pair_1": True}, {"pair_1": True})
    for due in await hub.due_wake_intents(run["id"]):
        assert (await WorkerRunner(hub, factory).run_helper(due))["directive"] == "wake_decided"
    states = {item["id"]: item["state"] for item in await hub.list_continuations()}
    assert [states[wait["continuation_id"]] for wait in parked] == ["reconsider", "reconsider"]


class Refusing(ScriptedHarness):
    async def run_turn(self, prompt, **_):
        raise RuntimeError("Input exceeds the maximum length of 1048576 characters.")


async def test_a_refused_input_is_the_decisions_own_failure(hub):
    run, *_ = await subscribed_publication(hub)
    await command(hub, "runtime.set_waker_model", {"model": "gpt-6.1-terra", "effort": "medium"})
    [intent] = await hub.due_wake_intents(run["id"])
    with pytest.raises(RuntimeError):
        await WorkerRunner(hub, Refusing).run_helper(intent)
    failed = [event for event in await hub.events(limit=1000)
              if event["kind"] == "helper.failed" and event["object_id"] == intent["id"]]
    assert ["Input exceeds" in event["payload"]["error"] for event in failed] == [True]
    # Run control, a cancellation or a shutdown stops a decision; that is no failure.
    assert not decision_failed(HubError("RUN_PAUSED", "Project control superseded the helper"))
    assert not decision_failed(asyncio.CancelledError())
    assert decision_failed(HubError("HELPER_RECONCILIATION_REQUIRED", "Helper did not complete cleanly"))


async def failed_by_itself(hub, run):
    """The due wake decision as its own failure leaves it, its process quiet for longer than
    recovery waits."""
    [intent] = await hub.due_wake_intents(run["id"])
    await hub.helper_uncertain(intent["id"], "RpcRemoteError: Input exceeds the maximum length.", failed=True)

    def close(c):
        hub._event(c, "helper.execution_closed", intent["id"], {"process_quiet": True})
        c.execute("UPDATE events SET created_at=created_at-60000 WHERE kind='helper.execution_closed' AND object_id=?",
                  (intent["id"],))
    await hub.db.call(close, write=True)
    return intent


async def test_a_decision_that_fails_by_itself_is_the_next_attempt_until_the_last(hub):
    run, _, parked, _ = await subscribed_publication(hub)
    await command(hub, "runtime.set_waker_model", {"model": "gpt-6.1-terra", "effort": "medium"})
    for attempt in range(1, WAKE_ATTEMPTS + 1):
        failed = await failed_by_itself(hub, run)
        assert failed["candidates"]["attempt"] == attempt
        await recover(hub, run)
    assert await hub.due_wake_intents(run["id"]) == []
    intents = await wake_intents(hub)
    assert [(item["state"], item["reason"]) for item in intents] == (
        [("cancelled", WAKE_ASKED_AGAIN)] * (WAKE_ATTEMPTS - 1) + [("cancelled", WAKE_GAVE_UP)])
    held = [event for event in await hub.events(limit=1000) if event["kind"] == "wake.held"]
    assert [(event["object_id"], event["payload"]) for event in held] == [
        (intents[-1]["id"], {"failure": "failed", "attempts": WAKE_ATTEMPTS})]
    await recover(hub, run)  # Nothing is asked again.
    assert len(await wake_intents(hub)) == WAKE_ATTEMPTS
    [wait] = [item for item in await hub.list_continuations() if item["id"] == parked["continuation_id"]]
    assert wait["state"] == "waiting"
