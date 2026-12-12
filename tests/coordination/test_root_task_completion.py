"""Task 0 completes as any task does: the instance goes on, and only the operator stops a run.

Its completion pauses no run, ends no operator control, drains no other task and cancels no
prepared decision.
"""
from __future__ import annotations

import pytest

from formal_geyser.coordination.errors import HubError
from tests.coordination.lifecycle_helpers import assignment_decision, finish_ordinary, start_helper
from tests.coordination.publication_helpers import file_payload, new_hub
from tests.coordination.test_lifecycle_repairs import (
    accept_candidate,
    claim,
    command,
    publish,
    quiet,
    worker,
)


@pytest.fixture
async def case(tmp_path_factory):
    hub = await new_hub(tmp_path_factory.mktemp("root"))
    root = await publish(hub, "Synthetic root")
    run = await command(hub, "run.start")
    author = await hub.next_assignment(run["id"])
    assert author["task_id"] == root["id"]
    yield hub, root, run, author
    await hub.close()


async def accepted(hub, attempt, run):
    """A candidate of the attempt's task, accepted in review and published by the Integrator."""
    candidate = await command(hub, "artifact.stage", file_payload(
        hub, attempt, data={"synthetic": "independently reviewed file fixture"}), worker(attempt))
    await accept_candidate(hub, candidate, run)
    return candidate["artifact_id"]


async def complete(hub, task, attempt, run):
    """Declare, finalize and close the task with an accepted, published result of its own."""
    artifact_id = await accepted(hub, attempt, run)
    await finish_ordinary(hub, task["id"], worker(attempt), artifact_ids=[artifact_id])
    await quiet(hub, attempt)
    assert (await hub.task(task["id"]))["state"] == "done"
    return artifact_id


async def project(hub):
    return await hub.db.call(lambda c: dict(c.execute("SELECT * FROM project_lifecycle").fetchone()))


async def stop_requests(hub):
    return await hub.db.call(lambda c: {row[0]: row[1] for row in c.execute(
        "SELECT attempt_id,reason FROM attempt_stop_requests")})


async def test_completing_task_0_drains_only_task_0(case):
    hub, root, run, author = case
    other_task = await publish(hub, "Unfinished work beside the root")
    other = await claim(hub, other_task, run)
    path = hub.workspace(other["worker_id"]) / "progress.txt"
    path.write_text("Work under way", encoding="utf-8")
    await complete(hub, root, author, run)
    # The project and its run go on; only Task 0's own turn was asked to stop.
    assert (await project(hub))["state"] == "running" and (await project(hub))["shutdown_reason"] is None
    assert (await hub.run(run["id"]))["state"] == "running"
    assert (await hub.run(run["id"]))["stop_reason"] is None
    requests = await stop_requests(hub)
    assert requests.get(author["id"]) == "task_completion" and other["id"] not in requests
    current = await hub.worker(other["worker_id"])
    assert current["active_attempt"] == other["id"] and current["state"] != "draining"
    assert path.read_text(encoding="utf-8") == "Work under way"
    # Task 0's worker is idle, as after any completion, and the other task stays open.
    finished = await hub.worker(author["worker_id"])
    assert finished["work_intention"] == "idle" and finished["current_task_id"] is None
    assert (await hub.task(other_task["id"]))["state"] not in {"done", "retired"}
    drained = await hub.db.call(lambda c: [row[0] for row in c.execute(
        "SELECT payload_json FROM events WHERE kind='task.drain_requested'")])
    assert not any("project_shutdown" in payload for payload in drained)


async def test_after_task_0_work_is_published_admitted_reviewed_and_integrated(case):
    hub, root, run, author = case
    other_task = await publish(hub, "Go on after the root")
    other = await claim(hub, other_task, run)
    await complete(hub, root, author, run)
    # A worker of another task publishes a task, and the open task is given a worker: the idle
    # executor of Task 0 is offered in an assignment decision, which claims it.
    published = await command(hub, "task.publish", {"contract": {
        "title": "Published after the root", "objective": "Retain the verified result."}}, worker(other))
    intent = await assignment_decision(hub, run["id"])
    assert intent["source_task_id"] == published["id"]
    assert [item["worker_id"] for item in intent["candidates"]["workers"]] == [author["worker_id"]]
    assigned = await hub.complete_assignment(intent["id"], intent["candidates"]["workers"][0]["name"])
    assert assigned["outcome"] == "idle_worker" and assigned["assignment"]["task_id"] == published["id"]
    # Candidates are still reviewed and integrated, and tasks still complete.
    artifact_id = await accepted(hub, other, run)
    assert (await hub.artifact(artifact_id))["status"] == "accepted"
    published_rows = await hub.db.call(lambda c: c.execute(
        "SELECT count(*) FROM integration_batches WHERE state='published'").fetchone()[0])
    assert published_rows >= 2  # Task 0's result and this one.
    await finish_ordinary(hub, other_task["id"], worker(other), artifact_ids=[artifact_id])
    await quiet(hub, other)
    assert (await hub.task(other_task["id"]))["state"] == "done"
    assert (await hub.run(run["id"]))["state"] == "running" and (await project(hub))["state"] == "running"


async def test_decisions_and_operator_controls_survive_task_0_completion(case):
    hub, root, run, author = case
    paused_task = await publish(hub, "Paused person's task")
    paused = await claim(hub, paused_task, run)
    await command(hub, "worker.pause_after_turn", {"worker_id": paused["worker_id"], "run_id": run["id"]})
    await command(hub, "group.pause_after_turn", {"group": "claude", "run_id": run["id"]})
    # An open task and an idle worker: the task waits for a prepared assignment decision.
    waiting = await publish(hub, "Waits for its decision")
    idle = await command(hub, "worker.register")
    helper = await assignment_decision(hub, run["id"])
    assert helper["source_task_id"] == waiting["id"]
    assert [item["worker_id"] for item in helper["candidates"]["workers"]] == [idle["id"]]
    await complete(hub, root, author, run)
    # The decision was not cancelled, and the operator's controls still apply.
    kept = await hub.db.call(lambda c: hub._helper(c, helper["id"]))
    assert kept["state"] == "prepared" and kept["reason"] is None
    view = await hub.run(run["id"], worker_id=paused["worker_id"])
    assert view["pause_mode"] == "after_turn" and view["stop_reason"] == "operator_pause"
    assert (await hub.run(run["id"]))["groups"]["claude"]["control"] == "paused"
    await start_helper(hub, helper["id"], "decision-after-the-root")
    decided = await hub.complete_assignment(helper["id"], None)
    assert decided["outcome"] == "new_worker" and decided["assignment"]["task_id"] == waiting["id"]
    # Only the operator stops the run.
    await command(hub, "run.stop", {"run_id": run["id"]})
    assert (await hub.run(run["id"]))["state"] == "stopped"
    assert (await project(hub))["state"] == "running"


async def test_a_project_an_older_version_stopped_after_task_0_waits_for_the_operator(case):
    """A project an earlier version stopped when its Task 0 completed keeps that state; the
    operator starts a new run, which restores what the shutdown kept, as before."""
    hub, root, run, author = case
    await hub.ordinary_turn_completed(author["worker_id"], author["id"])
    await hub.db.call(lambda c: (
        c.execute("UPDATE project_lifecycle SET state='stopped',shutdown_reason='task_0_complete' WHERE id=1"),
        c.execute("UPDATE runs SET state='stopped' WHERE id=?", (run["id"],))), write=True)
    assert await hub.next_assignment(run["id"]) is None
    with pytest.raises(HubError) as stopped:
        await command(hub, "worker.resume", {"worker_id": author["worker_id"], "run_id": run["id"]})
    assert stopped.value.code == "INVALID_RUN_TRANSITION"
    new_run = await command(hub, "run.start")
    assert (await project(hub))["state"] == "running"
    resumed = await hub.next_assignment(new_run["id"])
    assert resumed["worker_id"] == author["worker_id"] and resumed["task_id"] == root["id"]


async def test_the_worker_guides_and_tools_no_longer_say_task_0_stops_the_work():
    from formal_geyser.coordination.plugins import GeneralPlugin
    from formal_geyser.coordination.runtime.instructions import guide_texts
    from formal_geyser.coordination.runtime.tools import operation_tools

    for mode in ("single-worker", "two-worker"):
        for review in (False, True):
            texts = guide_texts(GeneralPlugin(), review=review, team_mode=mode)
            for name, text in texts.items():
                flat = " ".join(text.split())  # Whatever the line breaks.
                assert "Task 0 completion stops" not in flat and "Task 0 shutdown" not in flat, name
        assert "Task 0 completes like any other task" in " ".join(texts["worker-operations.md"].split())
    finalize = next(tool for tool in operation_tools() if tool["name"] == "taskhub_completion_finalize")
    assert "Task 0" not in finalize["description"]


async def test_what_runners_read_of_the_run_after_task_0_closes(case):
    """The run's control view that turns under way and the driver read: still running."""
    hub, root, run, author = case
    other_task = await publish(hub, "Under way while the root closes")
    other = await claim(hub, other_task, run)
    await complete(hub, root, author, run)
    views = await hub.activation_controls([(run["id"], None), (run["id"], other["worker_id"])])
    for key in ((run["id"], None), (run["id"], other["worker_id"])):
        assert views[key]["run"] == {"state": "running", "pause_mode": None, "stop_reason": None}
    assert views[run["id"], other["worker_id"]]["worker"]["active_attempt"] == other["id"]
    assert views[run["id"], other["worker_id"]]["worker"]["runtime_stop_reason"] is None
