"""Conversations are replaced by new ones that continue the same task: after idle time, or
in the aggressive mode once the context is large, starting from the handoff and state files."""
from __future__ import annotations

import json
from uuid import uuid4

import pytest
from pydantic import ValidationError

from formal_geyser.coordination import rotation as rotation_policy
from formal_geyser.coordination.config import initialize, load_config
from formal_geyser.coordination.errors import HubError
from formal_geyser.coordination.hub import Hub
from formal_geyser.coordination.models import Actor, Command, ProjectConfig, Role, RotationConfig
from formal_geyser.coordination.runtime import (
    ScriptedAction,
    ScriptedHarness,
    ScriptedTurn,
    WorkerRunner,
)
from formal_geyser.coordination.runtime import claude as claude_runtime
from formal_geyser.coordination.runtime.handoff import handoff_path
from formal_geyser.coordination.runtime.runner import Activation
from tests.coordination.lifecycle_helpers import idle_worker, record_saved_turn, resolve_recruitment

OPERATOR, RUNNER = Actor(role=Role.OPERATOR), Actor(role=Role.RUNNER)
MINUTE = 60_000
LARGE = {"totalTokens": 130_000, "lastTokenUsage": {"inputTokens": 125_000, "cachedInputTokens": 100_000,
                                                     "totalTokens": 125_500}}
SMALL = {"totalTokens": 21_000, "lastTokenUsage": {"inputTokens": 20_000, "cachedInputTokens": 15_000,
                                                   "totalTokens": 20_500}}


def request_of(context):
    """A usage sample whose latest request had this much context."""
    return {"totalTokens": context + 5_000, "lastTokenUsage": {
        "inputTokens": context, "cachedInputTokens": context - 5_000, "totalTokens": context + 500}}


async def grown_conversation(hub, run):
    """A conversation that began at 20k tokens of context and has grown past the limit."""
    first, _ = await activate(hub, run, ScriptedTurn([], usage=SMALL))
    _, harness = await activate(hub, run, ScriptedTurn([ScriptedAction("taskhub_actions", {})], usage=LARGE))
    return first, harness


async def command(hub, name, payload=None, actor=OPERATOR):
    return await hub.execute(Command(name=name, key=uuid4().hex, payload=payload or {}), actor)


@pytest.fixture
async def project(tmp_path):
    initialize(tmp_path, ProjectConfig())
    hub = Hub(tmp_path)
    now = [1_800_000_000_000]
    hub.clock = lambda: now[0]
    await command(hub, "task.publish", {"contract": {"title": "Valuation bound", "objective": "Prove the bound."}})
    run = await command(hub, "run.start")
    try:
        yield hub, run, now
    finally:
        await hub.close()


@pytest.fixture
def usage_recorded_at_once(monkeypatch):
    """Each usage sample is recorded, and its reminder prepared, before the scripted turn goes on.
    The runner records samples beside the turn, so a reminder may otherwise ride on a later tool
    result than the turn's first."""
    queue = Activation._usage

    async def recorded(self, sample):
        await queue(self, sample)
        await self.usage_writer
    monkeypatch.setattr(Activation, "_usage", recorded)


def write_handoff(hub, worker_id, task_id, next_step="Stage the pair."):
    target = hub.workspace(worker_id) / handoff_path(task_id)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(f"## Goal\n\nProve the bound.\n\n## Current state\n\nFirst case done.\n\n"
                      f"## Next step\n\n{next_step}\n", encoding="utf-8")


async def activate(hub, run, turn=None):
    """Run the next admitted activation with one scripted turn; return its harness."""
    await resolve_recruitment(hub, run["id"])  # The first turn's collaboration decision: no.
    assignment = await hub.next_assignment(run["id"])
    harness = ScriptedHarness([turn or ScriptedTurn([])])
    await WorkerRunner(hub, lambda: harness).run_once(run["id"], assignment=assignment)
    return assignment, harness


async def rotations(hub):
    return await hub.db.call(lambda c: [dict(row) for row in c.execute(
        "SELECT * FROM rotations ORDER BY requested_at,id")])


async def test_the_rotation_mode_is_global_with_a_per_worker_override(project):
    hub, _, _ = project
    assert await hub.rotation_settings() == {"mode": "conservative", "source": "config",
                                             "idle_minutes": 40,
                                             "new_workers": {"choice": None, "mode": "conservative", "source": "project"},
                                             "idle_by_backend": {"codex": {"minutes": 40, "source": "config"},
                                                                 "claude": {"minutes": 40, "source": "config"}},
                                             "context_by_backend": {"codex": {"tokens": 100_000, "source": "default"},
                                                                    "claude": {"tokens": 130_000, "source": "default"}}}
    chosen = await command(hub, "runtime.set_rotation_mode", {"mode": "aggressive"})
    assert chosen["mode"] == "aggressive" and chosen["source"] == "operator"
    assert (await hub.backend_status())["rotation"]["mode"] == "aggressive"
    worker = await command(hub, "worker.register")
    assert (await hub.worker(worker["id"]))["effective_rotation_mode"] == "aggressive"
    override = await command(hub, "worker.set_rotation_mode", {"worker_id": worker["display_name"], "mode": "conservative"})
    assert override == {"worker_id": worker["id"], "rotation_mode": "conservative", "effective_mode": "conservative"}
    cleared = await command(hub, "worker.set_rotation_mode", {"worker_id": worker["id"], "mode": None})
    assert cleared["effective_mode"] == "aggressive"
    for name, payload in (("runtime.set_rotation_mode", {"mode": "sometimes"}),
                          ("worker.set_rotation_mode", {"worker_id": worker["id"], "mode": "always"})):
        with pytest.raises(HubError):
            await command(hub, name, payload)
    with pytest.raises(HubError):
        await command(hub, "runtime.set_rotation_mode", {"mode": "aggressive"}, RUNNER)


async def test_the_operators_mode_for_new_workers_is_each_later_workers_own(project):
    hub, _, _ = project
    before = await command(hub, "worker.register")
    chosen = await command(hub, "runtime.set_new_worker_rotation", {"mode": "aggressive"})
    assert chosen["new_workers"] == {"choice": "aggressive", "mode": "aggressive", "source": "operator"}
    assert chosen["mode"] == "conservative"  # The project mode, which reviewers follow, is unchanged.
    assert (await hub.backend_status())["rotation"]["new_workers"]["choice"] == "aggressive"
    workers = [await command(hub, "worker.register") for _ in range(2)]
    assert [worker["rotation_mode"] for worker in workers] == ["aggressive", "aggressive"]
    assert (await hub.worker(workers[0]["id"]))["effective_rotation_mode"] == "aggressive"
    reviewer = await command(hub, "worker.register", {"kind": "review"})
    assert reviewer["rotation_mode"] is None
    assert (await hub.worker(reviewer["id"]))["effective_rotation_mode"] == "conservative"
    assert (await hub.worker(before["id"]))["rotation_mode"] is None  # Existing workers keep theirs.
    # A later choice reaches only workers created after it; a worker's own mode holds for all its turns.
    await command(hub, "runtime.set_new_worker_rotation", {"mode": "conservative"})
    assert (await command(hub, "worker.register"))["rotation_mode"] == "conservative"
    assert (await hub.worker(workers[1]["id"]))["effective_rotation_mode"] == "aggressive"
    cleared = await command(hub, "runtime.set_new_worker_rotation", {"mode": None})
    assert cleared["new_workers"] == {"choice": None, "mode": "conservative", "source": "project"}
    assert (await command(hub, "worker.register"))["rotation_mode"] is None
    events = await hub.db.call(lambda c: [json.loads(row[0])["mode"] for row in c.execute(
        "SELECT payload_json FROM events WHERE kind='runtime.new_worker_rotation_selected' ORDER BY sequence")])
    assert events == ["aggressive", "conservative", None]
    for mode in ("sometimes", "", True, 1):
        with pytest.raises(HubError):
            await command(hub, "runtime.set_new_worker_rotation", {"mode": mode})
    with pytest.raises(HubError):
        await command(hub, "runtime.set_new_worker_rotation", {"mode": "aggressive"}, RUNNER)


async def test_a_new_workers_turns_run_in_the_mode_chosen_for_new_workers(project):
    hub, run, _ = project
    await command(hub, "runtime.set_new_worker_rotation", {"mode": "aggressive"})
    first, harness = await grown_conversation(hub, run)
    # The worker was created after the choice: its context past the limit asks for a rotation.
    assert (await hub.worker(first["worker_id"]))["rotation_mode"] == "aggressive"
    [rotation] = await rotations(hub)
    assert (rotation["reason"], rotation["mode"]) == ("context", "aggressive")
    modes = await hub.db.call(lambda c: {row[0] for row in c.execute("SELECT rotation_mode FROM turn_intents")})
    assert modes == {"aggressive"}


async def test_a_conversation_idle_past_the_limit_continues_in_a_new_one(project):
    hub, run, now = project
    first, harness = await activate(hub, run)
    worker_id, task_id = first["worker_id"], first["task_id"]
    old_thread = (await hub.worker(worker_id))["thread_id"]
    write_handoff(hub, worker_id, task_id)
    now[0] += 39 * MINUTE
    _, resumed = await activate(hub, run)
    assert resumed.opened_threads == [old_thread]  # Not yet idle long enough.
    now[0] += 41 * MINUTE
    _, rotated = await activate(hub, run)
    assert rotated.opened_threads == [None]
    prompt = json.loads(rotated.prompts[0])
    assert prompt["rotation"]["reason"] == "idle" and prompt["rotation"]["mode"] == "conservative"
    assert prompt["rotation"]["handoff"] == handoff_path(task_id)
    assert prompt["rotation"]["state"] == f".private/tasks/{task_id}/state.md"
    assert prompt["instruction"].startswith("This task continues from an earlier conversation of yours")
    # The start does not tell a conversation to read the files its handoff names, to recompile or
    # to inspect its candidates: it starts from its two memory files and opens anything else in part.
    assert "Start from two files: rotation.handoff, your own handoff file, and rotation.state" in prompt["instruction"]
    # Printed by one command the two files can pass the size at which a Claude conversation
    # receives a saved file's path in place of the text.
    assert "Read each whole in a call of its own, not both by one command." in prompt["instruction"]
    assert "Then take up the handoff's Next step at once." in prompt["instruction"]
    assert "open only the part the step at hand needs, by a search or a line range" in prompt["instruction"]
    assert "not as a first round" in prompt["instruction"]
    assert not any(old in prompt["instruction"] for old in ("recompile the modules", "inspect the candidates"))
    state = (hub.workspace(worker_id) / prompt["rotation"]["state"]).read_text(encoding="utf-8")
    assert state.startswith("# State of task: Valuation bound") and "the conversation had been idle" in state
    [rotation] = await rotations(hub)
    assert (rotation["state"], rotation["reason"], rotation["new_thread_id"]) == (
        "completed", "idle", rotated.session.thread_id)
    modes = await hub.db.call(lambda c: {row[0] for row in c.execute("SELECT rotation_mode FROM turn_intents")})
    assert modes == {"conservative"}


async def test_each_backend_has_its_own_idle_time_and_zero_turns_idle_rotation_off(project):
    hub, run, now = project
    first, _ = await activate(hub, run)
    worker_id, task_id = first["worker_id"], first["task_id"]
    backend = (await hub.worker(worker_id))["backend"]
    other = "claude" if backend == "codex" else "codex"
    old_thread = (await hub.worker(worker_id))["thread_id"]
    write_handoff(hub, worker_id, task_id)
    settings = await command(hub, "runtime.set_rotation_idle", {"backend": backend, "minutes": 0})
    assert settings["idle_by_backend"][backend] == {"minutes": 0, "source": "operator"}
    assert settings["idle_by_backend"][other] == {"minutes": 40, "source": "config"}
    await command(hub, "runtime.set_rotation_idle", {"backend": other, "minutes": 10})  # Not this worker's.
    now[0] += 12 * 60 * MINUTE
    _, resumed = await activate(hub, run)
    assert resumed.opened_threads == [old_thread]  # Idle rotation is off for its backend.
    await command(hub, "runtime.set_rotation_idle", {"backend": backend, "minutes": 720})
    now[0] += 11 * 60 * MINUTE
    _, resumed = await activate(hub, run)
    assert resumed.opened_threads == [old_thread]
    # Null returns to the project's 40 minutes.
    assert (await command(hub, "runtime.set_rotation_idle", {"backend": backend, "minutes": None})
            )["idle_by_backend"][backend]["source"] == "config"
    now[0] += 41 * MINUTE
    _, rotated = await activate(hub, run)
    assert rotated.opened_threads == [None]
    assert (await hub.backend_status())["rotation"]["idle_by_backend"][other]["minutes"] == 10
    for payload in ({"backend": backend, "minutes": -1}, {"backend": backend, "minutes": 7 * 24 * 60 + 1},
                    {"backend": backend, "minutes": "40"}, {"backend": backend, "minutes": True},
                    {"backend": "gpt", "minutes": 40}):
        with pytest.raises(HubError):
            await command(hub, "runtime.set_rotation_idle", payload)
    with pytest.raises(HubError):
        await command(hub, "runtime.set_rotation_idle", {"backend": backend, "minutes": 40}, RUNNER)


async def test_each_backend_has_its_own_rotation_point_which_the_operator_can_change(project):
    hub, _, _ = project
    chosen = await command(hub, "runtime.set_rotation_context", {"backend": "claude", "tokens": 160_000})
    assert chosen["context_by_backend"] == {"codex": {"tokens": 100_000, "source": "default"},
                                            "claude": {"tokens": 160_000, "source": "operator"}}
    await command(hub, "runtime.set_rotation_context", {"backend": "codex", "tokens": 20_000})
    await command(hub, "runtime.set_rotation_context", {"backend": "codex", "tokens": 1_000_000})
    assert (await hub.backend_status())["rotation"]["context_by_backend"]["codex"] == {
        "tokens": 1_000_000, "source": "operator"}
    # Null returns to the built-in size.
    cleared = await command(hub, "runtime.set_rotation_context", {"backend": "claude", "tokens": None})
    assert cleared["context_by_backend"]["claude"] == {"tokens": 130_000, "source": "default"}
    events = await hub.db.call(lambda c: [json.loads(row[0]) for row in c.execute(
        "SELECT payload_json FROM events WHERE kind='runtime.rotation_context_selected' ORDER BY sequence")])
    assert events == [{"backend": "claude", "tokens": 160_000}, {"backend": "codex", "tokens": 20_000},
                      {"backend": "codex", "tokens": 1_000_000}, {"backend": "claude", "tokens": None}]
    for payload in ({"backend": "codex", "tokens": 19_999}, {"backend": "codex", "tokens": 1_000_001},
                    {"backend": "codex", "tokens": "100000"}, {"backend": "codex", "tokens": True},
                    {"backend": "codex", "tokens": 100_000.0}, {"backend": "gpt", "tokens": 100_000},
                    {"tokens": 100_000}):
        with pytest.raises(HubError):
            await command(hub, "runtime.set_rotation_context", payload)
    with pytest.raises(HubError):
        await command(hub, "runtime.set_rotation_context", {"backend": "codex", "tokens": 100_000}, RUNNER)
    assert (await hub.rotation_settings())["context_by_backend"]["codex"]["tokens"] == 1_000_000


async def test_a_rotation_point_is_the_operators_then_the_backends_key_then_the_older_single_key(tmp_path):
    sizes = RotationConfig().context_size
    assert (sizes("codex"), sizes("claude")) == ((100_000, "default"), (130_000, "default"))
    # The older key is one size for both backends; a backend's own key comes before it.
    older = RotationConfig(context_tokens=90_000, claude_context_tokens=150_000)
    assert (older.context_size("codex"), older.context_size("claude")) == ((90_000, "config"), (150_000, "config"))
    own = RotationConfig(codex_context_tokens=80_000)
    assert (own.context_size("codex"), own.context_size("claude")) == ((80_000, "config"), (130_000, "default"))
    for key in ("context_tokens", "codex_context_tokens", "claude_context_tokens"):
        for tokens in (19_999, 1_000_001):
            with pytest.raises(ValidationError):
                RotationConfig(**{key: tokens})
    # A new project's file names no size, and a file with the older single key still loads.
    initialize(tmp_path, ProjectConfig())
    target = tmp_path / "project.toml"
    written = target.read_text(encoding="utf-8")
    assert "context_tokens" not in written and "idle_minutes = 40" in written
    target.write_text(written.replace("idle_minutes = 40", "idle_minutes = 40\ncontext_tokens = 100000"),
                      encoding="utf-8")
    assert load_config(tmp_path).rotation.context_size("claude") == (100_000, "config")
    target.write_text(written.replace("idle_minutes = 40", "idle_minutes = 40\ncontext_tokens = 100000\n"
                                      "claude_context_tokens = 140000"), encoding="utf-8")
    hub = Hub(tmp_path)
    try:
        assert (await hub.rotation_settings())["context_by_backend"] == {
            "codex": {"tokens": 100_000, "source": "config"}, "claude": {"tokens": 140_000, "source": "config"}}
        chosen = await command(hub, "runtime.set_rotation_context", {"backend": "claude", "tokens": 120_000})
        assert chosen["context_by_backend"]["claude"] == {"tokens": 120_000, "source": "operator"}
        cleared = await command(hub, "runtime.set_rotation_context", {"backend": "claude", "tokens": None})
        assert cleared["context_by_backend"]["claude"] == {"tokens": 140_000, "source": "config"}
    finally:
        await hub.close()


@pytest.mark.parametrize(("backend", "limit"), [("codex", 100_000), ("claude", 130_000)])
async def test_an_aggressive_worker_is_reminded_at_its_own_backends_rotation_point(
        project, monkeypatch, usage_recorded_at_once, backend, limit):
    hub, run, _ = project
    monkeypatch.setattr(claude_runtime, "claude_unavailable", lambda config: None)
    await command(hub, "runtime.select_backend", {"backend": backend})
    await command(hub, "runtime.set_rotation_mode", {"mode": "aggressive"})
    first, _ = await activate(hub, run, ScriptedTurn([], usage=SMALL))
    worker_id = first["worker_id"]
    assert (await hub.worker(worker_id))["backend"] == backend
    action = [ScriptedAction("taskhub_actions", {})]
    # At its backend's size nothing is asked; one token past it, the reminder names that size.
    _, at = await activate(hub, run, ScriptedTurn(action, usage=request_of(limit)))
    assert "rotation_notice" not in at.results[0] and await rotations(hub) == []
    _, past = await activate(hub, run, ScriptedTurn(action, usage=request_of(limit + 1)))
    assert f"past {limit} tokens" in past.results[0]["rotation_notice"]
    [requested] = await rotations(hub)
    assert (requested["reason"], requested["context_tokens"]) == ("context", limit + 1)


async def test_the_operators_rotation_point_applies_to_its_backend_from_the_next_activation(
        project, usage_recorded_at_once):
    hub, run, _ = project
    await command(hub, "runtime.set_rotation_mode", {"mode": "aggressive"})
    await command(hub, "runtime.set_rotation_context", {"backend": "codex", "tokens": 150_000})
    first, harness = await grown_conversation(hub, run)
    assert (await hub.worker(first["worker_id"]))["backend"] == "codex"
    # 125k is past the built-in 100k, not past the operator's 150k.
    assert "rotation_notice" not in harness.results[0] and await rotations(hub) == []
    await command(hub, "runtime.set_rotation_context", {"backend": "claude", "tokens": 20_000})  # Not this worker's.
    _, again = await activate(hub, run, ScriptedTurn([ScriptedAction("taskhub_actions", {})], usage=request_of(126_000)))
    assert "rotation_notice" not in again.results[0]
    await command(hub, "runtime.set_rotation_context", {"backend": "codex", "tokens": 110_000})
    _, lowered = await activate(hub, run, ScriptedTurn([ScriptedAction("taskhub_actions", {})], usage=request_of(127_000)))
    assert "past 110000 tokens" in lowered.results[0]["rotation_notice"]


async def test_aggressive_mode_reminds_then_rotates_once_the_handoff_is_ready(project, usage_recorded_at_once):
    hub, run, _ = project
    await command(hub, "runtime.set_rotation_mode", {"mode": "aggressive"})
    first, harness = await grown_conversation(hub, run)
    worker_id, task_id = first["worker_id"], first["task_id"]
    notice = harness.results[0]["rotation_notice"]
    assert "past 100000 tokens" in notice and handoff_path(task_id) in notice
    # The handoff is asked for in the form the new conversation can act on without the files.
    assert ("make its Next step exact (the file, the declaration or line range to continue at, what to do "
            "there, whether the file compiles now)") in notice
    thread = (await hub.worker(worker_id))["thread_id"]
    [requested] = await rotations(hub)
    assert (requested["state"], requested["repairs"], requested["context_tokens"]) == ("requested", 1, 125_000)
    # The handoff file still held only its template: one more turn in the same conversation
    # asks to fix it.
    write_handoff(hub, worker_id, task_id)
    _, repair = await activate(hub, run)
    assert repair.opened_threads == [thread]
    instruction = json.loads(repair.prompts[0])["rotation"]["instruction"]
    assert ("is not ready: The handoff file was not updated after the context passed the limit; "
            "Section 'Current state' is empty; Section 'Next step' is empty.") in instruction
    _, rotated = await activate(hub, run)
    assert rotated.opened_threads == [None]
    prompt = json.loads(rotated.prompts[0])["rotation"]
    assert prompt["reason"] == "context" and prompt["handoff"] == handoff_path(task_id)
    [done] = await rotations(hub)
    assert (done["state"], done["automatic"]) == ("completed", 0)
    summary = await hub.rotation_summary()
    [turns] = [item for item in summary["turns"] if item["mode"] == "aggressive"]
    # The 20k turn and the 125k turn: (5k + 25k) / 2 uncached, (20k + 125k) / 2 largest.
    assert turns["first_request_uncached"] == 15_000 and turns["largest_context"] == 72_500
    assert {"reason": "context", "mode": "aggressive", "state": "completed", "automatic": 0, "backend": "codex",
            "count": 1} in summary["rotations"]



async def test_a_rotation_is_ready_before_its_worker_is_free_again(project, monkeypatch):
    # Judged after the command that frees the worker, the next activation could start first and run
    # a turn on the conversation past its limit.
    hub, run, _ = project
    await command(hub, "runtime.set_rotation_mode", {"mode": "aggressive"})
    first, _ = await grown_conversation(hub, run)
    worker_id, task_id = first["worker_id"], first["task_id"]
    thread = (await hub.worker(worker_id))["thread_id"]
    assert (await hub.requested_rotation(worker_id))["thread_id"] == thread
    assert await hub.requested_rotation(worker_id, "another-conversation") is None
    write_handoff(hub, worker_id, task_id)
    completed, seen = hub.ordinary_turn_completed, []

    async def observed(*args, **kwargs):
        seen.append([row["state"] for row in await rotations(hub)])
        return await completed(*args, **kwargs)
    monkeypatch.setattr(hub, "ordinary_turn_completed", observed)
    await activate(hub, run)  # The repair turn.
    assert seen == [["ready"]]


async def test_a_new_conversation_on_a_task_with_a_written_handoff_starts_from_it(project):
    hub, run, _ = project
    first, _ = await activate(hub, run)
    write_handoff(hub, first["worker_id"], first["task_id"], next_step="Check the carried-over pair.")
    # The conversation is gone (released, or never existed for work carried over from another
    # project); the handoff file is what remains.
    await hub.release_conversation(first["worker_id"], "operator")
    _, again = await activate(hub, run)
    assert again.opened_threads == [None]
    prompt = json.loads(again.prompts[0])
    assert prompt["rotation"]["reason"] == "handoff"
    assert prompt["rotation"]["handoff"] == handoff_path(first["task_id"])
    assert "earlier conversation of yours" in prompt["instruction"]
    state = (hub.workspace(first["worker_id"]) / prompt["rotation"]["state"]).read_text(encoding="utf-8")
    assert "an earlier conversation ended and left your handoff file" in state
    assert await rotations(hub) == []  # Nothing rotated: the new conversation starts from the file.


async def test_without_a_usable_handoff_the_state_file_alone_starts_the_new_conversation(project):
    hub, run, _ = project
    await command(hub, "runtime.set_rotation_mode", {"mode": "aggressive"})
    first, _ = await grown_conversation(hub, run)
    # The worker deleted the handoff file it started with, and the repair turn leaves it missing.
    (hub.workspace(first["worker_id"]) / handoff_path(first["task_id"])).unlink()
    await activate(hub, run)
    _, rotated = await activate(hub, run)
    assert rotated.opened_threads == [None]
    prompt = json.loads(rotated.prompts[0])["rotation"]
    assert prompt["handoff"] == handoff_path(first["task_id"])
    assert prompt["handoff_problems"] == ["The handoff file does not exist"]
    assert "needs attention" in json.loads(rotated.prompts[0])["instruction"]
    state = (hub.workspace(first["worker_id"]) / prompt["state"]).read_text(encoding="utf-8")
    assert (f"**Your handoff file `{handoff_path(first['task_id'])}` needs attention:** "
            "The handoff file does not exist.") in state
    [done] = await rotations(hub)
    assert (done["state"], done["automatic"]) == ("completed", 1)


async def test_a_conversation_that_starts_large_does_not_rotate_at_once(project):
    hub, run, _ = project
    await command(hub, "runtime.set_rotation_mode", {"mode": "aggressive"})
    # Its first request is already past the limit: it has not grown 50k since it began.
    _, harness = await activate(hub, run, ScriptedTurn([ScriptedAction("taskhub_actions", {})], usage=LARGE))
    assert "rotation_notice" not in harness.results[0] and await rotations(hub) == []


async def test_a_new_conversation_is_not_sent_the_updates_its_worker_already_had(project):
    hub, run, now = project
    first, harness = await activate(hub, run)
    worker_id, task_id = first["worker_id"], first["task_id"]
    paths = json.loads(harness.prompts[0])["paths"]
    assert (paths["handoff"], paths["journal"]) == (handoff_path(task_id), ".private/notes/journal.md")

    def delivered(c):
        return c.execute("SELECT MAX(sequence) FROM deliveries WHERE worker_id=? AND state='delivered'",
                         (worker_id,)).fetchone()[0]
    before = await hub.db.call(delivered)
    assert before
    write_handoff(hub, worker_id, task_id)
    now[0] += 41 * MINUTE
    _, rotated = await activate(hub, run)
    assert rotated.opened_threads == [None]

    def first_packet_of_new_conversation(c):
        epoch = hub._get(c, "workers", worker_id)["context_epoch"]
        row = c.execute("SELECT body_sha FROM deliveries WHERE worker_id=? AND context_epoch=? "
                        "AND sequence>0 ORDER BY created_at,rowid", (worker_id, epoch)).fetchall()[-1]
        return hub.blobs.get_json(row["body_sha"])
    packet = await hub.db.call(first_packet_of_new_conversation)
    assert packet["after_sequence"] >= before
    assert all(update["sequence"] > before for update in packet.get("updates", []))


async def test_a_conversation_begun_under_other_instructions_continues_in_a_new_one(project):
    hub, run, _ = project
    first, harness = await activate(hub, run)
    worker_id = first["worker_id"]
    assert (await hub.worker(worker_id))["instructions_sha256"]
    _, resumed = await activate(hub, run)
    assert resumed.opened_threads == [harness.session.thread_id]  # The same instructions: no rotation.
    # Opening an older project marks the conversations it started as begun under other instructions.
    await hub.db.call(lambda c: c.execute("UPDATE workers SET instructions_sha256='expired' WHERE id=?",
                                          (worker_id,)), write=True)
    write_handoff(hub, worker_id, first["task_id"])
    _, rotated = await activate(hub, run)
    assert rotated.opened_threads == [None]
    assert json.loads(rotated.prompts[0])["rotation"]["reason"] == "instructions"
    [done] = await rotations(hub)
    assert (done["reason"], done["state"]) == ("instructions", "completed")


async def test_a_message_for_a_worker_that_left_its_task_does_not_rotate(project):
    hub, run, now = project
    first, _ = await activate(hub, run)
    now[0] += 120 * MINUTE

    def left(c):
        c.execute("UPDATE workers SET current_task_id=NULL WHERE id=?", (first["worker_id"],))
    await hub.db.call(left, write=True)
    attempt = {"task_id": first["task_id"], "execution_mode": "message_only"}
    assert await hub.rotation_due(first["worker_id"], attempt) is None


async def ready_rotation_held_by_validation(hub, run, state="running"):
    """A worker whose context rotation is ready while a validation of its conversation, which the
    driver is waiting on, is still under way: its last turn staged a candidate before it ended."""
    await command(hub, "runtime.set_rotation_mode", {"mode": "aggressive"})
    first, _ = await grown_conversation(hub, run)
    worker_id, task_id = first["worker_id"], first["task_id"]
    write_handoff(hub, worker_id, task_id)
    await activate(hub, run)  # The repair turn: the rotation is ready.
    assert [row["state"] for row in await rotations(hub)] == ["ready"]
    thread = (await hub.worker(worker_id))["thread_id"]
    hub._attached_validations = {"staged-candidate"}

    def hold(c):
        attempt = c.execute("SELECT id,fencing_token FROM attempts WHERE worker_id=? ORDER BY created_at DESC,rowid DESC",
                            (worker_id,)).fetchone()
        c.execute("INSERT INTO native_call_receipts(worker_id,thread_id,call_id,attempt_id,fencing_token,request_hash,"
                  "validation_artifact_id,validation_state,created_at) VALUES(?,?,'stage-call',?,?,'hash',"
                  "'staged-candidate',?,?)", (worker_id, thread, attempt["id"], attempt["fencing_token"], state, hub.clock()))
    await hub.db.call(hold, write=True)
    return worker_id, task_id, thread


async def test_a_ready_rotation_waits_for_its_own_validation_then_rotates(project, usage_recorded_at_once, monkeypatch):
    hub, run, _ = project
    worker_id, task_id, thread = await ready_rotation_held_by_validation(hub, run)
    assert await hub.rotation_waits_for_validation(worker_id, {"task_id": task_id})
    assert await hub.rotation_due(worker_id, {"task_id": task_id}) is None  # Held back, still ready.
    monkeypatch.setattr(rotation_policy, "ROTATION_VALIDATION_POLL_SECONDS", 0.01)
    checked, looks = hub.rotation_waits_for_validation, []

    async def looked(worker, attempt):
        looks.append(worker)
        if len(looks) == 2:  # The activation waited and looks again: the validation has ended.
            await hub.db.call(lambda c: c.execute(
                "UPDATE native_call_receipts SET validation_state='completed' WHERE call_id='stage-call'"), write=True)
        return await checked(worker, attempt)
    monkeypatch.setattr(hub, "rotation_waits_for_validation", looked)
    _, rotated = await activate(hub, run)
    assert looks == [worker_id, worker_id] and rotated.opened_threads == [None]
    assert [row["state"] for row in await rotations(hub)] == ["completed"]


async def test_a_validation_that_does_not_end_in_time_or_waits_for_the_operator_holds_no_turn(
        project, usage_recorded_at_once, monkeypatch):
    hub, run, _ = project
    worker_id, task_id, thread = await ready_rotation_held_by_validation(hub, run, state="uncertain")
    # An uncertain validation waits for the operator, not for its check: nothing to wait for.
    assert not await hub.rotation_waits_for_validation(worker_id, {"task_id": task_id})
    assert not await hub.rotation_waits_for_validation(worker_id, {"task_id": task_id, "interruption_id": "parked"})
    await hub.db.call(lambda c: c.execute("UPDATE native_call_receipts SET validation_state='running'"), write=True)
    assert await hub.rotation_waits_for_validation(worker_id, {"task_id": task_id})
    # Past the wait, the turn continues the old conversation, and the rotation stays ready.
    monkeypatch.setattr(rotation_policy, "ROTATION_VALIDATION_WAIT_SECONDS", 0.05)
    monkeypatch.setattr(rotation_policy, "ROTATION_VALIDATION_POLL_SECONDS", 0.01)
    _, held = await activate(hub, run)
    assert held.opened_threads == [thread]
    assert [row["state"] for row in await rotations(hub)] == ["ready"]


async def test_a_conservative_worker_is_not_reminded_and_a_parked_or_unsettled_thread_does_not_rotate(project):
    hub, run, now = project
    first, harness = await activate(hub, run, ScriptedTurn([ScriptedAction("taskhub_actions", {})], usage=LARGE))
    assert "rotation_notice" not in harness.results[0] and await rotations(hub) == []
    now[0] += 60 * MINUTE
    worker_id = first["worker_id"]
    assert await hub.rotation_due(worker_id, {"task_id": first["task_id"], "interruption_id": "parked"}) is None
    await hub.db.call(lambda c: c.execute(
        "INSERT INTO message_delivery_holds VALUES('human','delivery-1',?,?,NULL,NULL,'uncertain',NULL,?)",
        (worker_id, (hub._get(c, "workers", worker_id))["thread_id"], now[0])), write=True)
    assert await hub.rotation_due(worker_id, {"task_id": first["task_id"]}) is None
    assert await rotations(hub) == []


async def test_an_unsettled_delivery_keeps_an_idle_worker_out_of_assignment(project):
    hub, run, _ = project
    first, _ = await activate(hub, run)
    # Its task goes on (no first-turn decision holds it in the single-worker mode): not idle.
    assert (await hub.next_assignment(run["id"]))["worker_id"] == first["worker_id"]
    idle = await idle_worker(hub, run, "Earlier task")
    await hub.db.call(lambda c: c.execute(
        "INSERT INTO message_delivery_holds VALUES('peer','delivery-2',?,?,NULL,NULL,'uncertain',NULL,1)",
        (idle["id"], idle["thread_id"])), write=True)
    task = await command(hub, "task.publish", {"contract": {"title": "Next task", "objective": "Work."}})
    assignment = await hub.next_assignment(run["id"])
    assert assignment["task_id"] == task["id"] and assignment["worker_id"] != idle["id"]


async def test_history_search_reads_earlier_conversations_only(project):
    hub, run, _ = project
    first, _ = await activate(hub, run)
    runner = WorkerRunner(hub, ScriptedHarness)
    runner.transcripts._append(first["worker_id"], {"type": "assistant", "thread_id": "older-thread",
                                                    "text": "The padic valuation lemma needs Nat.find."})
    search = ScriptedAction("taskhub_call", {"operation": "history_search", "arguments": {"query": "padic valuation"}})
    _, harness = await activate(hub, run, ScriptedTurn([search]))
    [match] = harness.results[0]["matches"]
    assert match["conversation"] == "older-thread" and "Nat.find" in match["excerpt"]


async def test_each_integration_batch_starts_in_a_new_conversation(tmp_path):
    from formal_geyser.coordination.batch_integration import BATCH_DELAY_MS
    from tests.coordination.publication_helpers import new_hub
    from tests.coordination.test_collaborative_core import quiet, worker_actor
    from tests.coordination.test_collaborative_core import start as start_run
    from tests.coordination.test_integrator_batches import choose, ready

    hub = await new_hub(tmp_path)
    now = [1_800_000_000_000]
    hub.clock = lambda: now[0]
    try:
        await hub.db.call(hub._enable_integrator, write=True)
        run = await start_run(hub)
        await ready(hub, run, "First accepted contribution")
        now[0] += BATCH_DELAY_MS
        assignment = await choose(hub, run)
        await command(hub, "worker.bind_session", {"worker_id": assignment["worker_id"], "thread_id": "batch-one",
                      "codex_profile": hub.config.codex.model_dump(mode="json")}, RUNNER)
        await record_saved_turn(hub, assignment["worker_id"])
        batch = await hub.db.call(lambda c: hub._batch(c))
        await command(hub, "integrator.defer", {"candidate_id": batch["items"][0]["candidate_id"],
                      "reason": "Waiting for a precise source clarification."}, worker_actor(assignment))
        await command(hub, "integrator.finish_empty", {}, worker_actor(assignment))
        await quiet(hub, assignment)
        assert (await hub.worker(assignment["worker_id"]))["thread_id"] == "batch-one"
        await ready(hub, run, "Second accepted contribution")
        now[0] += BATCH_DELAY_MS
        second = await choose(hub, run)
        assert second["worker_id"] == assignment["worker_id"]
        assert (await hub.worker(assignment["worker_id"]))["thread_id"] is None
        released = await hub.db.call(lambda c: [json.loads(row[0])["reason"] for row in c.execute(
            "SELECT payload_json FROM events WHERE kind='worker.conversation_released' AND object_id=?",
            (assignment["worker_id"],))])
        assert released == ["new_batch"]
    finally:
        await hub.close()


async def test_a_question_about_a_finished_review_starts_a_new_conversation_from_its_report(tmp_path):
    from tests.coordination.publication_helpers import new_hub
    from tests.coordination.review_helpers import accept, reviewing
    from tests.coordination.test_collaborative_core import start as start_run

    hub = await new_hub(tmp_path)
    try:
        run = await start_run(hub)
        reviewer = await reviewing(hub, run, "Reviewed contribution")
        await accept(hub, reviewer)
        await hub.ordinary_turn_completed(reviewer["worker_id"], reviewer["id"])
        await command(hub, "worker.bind_session", {"worker_id": reviewer["worker_id"], "thread_id": "review-thread",
                      "codex_profile": hub.config.codex.model_dump(mode="json")}, RUNNER)
        await record_saved_turn(hub, reviewer["worker_id"])
        await command(hub, "message.send", {"worker_id": reviewer["worker_id"], "message_id": uuid4().hex,
                                            "text": "Which source page did you check?"})
        question = None
        for _ in range(10):
            assignment = await hub.next_assignment(run["id"])
            if assignment is None or assignment["worker_id"] == reviewer["worker_id"]:
                question = assignment
                break
        assert question is not None and question["execution_mode"] == "message_only"
        harness = ScriptedHarness([ScriptedTurn([])])
        await WorkerRunner(hub, lambda: harness).run_once(run["id"], assignment=question)
        assert harness.opened_threads == [None]
        prompt = json.loads(harness.prompts[0])
        report = f".private/reviews/{reviewer['task_id']}/report.md"
        assert prompt["review_report"] == report and "first read review_report" in prompt["instruction"]
        text = (hub.workspace(reviewer["worker_id"]) / report).read_text(encoding="utf-8")
        assert "- Verdict: approve" in text and "Compared the exact candidate with its task." in text
        assert "- Candidate files: `" in text  # Where a later question finds what was reviewed.
        recorded = await hub.review_report(reviewer["worker_id"])
        assert recorded["path"] == report and recorded["review_task_id"] == reviewer["task_id"]
    finally:
        await hub.close()
