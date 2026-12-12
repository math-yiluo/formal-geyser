"""Reviewers, the Integrator, the Dispatcher and the Waker each run on their role's backend: Codex
until the operator chooses Claude for the role, which needs the role's model and effort there."""
from __future__ import annotations

import json
from uuid import uuid4

import pytest

from formal_geyser.coordination.errors import HubError
from formal_geyser.coordination.models import (
    Actor,
    CodexConfig,
    Command,
    ProjectConfig,
    Role,
    RoleModelConfig,
)
from formal_geyser.coordination.runtime import ScriptedTurn, WorkerRunner
from formal_geyser.coordination.runtime import claude as claude_runtime
from formal_geyser.coordination.runtime.helpers import (
    CLAUDE_DECISION_INSTRUCTIONS,
    DECISION_INSTRUCTIONS,
    decision_instructions,
)
from tests.coordination.lifecycle_helpers import resolve_recruitment, two_workers
from tests.coordination.publication_helpers import new_hub
from tests.coordination.test_assignment_decisions import Recording
from tests.coordination.test_collaborative_core import claim, machine, publish, stage
from tests.coordination.test_waker import subscribed_publication

OPERATOR, RUNNER = Actor(role=Role.OPERATOR), Actor(role=Role.RUNNER)
ROLES = ("review", "integrator", "dispatcher", "waker")
HAIKU = {"model": "claude-haiku-5-5", "effort": "medium"}
OPUS = {"model": "claude-opus-5-5", "effort": "xhigh"}
# Every role has its model and effort on Codex (the Waker's by the operator, in the fixture); on
# Claude none has.
CONFIG = ProjectConfig(codex=CodexConfig(model="gpt-6-astra", effort="xhigh", review_effort="max",
                                         integrator_effort="max"),
                       reviewers=RoleModelConfig(model="gpt-6-astra"), integrator=RoleModelConfig(model="gpt-6-astra"))


async def command(hub, name, payload=None, actor=OPERATOR):
    return await hub.execute(Command(name=name, key=uuid4().hex, payload=payload or {}), actor)


async def choose_model(hub, role):
    """The role's model and effort on Claude."""
    if role in ("review", "integrator"):
        return await command(hub, "runtime.set_role_model", {"role": role, "backend": "claude", **OPUS})
    return await command(hub, "runtime.set_decision_model" if role == "dispatcher" else "runtime.set_waker_model",
                         {"backend": "claude", **HAIKU})


async def choose_claude(hub, role):
    """The role's model and effort on Claude, then Claude as its backend."""
    await choose_model(hub, role)
    return await command(hub, "runtime.set_role_backend", {"role": role, "backend": "claude"})


async def bind(hub, worker_id, thread_id, settings):
    await command(hub, "worker.bind_session", {"worker_id": worker_id, "thread_id": thread_id, "model": settings["model"],
                                               "codex_home": None, "codex_profile": {}, "settings": settings}, RUNNER)


async def requested(hub, worker_id):
    return await hub.db.call(lambda c: [row["backend"] for row in c.execute(
        "SELECT backend FROM worker_backend_requests WHERE worker_id=?", (worker_id,))])


@pytest.fixture
async def hub(tmp_path, monkeypatch):
    # Choosing Claude checks this machine; the tests exercise the hub, not the platform.
    monkeypatch.setattr(claude_runtime, "claude_unavailable", lambda config: None)
    project = await new_hub(tmp_path / "project", config=CONFIG)
    await command(project, "runtime.set_waker_model", {"model": "gpt-6.1-terra", "effort": "medium"})
    Recording.opened = []
    yield project
    await project.close()


async def test_every_role_is_on_codex_until_it_has_a_model_and_effort_on_claude(hub):
    unset = {role: {"backend": "codex", "source": None} for role in ROLES}
    assert (await hub.backend_status())["role_backends"] == unset
    choosers = {"review": "runtime.set_role_model", "integrator": "runtime.set_role_model",
                "dispatcher": "runtime.set_decision_model", "waker": "runtime.set_waker_model"}
    for role in ROLES:
        with pytest.raises(HubError) as refused:
            await command(hub, "runtime.set_role_backend", {"role": role, "backend": "claude"})
        assert refused.value.code == "CHOICE_REQUIRED" and choosers[role] in refused.value.message
    assert (await hub.backend_status())["role_backends"] == unset
    for role in ROLES:
        chosen = await choose_claude(hub, role)
        assert chosen[role] == {"backend": "claude", "source": "operator"}
    assert (await hub.backend_status())["role_backends"] == {
        role: {"backend": "claude", "source": "operator"} for role in ROLES}
    # Null is no choice, which is Codex; naming Codex is a choice of it.
    back = await command(hub, "runtime.set_role_backend", {"role": "review", "backend": None})
    assert back["review"] == {"backend": "codex", "source": None}
    assert (await command(hub, "runtime.set_role_backend", {"role": "waker", "backend": "codex"}))["waker"] == {
        "backend": "codex", "source": "operator"}
    selected = [event["payload"] for event in await hub.events(limit=1000)
                if event["kind"] == "runtime.role_backend_selected"]
    assert selected[:4] == [{"role": role, "backend": "claude", "previous": "codex"} for role in ROLES]
    assert selected[4:] == [{"role": "review", "backend": "codex", "previous": "claude"},
                            {"role": "waker", "backend": "codex", "previous": "claude"}]


async def test_a_roles_backend_choice_is_checked(hub, monkeypatch):
    for role in ROLES:
        await choose_model(hub, role)
    for payload in ({"role": "worker", "backend": "claude"}, {"role": "review", "backend": "gemini"},
                    {"backend": "claude"}, {"role": "review"}):
        if payload == {"role": "review"}:
            continue  # No backend named is null: no choice.
        with pytest.raises(HubError) as refused:
            await command(hub, "runtime.set_role_backend", payload)
        assert refused.value.code == "INVALID_INPUT", payload
    with pytest.raises(HubError):
        await command(hub, "runtime.set_role_backend", {"role": "review", "backend": "claude"}, RUNNER)
    # Claude is chosen only where this machine can run it.
    monkeypatch.setattr(claude_runtime, "claude_unavailable", lambda config: "Install socat")
    with pytest.raises(HubError) as refused:
        await command(hub, "runtime.set_role_backend", {"role": "review", "backend": "claude"})
    assert (refused.value.code, refused.value.message) == ("BACKEND_UNAVAILABLE", "Install socat")
    assert (await hub.backend_status())["role_backends"]["review"] == {"backend": "codex", "source": None}


async def test_a_new_reviewer_starts_on_the_reviewers_backend_and_one_that_exists_stays(hub):
    old = await command(hub, "worker.register", {"kind": "review"})
    models = await choose_model(hub, "review")
    assert (models["review"]["claude"]["model"], models["review"]["claude"]["source"]) == ("claude-opus-5-5", "operator")
    # The model alone moves nothing: the role's backend is its own choice.
    assert (await command(hub, "worker.register", {"kind": "review"}))["backend"] == "codex"
    await command(hub, "runtime.set_role_backend", {"role": "review", "backend": "claude"})
    new = await command(hub, "worker.register", {"kind": "review"})
    assert (old["backend"], new["backend"]) == ("codex", "claude")
    assert (await hub.worker(old["id"]))["backend"] == "codex"
    assert await hub.session_settings(new["id"]) == {"backend": "claude", "kind": "review", **OPUS, "new": True}
    # A reviewer does not move, and no caller starts one on the other account.
    for reviewer, backend in ((old, "claude"), (new, "codex")):
        with pytest.raises(HubError) as refused:
            await command(hub, "worker.select_backend", {"worker_id": reviewer["id"], "backend": backend})
        assert refused.value.code == "INVALID_INPUT" and "runtime.set_role_backend" in refused.value.message
    with pytest.raises(HubError) as refused:
        await command(hub, "worker.register", {"kind": "review", "backend": "codex"})
    assert refused.value.code == "INVALID_INPUT" and "role's backend" in refused.value.message
    # Workers follow their own choice, as before.
    assert (await command(hub, "worker.register"))["backend"] == "codex"


async def test_a_review_that_begins_after_the_choice_has_a_claude_reviewer_and_waits_with_claude(hub):
    run = await command(hub, "run.start")
    author = await claim(hub, await publish(hub, "Bound"), run)
    await machine(hub, await stage(hub, author))
    await choose_claude(hub, "review")
    await resolve_recruitment(hub, run["id"])
    # While Claude is held the review waits for it: no Codex reviewer takes it.
    assert await hub.hold_dispatch("claudeUsageLimit", "Limit reached", subject_id="turn") is True
    assert await hub.next_assignment(run["id"]) is None
    assert await hub.db.call(lambda c: c.execute("SELECT COUNT(*) FROM workers WHERE kind='review'").fetchone()[0]) == 0
    await command(hub, "run.resume", {"run_id": run["id"]})
    await hub.finish_dispatch_release()
    review = await hub.next_assignment(run["id"])
    reviewer = await hub.worker(review["worker_id"])
    assert (reviewer["kind"], reviewer["backend"]) == ("review", "claude")
    # It counts toward Claude's sessions, not Codex's.
    sessions = (await hub.backend_status())["sessions"]
    assert (sessions["codex"]["live"], sessions["claude"]["live"]) == (1, 1)


async def test_a_new_integrator_starts_on_its_roles_backend(hub):
    await choose_claude(hub, "integrator")
    integrator = await command(hub, "worker.register", {"kind": "integrator"})
    assert integrator["backend"] == "claude"
    assert await hub.session_settings(integrator["id"]) == {"backend": "claude", "kind": "integrator", **OPUS,
                                                            "new": True}


async def test_the_integrator_follows_its_roles_backend_at_once_between_turns(hub):
    integrator = await command(hub, "worker.register", {"kind": "integrator"})
    await bind(hub, integrator["id"], "thread-codex", {"model": "gpt-6-astra", "effort": "max"})
    await choose_claude(hub, "integrator")
    worker = await hub.worker(integrator["id"])
    assert (worker["backend"], worker["thread_id"]) == ("claude", None) and await requested(hub, worker["id"]) == []
    kinds = [event["kind"] for event in await hub.events(limit=1000) if event.get("worker_id") == integrator["id"]]
    assert kinds[-3:] == ["worker.backend_requested", "worker.conversation_released", "worker.backend_switched"]
    # And back; choosing the backend it is on ends no conversation.
    await bind(hub, integrator["id"], "thread-claude", OPUS)
    await command(hub, "runtime.set_role_backend", {"role": "integrator", "backend": "claude"})
    assert (await hub.worker(integrator["id"]))["thread_id"] == "thread-claude"
    await command(hub, "runtime.set_role_backend", {"role": "integrator", "backend": "codex"})
    worker = await hub.worker(integrator["id"])
    assert (worker["backend"], worker["thread_id"]) == ("codex", None)


async def test_an_integrator_in_a_turn_moves_when_its_next_batch_begins(hub):
    integrator = await command(hub, "worker.register", {"kind": "integrator"})
    await bind(hub, integrator["id"], "thread-codex", {"model": "gpt-6-astra", "effort": "max"})
    await hub.db.call(lambda c: c.execute("UPDATE workers SET active_attempt='running' WHERE id=?",
                                          (integrator["id"],)), write=True)
    # Its turn is not cut and the choice is not refused: it asks to move.
    chosen = await choose_claude(hub, "integrator")
    assert chosen["integrator"] == {"backend": "claude", "source": "operator"}
    worker = await hub.worker(integrator["id"])
    assert (worker["backend"], worker["thread_id"]) == ("codex", "thread-codex")
    assert await requested(hub, integrator["id"]) == ["claude"]
    # The turn ends; its next batch begins a new conversation, which is on Claude.
    await hub.db.call(lambda c: c.execute("UPDATE workers SET active_attempt=NULL WHERE id=?", (integrator["id"],)),
                      write=True)
    assert (await hub.worker(integrator["id"]))["backend"] == "codex"
    await hub.release_conversation(integrator["id"], "new_batch")
    worker = await hub.worker(integrator["id"])
    assert (worker["backend"], worker["thread_id"]) == ("claude", None) and await requested(hub, worker["id"]) == []
    assert await hub.session_settings(integrator["id"]) == {"backend": "claude", "kind": "integrator", **OPUS,
                                                            "new": True}
    # Choosing its own backend again withdraws a request that waits.
    await hub.db.call(lambda c: c.execute("UPDATE workers SET active_attempt='running' WHERE id=?",
                                          (integrator["id"],)), write=True)
    await command(hub, "runtime.set_role_backend", {"role": "integrator", "backend": "codex"})
    assert await requested(hub, integrator["id"]) == ["codex"]
    await command(hub, "runtime.set_role_backend", {"role": "integrator", "backend": "claude"})
    assert await requested(hub, integrator["id"]) == []


async def test_moving_the_integrator_itself_is_the_same_choice(hub):
    integrator = await command(hub, "worker.register", {"kind": "integrator"})
    await choose_model(hub, "integrator")
    moved = await command(hub, "worker.select_backend", {"worker_id": integrator["id"], "backend": "claude"})
    assert moved == {"worker_id": integrator["id"], "backend": "claude", "requested_backend": None}
    assert (await hub.backend_status())["role_backends"]["integrator"] == {"backend": "claude", "source": "operator"}
    await command(hub, "worker.select_backend", {"worker_id": integrator["id"], "backend": "codex"})
    assert (await hub.backend_status())["role_backends"]["integrator"] == {"backend": "codex", "source": "operator"}


async def test_the_dispatchers_model_on_claude_is_its_own_choice(hub):
    codex = {"model": "gpt-6.1-sol", "effort": "high", "source": "config"}
    assert await hub.decision_session("dispatcher") == {"backend": "codex", **codex}
    chosen = await command(hub, "runtime.set_decision_model", {"backend": "claude", **HAIKU})
    assert chosen == {**HAIKU, "source": "operator"}
    status = await hub.backend_status()
    # Codex's choice stands, and the decisions stay there until the role's backend is chosen.
    assert status["decision_model"] == codex and await hub.decision_preferences() == codex
    assert status["claude_decision_models"] == {"dispatcher": chosen,
                                                "waker": {"model": None, "effort": None, "source": None}}
    assert await hub.decision_session("dispatcher") == {"backend": "codex", **codex}
    for invalid in ({"backend": "claude", "model": "claude-haiku-5-5", "effort": "ultra"},  # Codex's alone.
                    {"backend": "claude", "model": "two words", "effort": "low"},
                    {"backend": "claude", "model": "claude-haiku-5-5"},
                    {"backend": "gemini", "model": "x", "effort": "low"}):
        with pytest.raises(HubError):
            await command(hub, "runtime.set_decision_model", invalid)
    with pytest.raises(HubError):
        await command(hub, "runtime.set_decision_model", {"backend": "claude", **HAIKU}, RUNNER)
    await command(hub, "runtime.set_role_backend", {"role": "dispatcher", "backend": "claude"})
    assert await hub.decision_session("dispatcher") == {"backend": "claude", **HAIKU, "source": "operator"}
    assert (await hub.backend_status())["decision_model"] == codex


async def test_decisions_run_on_the_dispatchers_account_and_are_charged_to_it(hub, monkeypatch):
    await two_workers(hub)  # A first turn's recruitment decision: the two-worker mode.
    await choose_claude(hub, "dispatcher")
    run = await command(hub, "run.start")
    await publish(hub, "Large task")
    attempt = await hub.next_assignment(run["id"])
    assert (await hub.worker(attempt["worker_id"]))["backend"] == "codex"
    await command(hub, "worker.bind_session", {"worker_id": attempt["worker_id"], "thread_id": "first-thread",
                  "codex_profile": hub.config.codex.model_dump(mode="json")}, RUNNER)
    await hub.ordinary_turn_completed(attempt["worker_id"], attempt["id"])
    # A Codex hold does not stop the decision about a Codex worker's task; a Claude hold does.
    assert await hub.hold_dispatch("usageLimitExceeded", "Codex limit", subject_id="turn") is True
    assert len(await hub.due_recruitment_intents(run["id"])) == 1
    assert await hub.hold_dispatch("claudeUsageLimit", "Limit reached", subject_id="turn") is True
    assert await hub.due_recruitment_intents(run["id"]) == []
    await command(hub, "run.resume", {"run_id": run["id"]})
    await hub.finish_dispatch_release()
    [intent] = await hub.due_recruitment_intents(run["id"])
    harness = Recording([ScriptedTurn([], usage={"totalTokens": 50, "lastTokenUsage": {"totalTokens": 50}},
                                      visible_output=json.dumps({"decision": False}))])
    runner = WorkerRunner(hub, lambda: harness)
    started = []
    original = runner._new_harness

    async def new_harness(backend="codex", **options):
        started.append((backend, options))
        return await original(backend, **options)
    monkeypatch.setattr(runner, "_new_harness", new_harness)
    await runner.run_helper(intent)
    assert started == [("claude", {**HAIKU, "decision": True})]
    [opened] = Recording.opened
    # A new conversation without tools, read-only, with the instructions Claude's answer tool needs.
    assert (opened["thread_id"], opened["tools"], opened["read_only"]) == (None, [], True)
    assert opened["instructions"] == CLAUDE_DECISION_INSTRUCTIONS
    record = await hub.run(run["id"])
    assert (record["codex_tokens_used"], record["claude_tokens_used"]) == (0, 50)


async def test_the_dispatcher_and_the_waker_show_the_account_their_decisions_run_on(hub):
    run = await command(hub, "run.start")
    await hub.db.call(lambda c: (hub._dispatcher(c), hub._waker(c)), write=True)

    async def backends():
        return await hub.db.call(lambda c: {row["kind"]: row["backend"] for row in c.execute(
            "SELECT kind,backend FROM workers WHERE kind IN ('dispatcher','waker')")})
    assert await backends() == {"dispatcher": "codex", "waker": "codex"}
    await choose_claude(hub, "dispatcher")
    assert await backends() == {"dispatcher": "claude", "waker": "codex"}
    await choose_claude(hub, "waker")
    assert await backends() == {"dispatcher": "claude", "waker": "claude"}
    assert run["state"] == "running"


async def test_the_wakers_decisions_wait_for_its_account(hub):
    run, _, _, _ = await subscribed_publication(hub)
    [intent] = await hub.due_wake_intents(run["id"])
    chosen = await command(hub, "runtime.set_waker_model", {"backend": "claude", **HAIKU})
    assert chosen == {**HAIKU, "source": "operator"}
    assert (await hub.backend_status())["waker_model"]["model"] == "gpt-6.1-terra"
    with pytest.raises(HubError):
        await command(hub, "runtime.set_waker_model", {"backend": "claude", "model": "claude-haiku-5-5", "effort": "ultra"})
    await command(hub, "runtime.set_role_backend", {"role": "waker", "backend": "claude"})
    assert await hub.decision_session("waker") == {"backend": "claude", **HAIKU, "source": "operator"}
    # Held with Claude now, not with Codex.
    assert await hub.hold_dispatch("usageLimitExceeded", "Codex limit", subject_id="turn") is True
    assert [item["id"] for item in await hub.due_wake_intents(run["id"])] == [intent["id"]]
    assert await hub.hold_dispatch("claudeUsageLimit", "Limit reached", subject_id="turn") is True
    assert await hub.due_wake_intents(run["id"]) == []


def test_each_backend_has_its_decision_instructions():
    assert decision_instructions("codex") == DECISION_INSTRUCTIONS
    claude = decision_instructions("claude")
    assert claude == CLAUDE_DECISION_INSTRUCTIONS != DECISION_INSTRUCTIONS
    # Claude Code takes the answer through its answer tool, so its instructions name that tool
    # and do not forbid tools; like Codex's, they name no TaskHub tool.
    assert "StructuredOutput tool" in claude and "use tools" not in claude and "taskhub_" not in claude
