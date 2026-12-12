"""How many workers an ordinary task may have: the single-worker mode, the default, recruits no
second worker; the two-worker mode recruits once, after the first executor's first turn."""
from __future__ import annotations

import json
import tomllib

import httpx
import pytest
from pydantic import ValidationError

from formal_geyser.coordination.api import create_app
from formal_geyser.coordination.config import initialize
from formal_geyser.coordination.errors import HubError
from formal_geyser.coordination.hub import Hub
from formal_geyser.coordination.models import Actor, Command, ProjectConfig, Role
from formal_geyser.coordination.plugins import GeneralPlugin
from formal_geyser.coordination.runtime import (
    ScriptedAction,
    ScriptedHarness,
    ScriptedTurn,
    WorkerRunner,
)
from formal_geyser.coordination.runtime.actions import ActionCatalog, ActionError
from formal_geyser.coordination.runtime.instructions import (
    GUIDE_DIRECTORY,
    guide_texts,
    standing_guides,
)
from formal_geyser.coordination.runtime.tools import PAUSE_RECRUITMENT, operation_tools
from formal_geyser.plugin import LeanPlugin
from tests.coordination.lifecycle_helpers import start_helper, two_workers
from tests.coordination.test_lifecycle_repairs import claim, command

OPERATOR, RUNNER = Actor(role=Role.OPERATOR), Actor(role=Role.RUNNER)
RECRUITING_WORDS = ("collaborator", "recruit", "invitation", "second executor", "second worker")


@pytest.fixture
async def project(tmp_path):
    initialize(tmp_path, ProjectConfig())
    hub = Hub(tmp_path)
    try:
        yield hub
    finally:
        await hub.close()


async def first_turn(hub, title="A task", objective="Prove the bound."):
    """A task, and its first executor's first turn ended: where a recruitment decision would come."""
    task = await command(hub, "task.publish", {"contract": {"title": title, "objective": objective}})
    runs = [run for run in await hub.list_runs() if run["state"] == "running"]
    run = runs[-1] if runs else await command(hub, "run.start")
    attempt = await claim(hub, task, run)
    await hub.ordinary_turn_completed(attempt["worker_id"], attempt["id"])
    return task, run, attempt


async def recruitment(hub, task_id):
    return (await hub.task(task_id))["collaboration"]["recruitment"]


async def recruitment_helpers(hub):
    return await hub.db.call(lambda c: [dict(row) for row in c.execute(
        "SELECT id,state,reason,source_task_id FROM helper_intents WHERE kind='recruitment' ORDER BY created_at")])


# -- The setting ----------------------------------------------------------------------------------

def test_the_default_is_single_worker_and_project_toml_may_choose(tmp_path):
    assert ProjectConfig().team_mode == "single-worker"
    assert ProjectConfig(team_mode="two-worker").team_mode == "two-worker"
    with pytest.raises(ValidationError):
        ProjectConfig(team_mode="pair")
    # A new project's file names the mode; a file written before it had none reads as the default.
    initialize(tmp_path / "new", ProjectConfig())
    assert tomllib.loads((tmp_path / "new" / "project.toml").read_text(encoding="utf-8"))["team_mode"] == "single-worker"
    assert ProjectConfig.model_validate({"name": "Older project"}).team_mode == "single-worker"


async def test_the_operator_chooses_the_mode_and_null_returns_to_the_projects(project):
    hub = project
    assert await hub.team_mode() == {"mode": "single-worker", "source": "config", "configured": "single-worker"}
    assert (await hub.backend_status())["team_mode"]["mode"] == "single-worker"
    chosen = await command(hub, "runtime.set_team_mode", {"mode": "two-worker"})
    assert chosen["mode"] == "two-worker" and chosen["source"] == "operator" and chosen["closed"] == 0
    assert (await hub.backend_status())["team_mode"] == {"mode": "two-worker", "source": "operator",
                                                          "configured": "single-worker"}
    stored = await hub.db.call(lambda c: dict(c.execute("SELECT mode FROM team_mode_preferences").fetchone()))
    assert stored == {"mode": "two-worker"}
    events = await hub.db.call(lambda c: [json.loads(row[0]) for row in c.execute(
        "SELECT payload_json FROM events WHERE kind='runtime.team_mode_selected'")])
    assert events == [{"mode": "two-worker", "in_force": "two-worker", "closed": 0, "task_ids": []}]
    assert (await command(hub, "runtime.set_team_mode", {"mode": None}))["source"] == "config"
    assert (await hub.team_mode())["mode"] == "single-worker"
    with pytest.raises(HubError) as invalid:
        await command(hub, "runtime.set_team_mode", {"mode": "pair"})
    assert invalid.value.code == "INVALID_INPUT"
    with pytest.raises(HubError) as forbidden:
        await command(hub, "runtime.set_team_mode", {"mode": "two-worker"}, RUNNER)
    assert forbidden.value.code == "FORBIDDEN"


async def test_project_toml_sets_the_mode_and_the_operators_choice_survives_a_restart(tmp_path):
    initialize(tmp_path, ProjectConfig(team_mode="two-worker"))
    hub = Hub(tmp_path)
    try:
        assert await hub.team_mode() == {"mode": "two-worker", "source": "config", "configured": "two-worker"}
        await command(hub, "runtime.set_team_mode", {"mode": "single-worker"})
    finally:
        await hub.close()
    hub = Hub(tmp_path)
    try:
        assert (await hub.team_mode())["mode"] == "single-worker"
    finally:
        await hub.close()


# -- Single-worker: no recruiting inquiry ---------------------------------------------------------

async def test_single_worker_asks_no_decision_and_offers_no_place(project):
    hub = project
    task, run, attempt = await first_turn(hub)
    assert await recruitment_helpers(hub) == []
    assert await hub.due_recruitment_intents(run["id"]) == []
    lifecycle = await recruitment(hub, task["id"])
    assert lifecycle["recruitment_decision"] == "cancelled" and lifecycle["opportunity_state"] == "cancelled"
    assert lifecycle["closed_reason"] == "single_worker"
    # The worker goes on with its task at once: nothing is decided first.
    resumed = await hub.next_assignment(run["id"])
    assert resumed["worker_id"] == attempt["worker_id"] and resumed["task_id"] == task["id"]
    assert await hub.db.call(lambda c: hub._opportunities(c)) == []
    # Nothing was sent that a worker would hear of.
    kinds = await hub.db.call(lambda c: [row[0] for row in c.execute(
        "SELECT kind FROM events WHERE task_id=? AND kind LIKE 'recruitment.%'", (task["id"],))])
    assert kinds == []
    # No second worker can be placed in it, not even by the operator.
    newcomer = await command(hub, "worker.register")
    with pytest.raises(HubError) as closed:
        await command(hub, "task.join", {"task_id": task["id"], "revision": task["revision"],
                                         "worker_id": newcomer["id"], "run_id": run["id"], "plan": "Help."})
    assert closed.value.code == "RECRUITMENT_CLOSED"


async def test_a_carried_task_that_speaks_of_a_second_worker_runs_alone(project):
    hub = project
    task, run, attempt = await first_turn(hub, "Carried from an earlier instance", (
        "Worker 12 proves the first half; a second worker, recruited after the first turn, takes the "
        "second half. Edit the collaborator invitation if the split changes."))
    assert await recruitment_helpers(hub) == []
    assert (await recruitment(hub, task["id"]))["closed_reason"] == "single_worker"
    resumed = await hub.next_assignment(run["id"])
    assert resumed["worker_id"] == attempt["worker_id"]


# -- Two-worker: the present behaviour -------------------------------------------------------------

async def test_two_worker_recruits_as_before(project):
    hub = project
    await two_workers(hub)
    task, run, attempt = await first_turn(hub)
    [intent] = await hub.due_recruitment_intents(run["id"])
    assert intent["source_task_id"] == task["id"] and intent["state"] == "prepared"
    # The first executor waits for its task's decision before it goes on.
    assert await hub.next_assignment(run["id"]) is None
    await start_helper(hub, intent["id"], "recruitment-thread")
    await hub.decide_recruitment(intent["id"], True, "Prove the second half independently.")
    lifecycle = await recruitment(hub, task["id"])
    assert lifecycle["recruitment_decision"] == "yes" and lifecycle["opportunity_state"] == "open"
    [opportunity] = await hub.db.call(lambda c: hub._opportunities(c))
    assert opportunity["opportunity"] == "collaborator" and opportunity["invitation"]
    # The collaborator place gets a worker as a task's first place does.
    first = await hub.next_assignment(run["id"])
    second = await hub.next_assignment(run["id"])
    assignments = {first["worker_id"], second["worker_id"]}
    assert attempt["worker_id"] in assignments and len(assignments) == 2
    executors = [member for member in (await hub.task(task["id"]))["collaboration"]["members"] if member["executor"]]
    assert len(executors) == 2


# -- Changing the mode while a run goes on ----------------------------------------------------------

async def test_single_worker_closes_open_inquiries_and_keeps_formed_pairs(project):
    hub = project
    await two_workers(hub)
    paired, run, _ = await first_turn(hub, "Already a pair")
    [intent] = await hub.due_recruitment_intents(run["id"])
    await hub.decide_recruitment(intent["id"], True, "Take the second half.")
    collaborator = await claim(hub, paired, run, plan="Take the second half.")
    advertised, _, _ = await first_turn(hub, "An open place")
    [intent] = await hub.due_recruitment_intents(run["id"])
    await hub.decide_recruitment(intent["id"], True, "Take the other part.")
    pending, _, _ = await first_turn(hub, "A decision not yet made")
    [prepared] = await hub.due_recruitment_intents(run["id"])
    assert prepared["source_task_id"] == pending["id"]
    untouched = await command(hub, "task.publish", {"contract": {"title": "No first turn yet", "objective": "Later."}})
    closed = await command(hub, "runtime.set_team_mode", {"mode": "single-worker"})
    assert set(closed["closed_task_ids"]) == {advertised["id"], pending["id"]} and closed["closed"] == 2
    for task_id in (advertised["id"], pending["id"]):
        lifecycle = await recruitment(hub, task_id)
        assert lifecycle["opportunity_state"] == "cancelled" and lifecycle["closed_reason"] == "single_worker"
    assert (await hub.db.call(lambda c: hub._helper(c, prepared["id"])))["state"] == "cancelled"
    assert not [item for item in await hub.db.call(lambda c: hub._opportunities(c))
                if item["opportunity"] == "collaborator"]
    # The pair keeps both executors; a task whose first turn has not ended keeps its pending
    # recruitment, which that turn settles under the mode then in force.
    executors = [member["worker_id"] for member in (await hub.task(paired["id"]))["collaboration"]["members"]
                 if member["executor"] and member["membership_state"] == "member"]
    assert collaborator["worker_id"] in executors and len(executors) == 2
    assert (await recruitment(hub, paired["id"]))["opportunity_state"] == "consumed"
    assert (await hub.db.call(lambda c: hub._lifecycle(c, untouched["id"])))["recruitment_decision"] == "pending"
    # Back to two-worker: nothing closed reopens, and the next first turn is decided again.
    await two_workers(hub)
    assert (await recruitment(hub, advertised["id"]))["opportunity_state"] == "cancelled"
    later, _, _ = await first_turn(hub, "After the change back")
    assert [item["source_task_id"] for item in await hub.due_recruitment_intents(run["id"])] == [later["id"]]


async def test_a_decision_running_when_single_worker_begins_opens_nothing(project):
    hub = project
    await two_workers(hub)
    task, run, _ = await first_turn(hub)
    [intent] = await hub.due_recruitment_intents(run["id"])
    await start_helper(hub, intent["id"], "recruitment-under-way")
    await command(hub, "runtime.set_team_mode", {"mode": "single-worker"})
    # Its runner sees the place cancelled and stops it (as for a pause); an answer it already had
    # is committed without opening a place.
    runner = WorkerRunner(hub, lambda: ScriptedHarness([]))
    assert await runner._helper_cancellation(intent) == "single_worker"
    await command(hub, "helper.result", {"intent_id": intent["id"], "process_quiet": True,
                                         "result": {"decision": {"decision": True}}}, RUNNER)
    await hub.decide_recruitment(intent["id"], True, "Obsolete.")
    lifecycle = await recruitment(hub, task["id"])
    assert lifecycle["opportunity_state"] == "cancelled" and lifecycle["recruitment_decision"] == "cancelled"
    decided = await hub.db.call(lambda c: dict(c.execute(
        "SELECT payload_json,task_id,worker_id FROM events WHERE kind='recruitment.decided'").fetchone()))
    assert json.loads(decided["payload_json"])["applied"] is False
    # Recorded apart from the task, so that none of its workers is told of a recruitment.
    assert decided["task_id"] is None and decided["worker_id"] is None


async def test_a_start_in_single_worker_closes_what_the_two_worker_mode_left_open(tmp_path):
    initialize(tmp_path, ProjectConfig())
    hub = Hub(tmp_path)
    try:
        await two_workers(hub)
        task, run, _ = await first_turn(hub)
        [intent] = await hub.due_recruitment_intents(run["id"])
        await hub.decide_recruitment(intent["id"], True, "Take the other part.")
        # The operator's choice is withdrawn: project.toml's single-worker holds from the next start.
        await hub.db.call(lambda c: c.execute("DELETE FROM team_mode_preferences"), write=True)
    finally:
        await hub.close()
    hub = Hub(tmp_path)
    try:
        assert (await recruitment(hub, task["id"]))["opportunity_state"] == "cancelled"
        applied = await hub.db.call(lambda c: json.loads(c.execute(
            "SELECT payload_json FROM events WHERE kind='runtime.team_mode_applied'").fetchone()[0]))
        assert applied == {"mode": "single-worker", "closed": 1, "task_ids": [task["id"]]}
    finally:
        await hub.close()


# -- What the roles are given ----------------------------------------------------------------------

def test_the_operations_offered_in_each_mode():
    catalog = ActionCatalog(operation_tools())
    single, two = catalog.cheat_sheet("worker", "single-worker"), catalog.cheat_sheet("worker", "two-worker")
    for operation in ("invitation_update", "invitation_withdraw"):
        assert f"- {operation}(" in two and f"- {operation}(" not in single
        with pytest.raises(ActionError) as refused:
            catalog.resolve(operation, {"task_id": "Task 1", "revision": 1, "invitation": "x"},
                            capability="worker", team_mode="single-worker")
        assert refused.value.code == "OPERATION_NOT_ALLOWED"
        listed = catalog.describe(capability="worker", team_mode="single-worker")["operations"]
        assert operation not in {item["operation"] for item in listed}
    # Everything else is the same in both modes, invite_back and completion feedback included.
    assert {line for line in two.splitlines() if "invitation_" not in line} == set(single.splitlines())
    assert "- invite_back(" in single and "- completion_feedback(" in single
    # The pause schema speaks of recruitment only in the two-worker mode.
    pause = {mode: catalog.describe(capability="worker", operation="pause", team_mode=mode)
             ["inputSchema"]["properties"]["predicate"]["description"] for mode in ("single-worker", "two-worker")}
    assert PAUSE_RECRUITMENT in pause["two-worker"] and "recruit" not in pause["single-worker"]
    assert pause["single-worker"].endswith("Pausing keeps membership and context.")
    # Reviewers never had them; their operations do not change with the mode.
    assert catalog.cheat_sheet("reviewer", "single-worker") == catalog.cheat_sheet("reviewer", "two-worker")
    assert catalog.cheat_sheet("message_only", "single-worker") == catalog.cheat_sheet("message_only", "two-worker")


@pytest.mark.parametrize("plugin", [GeneralPlugin(), LeanPlugin()])
def test_the_guides_in_each_mode(plugin):
    single = guide_texts(plugin, review=False, team_mode="single-worker")
    two = guide_texts(plugin, review=False, team_mode="two-worker")
    assert set(single) == set(two)
    for name in single:
        assert "<!--" not in single[name] and "<!--" not in two[name]
    operations = single["worker-operations.md"].lower()
    for word in RECRUITING_WORDS:
        assert word not in operations, word
    # Words, whatever the line breaks: the paragraphs may be wrapped anew.
    words = {mode: " ".join(texts["worker-operations.md"].split()) for mode, texts in
             (("single-worker", single), ("two-worker", two))}
    assert "one initial executor and one recruited collaborator" in words["two-worker"]
    assert "with `publish`, the collaborator invitation, or the coauthors" in words["two-worker"]
    assert "with `publish` or the coauthors of a submission" in words["single-worker"]
    # The required guides are the same in both modes, so is what reviewers read.
    assert standing_guides(plugin, review=False, team_mode="single-worker") == standing_guides(
        plugin, review=False, team_mode="two-worker")
    assert guide_texts(plugin, review=True, team_mode="single-worker")["review.md"] == guide_texts(
        plugin, review=True, team_mode="two-worker")["review.md"]


class Recording(ScriptedHarness):
    def __init__(self, turns):
        super().__init__(turns)
        self.instructions = []

    async def open(self, **options):
        self.instructions.append(options["instructions"])
        return await super().open(**options)


@pytest.mark.parametrize("mode", ["single-worker", "two-worker"])
async def test_an_activation_is_given_its_modes_operations_and_guide(project, mode):
    hub = project
    if mode == "two-worker":
        await two_workers(hub)
    await command(hub, "task.publish", {"contract": {"title": "A task", "objective": "Prove the bound."}})
    run = await command(hub, "run.start")
    assignment = await hub.next_assignment(run["id"])
    ask = ScriptedAction("taskhub_actions", {"operation": "invitation_withdraw"})
    harness = Recording([ScriptedTurn([ask])])
    await WorkerRunner(hub, lambda: harness).run_once(run["id"], assignment=assignment)
    [instructions] = harness.instructions
    assert ("- invitation_update(" in instructions) == (mode == "two-worker")
    assert ("collaborator" in instructions) == (mode == "two-worker")
    guide = (hub.workspace(assignment["worker_id"]) / GUIDE_DIRECTORY / "worker-operations.md").read_text(encoding="utf-8")
    assert ("recruited collaborator" in guide) == (mode == "two-worker")
    answer = harness.results[0]
    if mode == "two-worker":
        assert answer["operation"] == "invitation_withdraw"
    else:
        assert answer["code"] == "OPERATION_NOT_ALLOWED"


async def test_an_invitation_call_in_single_worker_is_refused_before_it_reaches_taskhub(project):
    hub = project
    task, run, attempt = await first_turn(hub)
    resumed = await hub.next_assignment(run["id"])
    call = ScriptedAction("taskhub_call", {"operation": "invitation_update", "arguments": {
        "task_id": task["id"], "revision": 1, "invitation": "Join me."}})
    harness = Recording([ScriptedTurn([call])])
    await WorkerRunner(hub, lambda: harness).run_once(run["id"], assignment=resumed)
    assert harness.results[0]["code"] == "OPERATION_NOT_ALLOWED"
    assert (await recruitment(hub, task["id"]))["invitation"] == ""
    # TaskHub itself has no open place to edit either.
    with pytest.raises(HubError) as closed:
        await command(hub, "task.invitation.update", {"task_id": task["id"], "revision": 1,
                                                      "invitation": "Join me."})
    assert closed.value.code == "RECRUITMENT_CLOSED"


# -- From the dashboard and the command line to TaskHub ---------------------------------------------

def test_the_command_line_chooses_the_mode_or_returns_to_the_projects(tmp_path, monkeypatch):
    from typer.testing import CliRunner

    from formal_geyser.coordination.cli import app

    calls = []

    def capture(ctx, name, payload, **kwargs):
        calls.append((name, payload))
        return {}

    monkeypatch.setattr("formal_geyser.coordination.cli._command", capture)
    prefix = ["--project", str(tmp_path), "backend", "team-mode"]
    for mode in ("two-worker", "project"):
        result = CliRunner().invoke(app, [*prefix, mode])
        assert result.exit_code == 0, result.output
    assert calls == [("runtime.set_team_mode", {"mode": "two-worker"}), ("runtime.set_team_mode", {"mode": None})]


async def test_the_dashboards_setting_reaches_taskhub_through_the_api(tmp_path):
    initialize(tmp_path, ProjectConfig())
    app = create_app(tmp_path)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as client:
            status = (await client.get("/v1/runtime/backend")).json()
            assert status["team_mode"]["mode"] == "single-worker"
            assert (await client.get("/v1/overview")).json()["team_mode"] == "single-worker"
            sent = await client.post("/v1/commands", json=Command(
                name="runtime.set_team_mode", key="team-mode-1", payload={"mode": "two-worker"}).model_dump(mode="json"))
            assert sent.status_code == 200 and sent.json()["mode"] == "two-worker"
            assert (await client.get("/v1/runtime/backend")).json()["team_mode"]["source"] == "operator"
            assert (await client.get("/v1/overview")).json()["team_mode"] == "two-worker"
