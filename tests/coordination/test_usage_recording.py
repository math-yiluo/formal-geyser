"""How much of the agents' token usage is recorded: each sample as it comes, a turn's samples
when it ends, or none; and how the count goes on when recording resumes."""
from __future__ import annotations

import asyncio
from types import SimpleNamespace
from uuid import uuid4

import pytest
from pydantic import ValidationError

from formal_geyser.coordination.config import initialize
from formal_geyser.coordination.errors import HubError
from formal_geyser.coordination.hub import Hub
from formal_geyser.coordination.models import (
    Actor,
    Command,
    CoordinationConfig,
    ProjectConfig,
    Role,
)
from formal_geyser.coordination.runtime import (
    ScriptedAction,
    ScriptedHarness,
    ScriptedTurn,
    WorkerRunner,
)
from formal_geyser.coordination.runtime.helpers import DecisionTurn
from formal_geyser.coordination.runtime.runner import Activation
from tests.coordination.lifecycle_helpers import resolve_recruitment

OPERATOR, RUNNER = Actor(role=Role.OPERATOR), Actor(role=Role.RUNNER)
# Requests as (input, of it cached, output) tokens.
FIRST_TURN = [(20_000, 0, 500), (21_000, 20_000, 700), (22_500, 21_000, 300)]
SECOND_TURN = [(24_000, 22_500, 400), (25_000, 24_000, 600)]
THIRD_TURN = [(26_000, 25_000, 200)]


def samples(requests, before=()):
    """The cumulative usage samples of a conversation after each of `requests`, which follow the
    requests `before`."""
    total_input = sum(item[0] for item in before)
    total_cached = sum(item[1] for item in before)
    total_output = sum(item[2] for item in before)
    result = []
    for used, cached, output in requests:
        total_input, total_cached, total_output = total_input + used, total_cached + cached, total_output + output
        result.append({"totalTokens": total_input + total_output, "inputTokens": total_input,
                       "cachedInputTokens": total_cached, "outputTokens": total_output,
                       "lastTokenUsage": {"inputTokens": used, "cachedInputTokens": cached, "outputTokens": output,
                                          "totalTokens": used + output}})
    return result


def tokens(requests):
    return sum(used + output for used, _, output in requests)


class SampledHarness(ScriptedHarness):
    """A scripted turn that reports several usage samples, then looks at the ledger (`probe`)
    before its actions and its end."""

    def __init__(self, reported, actions=(), probe=None):
        super().__init__([ScriptedTurn(list(actions))])
        self.reported, self.probe, self.during = reported, probe, None

    async def run_turn(self, prompt, *, on_tool, on_usage, on_started):
        async def started(turn_id):
            await on_started(turn_id)
            for sample in self.reported:
                await on_usage(sample)
            if self.probe is not None:
                self.during = await self.probe()
        return await super().run_turn(prompt, on_tool=on_tool, on_usage=on_usage, on_started=started)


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
    recorded = []
    execute = hub.execute

    async def counted(sent, actor, **options):
        if sent.name in {"usage.record", "helper.usage"}:
            recorded.append(sent)
        return await execute(sent, actor, **options)
    hub.execute = counted
    harnesses = []
    runner = WorkerRunner(hub, lambda: harnesses.pop(0))

    async def activate(harness):
        """Run the next admitted activation with this harness, in the one runner of the project."""
        now[0] += 60_000
        await resolve_recruitment(hub, run["id"])  # The first turn's collaboration decision: no.
        assignment = await hub.next_assignment(run["id"])
        harnesses.append(harness)
        await runner.run_once(run["id"], assignment=assignment)
        return assignment
    try:
        yield SimpleNamespace(hub=hub, run=run, now=now, recorded=recorded, activate=activate, runner=runner)
    finally:
        await hub.close()


@pytest.fixture
def usage_taken_at_once(monkeypatch):
    """Each usage sample is taken from the queue, and its reminder prepared, before the scripted
    turn goes on (the runner takes samples beside the turn)."""
    queue = Activation._usage

    async def taken(self, sample):
        await queue(self, sample)
        await self.usage_writer
    monkeypatch.setattr(Activation, "_usage", taken)


async def ledger(hub, run):
    """What the ledger holds of usage: the run's tokens, and each turn's counts in order."""
    def read(c):
        turns = [dict(row) for row in c.execute(
            "SELECT u.start_total,u.end_total,u.first_input_tokens,u.first_cached_tokens,u.max_input_tokens,"
            "u.input_tokens,u.cached_tokens,u.output_tokens,u.requests FROM turn_intents t "
            "JOIN turn_usage_totals u ON u.intent_id=t.id ORDER BY t.created_at,t.rowid")]
        rows = {table: c.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                for table in ("usage_samples", "native_usage_samples")}
        return turns, rows
    turns, rows = await hub.db.read(read)
    current = await hub.run(run["id"])
    return SimpleNamespace(tokens=current["tokens_used"], uncertain=bool(current["usage_uncertain"]),
                           turns=turns, rows=rows)


async def test_the_mode_is_the_projects_unless_the_operator_chose(project):
    hub = project.hub
    assert await hub.usage_recording() == {"mode": "live", "source": "config", "configured": "live",
                                           "resumed_at": None}
    chosen = await command(hub, "runtime.set_usage_recording", {"mode": "turn"})
    assert (chosen["mode"], chosen["source"], chosen["configured"]) == ("turn", "operator", "live")
    assert (await hub.backend_status())["usage_recording"]["mode"] == "turn"
    assert (await command(hub, "runtime.set_usage_recording", {"mode": "off"}))["resumed_at"] is None
    # Back to project.toml's: recording resumed, and when is kept.
    project.now[0] += 5_000
    cleared = await command(hub, "runtime.set_usage_recording", {"mode": None})
    assert cleared == {"mode": "live", "source": "config", "configured": "live", "resumed_at": project.now[0]}
    for payload in ({"mode": "sometimes"}, {"mode": 1}, {"mode": ""}):
        with pytest.raises(HubError):
            await command(hub, "runtime.set_usage_recording", payload)
    with pytest.raises(HubError):
        await command(hub, "runtime.set_usage_recording", {"mode": "off"}, RUNNER)
    assert (await hub.usage_recording())["mode"] == "live"
    with pytest.raises(ValidationError):
        CoordinationConfig(usage_recording="never")


@pytest.mark.parametrize("mode", ["live", "turn"])
async def test_a_turn_recorded_at_its_end_has_the_numbers_of_one_recorded_as_it_went(
        project, usage_taken_at_once, mode):
    hub, run = project.hub, project.run
    await command(hub, "runtime.set_usage_recording", {"mode": mode})

    async def probe():
        return await ledger(hub, run)
    harness = SampledHarness(samples(FIRST_TURN), probe=probe)
    await project.activate(harness)
    if mode == "turn":
        # Nothing while the turn runs; one usage.record when it ends.
        assert harness.during.tokens == 0 and harness.during.rows == {"usage_samples": 0, "native_usage_samples": 0}
        assert [len(sent.payload["samples"]) for sent in project.recorded] == [3]
    else:
        assert harness.during.tokens == tokens(FIRST_TURN)
    after = await ledger(hub, run)
    assert after.tokens == tokens(FIRST_TURN) == 65_000 and not after.uncertain
    assert after.rows == {"usage_samples": 1, "native_usage_samples": 1}
    assert after.turns == [{"start_total": 0, "end_total": 65_000, "first_input_tokens": 20_000,
                            "first_cached_tokens": 0, "max_input_tokens": 22_500, "input_tokens": 63_500,
                            "cached_tokens": 41_000, "output_tokens": 1_500, "requests": 3}]
    # The next turn of the same conversation goes on from there in either mode.
    await project.activate(SampledHarness(samples(SECOND_TURN, FIRST_TURN)))
    later = await ledger(hub, run)
    assert later.tokens == tokens(FIRST_TURN) + tokens(SECOND_TURN)
    assert (later.turns[1]["start_total"], later.turns[1]["end_total"], later.turns[1]["requests"],
            later.turns[1]["first_input_tokens"]) == (65_000, 115_000, 2, 24_000)


async def test_nothing_is_recorded_while_recording_is_off(project):
    hub, run = project.hub, project.run
    await command(hub, "runtime.set_usage_recording", {"mode": "off"})
    await project.activate(SampledHarness(samples(FIRST_TURN)))
    after = await ledger(hub, run)
    assert project.recorded == [] and after.tokens == 0 and not after.uncertain
    assert after.rows == {"usage_samples": 0, "native_usage_samples": 0}
    [turn] = after.turns  # The turn itself is kept, without counts.
    assert (turn["start_total"], turn["end_total"], turn["requests"], turn["first_input_tokens"]) == (0, 0, None, None)
    state = await hub.db.read(lambda c: [row["state"] for row in c.execute("SELECT state FROM turn_intents")])
    assert state == ["completed"]


async def test_a_turn_that_kept_a_full_record_of_samples_records_it_before_its_end(
        project, usage_taken_at_once, monkeypatch):
    from formal_geyser.coordination.runtime import runner as runner_module
    monkeypatch.setattr(runner_module, "USAGE_BATCH", 2)
    hub, run = project.hub, project.run
    await command(hub, "runtime.set_usage_recording", {"mode": "turn"})

    async def probe():
        return await ledger(hub, run)
    harness = SampledHarness(samples(FIRST_TURN), probe=probe)
    await project.activate(harness)
    # Two of the three went when two were kept, the third at the end.
    assert harness.during.tokens == tokens(FIRST_TURN[:2])
    assert [len(sent.payload["samples"]) for sent in project.recorded] == [2, 1]
    assert (await ledger(hub, run)).turns[0]["requests"] == 3


@pytest.mark.parametrize("switch_to", ["live", "off"])
async def test_a_change_of_mode_reaches_a_running_turn(project, usage_taken_at_once, switch_to):
    """Every running turn follows the mode the runner last read: samples kept for the end are
    recorded with the next one when recording is live again, and dropped when it goes off."""
    hub, run = project.hub, project.run
    await command(hub, "runtime.set_usage_recording", {"mode": "turn"})
    reported = samples(FIRST_TURN)

    class Switching(SampledHarness):
        async def run_turn(self, prompt, *, on_tool, on_usage, on_started):
            async def started(turn_id):
                await on_started(turn_id)
                await on_usage(reported[0])
                # As another activation that begins after the operator's change would leave it.
                await command(hub, "runtime.set_usage_recording", {"mode": switch_to})
                assert await project.runner._read_usage_recording() == switch_to
                await on_usage(reported[1])
                self.during = await ledger(hub, run)
                await on_usage(reported[2])
            return await ScriptedHarness.run_turn(self, prompt, on_tool=on_tool, on_usage=on_usage, on_started=started)
    harness = Switching([])
    await project.activate(harness)
    after = await ledger(hub, run)
    if switch_to == "live":
        assert harness.during.tokens == tokens(FIRST_TURN[:2])
        assert [len(sent.payload["samples"]) for sent in project.recorded] == [2, 1]
        assert after.tokens == tokens(FIRST_TURN)
    else:
        assert project.recorded == [] and after.tokens == 0 and not after.uncertain


async def test_a_mode_read_earlier_does_not_replace_one_read_later(project):
    runner, release = project.runner, asyncio.Event()

    async def slow():
        await release.wait()
        return {"mode": "live"}

    async def quick():
        return {"mode": "off"}
    project.hub.usage_recording = slow
    earlier = asyncio.create_task(runner._read_usage_recording())
    await asyncio.sleep(0)
    project.hub.usage_recording = quick
    assert await runner._read_usage_recording() == "off"
    release.set()
    assert await earlier == "off" and runner.usage_recording == "off"


async def test_samples_given_up_at_the_end_of_a_turn_are_held_even_if_recording_went_off(project, monkeypatch):
    """A usage.record that was being sent when the wait for it ended is lost usage, whatever
    the mode is by then; under `off` alone there is nothing to lose."""
    hub, run = project.hub, project.run
    flush = Activation._flush_usage

    async def impatient(self, timeout=0.2):
        await flush(self, 0.2)
    monkeypatch.setattr(Activation, "_flush_usage", impatient)
    execute, stuck = hub.execute, asyncio.Event()

    async def congested(sent, actor, **options):
        if sent.name == "usage.record":
            await stuck.wait()
        return await execute(sent, actor, **options)
    hub.execute = congested

    class Leaving(SampledHarness):
        async def run_turn(self, prompt, *, on_tool, on_usage, on_started):
            async def started(turn_id):
                await on_started(turn_id)
                await on_usage(self.reported[0])
                await asyncio.sleep(0)
                project.runner.usage_recording = "off"
            return await ScriptedHarness.run_turn(self, prompt, on_tool=on_tool, on_usage=on_usage, on_started=started)
    await project.activate(Leaving(samples(FIRST_TURN)))
    assert (await ledger(hub, run)).uncertain


@pytest.mark.parametrize("mode", ["turn", "off"])
async def test_a_context_past_its_limit_asks_for_a_rotation_in_every_mode(project, usage_taken_at_once, mode):
    hub = project.hub
    await command(hub, "runtime.set_rotation_mode", {"mode": "aggressive"})
    await command(hub, "runtime.set_usage_recording", {"mode": mode})
    action = [ScriptedAction("taskhub_actions", {})]
    # The conversation begins at 20k. At 125k it is past Codex's 100k and has grown by 105k.
    await project.activate(SampledHarness(samples([(20_000, 0, 500)])))
    grown = SampledHarness(samples([(125_000, 20_000, 500)], [(20_000, 0, 500)]), actions=action)
    await project.activate(grown)
    assert "past 100000 tokens" in grown.results[0]["rotation_notice"]
    [requested] = await hub.db.read(lambda c: [dict(row) for row in c.execute("SELECT * FROM rotations")])
    assert (requested["reason"], requested["state"], requested["context_tokens"]) == ("context", "requested", 125_000)


@pytest.mark.parametrize("mode", ["turn", "off"])
async def test_a_conversation_that_begins_large_does_not_rotate_at_once_in_any_mode(
        project, usage_taken_at_once, mode):
    """Its first request is known to the runner alone: no turn of it has one recorded yet."""
    hub = project.hub
    await command(hub, "runtime.set_rotation_mode", {"mode": "aggressive"})
    await command(hub, "runtime.set_usage_recording", {"mode": mode})
    action = [ScriptedAction("taskhub_actions", {})]
    large = [(125_000, 0, 500), (130_000, 125_000, 500)]
    first = SampledHarness(samples(large), actions=action)
    await project.activate(first)
    assert "rotation_notice" not in first.results[0]
    assert await hub.db.read(lambda c: c.execute("SELECT COUNT(*) FROM rotations").fetchone()[0]) == 0
    # 50k more than it began with: now it is asked.
    later = SampledHarness(samples([(175_000, 130_000, 500)], large), actions=action)
    await project.activate(later)
    assert "past 100000 tokens" in later.results[0]["rotation_notice"]


async def test_the_recorded_start_is_not_taken_for_larger_than_what_the_runner_saw(project):
    """After recording was off, the first request a conversation has on record may be a late one."""
    hub = project.hub
    await command(hub, "runtime.set_rotation_mode", {"mode": "aggressive"})
    assignment = await project.activate(SampledHarness(samples([(120_000, 0, 500)])))
    worker = await hub.worker(assignment["worker_id"])
    # Recorded: it began at 120k. At 150k it has not grown by 50k; the runner saw it begin at 90k.
    # In a project that always recorded as it went, the record alone counts, as it always did.
    assert await hub.request_rotation(worker["id"], worker["thread_id"], 150_000, None) is None
    assert await hub.request_rotation(worker["id"], worker["thread_id"], 150_000, None, start_tokens=90_000) is None
    await command(hub, "runtime.set_usage_recording", {"mode": "live"})  # The operator has chosen once.
    assert await hub.request_rotation(worker["id"], worker["thread_id"], 150_000, None, start_tokens=130_000) is None
    asked = await hub.request_rotation(worker["id"], worker["thread_id"], 150_000, None, start_tokens=90_000)
    assert asked["context_tokens"] == 150_000


async def test_recording_goes_on_from_the_first_sample_after_it_was_off(project):
    hub, run = project.hub, project.run
    await command(hub, "runtime.set_usage_recording", {"mode": "off"})
    await project.activate(SampledHarness(samples(FIRST_TURN)))  # The conversation's first turn: unrecorded.
    resumed = await command(hub, "runtime.set_usage_recording", {"mode": "live"})
    assert resumed["resumed_at"] == project.now[0]
    await project.activate(SampledHarness(samples(SECOND_TURN, FIRST_TURN)))
    after = await ledger(hub, run)
    # Only the second turn's two requests are charged, and they are that turn's.
    assert after.tokens == tokens(SECOND_TURN) == 50_000 and not after.uncertain
    assert (after.turns[1]["input_tokens"], after.turns[1]["cached_tokens"], after.turns[1]["output_tokens"],
            after.turns[1]["requests"], after.turns[1]["first_input_tokens"]) == (49_000, 46_500, 1_000, 2, 24_000)
    # Off again for a turn, then on: the count continues from the sample before the gap.
    await command(hub, "runtime.set_usage_recording", {"mode": "off"})
    quiet = FIRST_TURN + SECOND_TURN
    await project.activate(SampledHarness(samples([(27_000, 25_000, 100)], quiet)))
    await command(hub, "runtime.set_usage_recording", {"mode": "turn"})
    await project.activate(SampledHarness(samples(THIRD_TURN, quiet + [(27_000, 25_000, 100)])))
    last = await ledger(hub, run)
    assert last.tokens == tokens(SECOND_TURN) + tokens(THIRD_TURN) and not last.uncertain
    assert (last.turns[3]["input_tokens"], last.turns[3]["requests"]) == (26_000, 1)


async def test_a_conversation_begun_after_recording_resumed_is_counted_whole(project):
    """Its first recorded sample is charged with all of its total, as it is where recording was
    never off: here that sample is the third request's, the first two having gone unreported."""
    hub, run = project.hub, project.run
    await command(hub, "runtime.set_usage_recording", {"mode": "off"})
    await command(hub, "runtime.set_usage_recording", {"mode": "turn"})
    await project.activate(SampledHarness(samples(FIRST_TURN)[2:]))
    after = await ledger(hub, run)
    assert after.tokens == tokens(FIRST_TURN) and after.turns[0]["requests"] == 1


async def test_a_repeated_sample_after_recording_resumed_adds_nothing(project):
    hub, run = project.hub, project.run
    await command(hub, "runtime.set_usage_recording", {"mode": "live"})
    await project.activate(SampledHarness(samples(FIRST_TURN)))
    await command(hub, "runtime.set_usage_recording", {"mode": "off"})
    await project.activate(SampledHarness(samples(SECOND_TURN, FIRST_TURN)))  # Unrecorded.
    await command(hub, "runtime.set_usage_recording", {"mode": "live"})
    quiet = FIRST_TURN + SECOND_TURN
    # The conversation's last recorded sample again, then one new request.
    await project.activate(SampledHarness(samples(FIRST_TURN)[2:] + samples(THIRD_TURN, quiet)))
    after = await ledger(hub, run)
    assert after.tokens == tokens(FIRST_TURN) + tokens(THIRD_TURN) and not after.uncertain
    assert (after.turns[2]["input_tokens"], after.turns[2]["output_tokens"], after.turns[2]["requests"]) == (26_000, 200, 1)


async def test_a_mode_changed_in_project_toml_is_noticed_at_startup(tmp_path):
    initialize(tmp_path, ProjectConfig(coordination=CoordinationConfig(usage_recording="off")))
    path = tmp_path / "project.toml"
    assert 'usage_recording = "off"' in path.read_text(encoding="utf-8")
    hub = Hub(tmp_path)
    try:
        assert await hub.usage_recording() == {"mode": "off", "source": "config", "configured": "off",
                                               "resumed_at": None}
    finally:
        await hub.close()
    path.write_text(path.read_text(encoding="utf-8").replace('usage_recording = "off"', 'usage_recording = "turn"'),
                    encoding="utf-8")
    hub = Hub(tmp_path)
    hub.clock = lambda: 1_800_000_000_000
    try:
        assert await hub.usage_recording() == {"mode": "turn", "source": "config", "configured": "turn",
                                               "resumed_at": 1_800_000_000_000}
    finally:
        await hub.close()


@pytest.mark.parametrize(("mode", "sent"), [("live", 1), ("turn", 1), ("off", 0)])
async def test_a_decisions_usage_is_recorded_unless_recording_is_off(mode, sent):
    commands = []

    async def record(name, payload, **options):
        commands.append((name, payload["delta_tokens"]))
        return {}

    async def emit(event, **fields):
        return None
    runner = SimpleNamespace(hub=None, usage_recording=mode, _command=record, activity=SimpleNamespace(emit=emit))
    turn = DecisionTurn(runner, {"id": "helper-1", "source_worker_id": "worker-1", "run_id": "run-1", "kind": "wake"})
    turn.session = SimpleNamespace(thread_id="thread-1")
    first, second = samples([(1_000, 0, 50), (1_200, 1_000, 30)])
    await turn._usage(first)
    assert commands == [("helper.usage", 1_050)] * sent and not turn.accounting_uncertain
    # Recording is live again within the decision: its next request alone is charged.
    runner.usage_recording = "live"
    await turn._usage(second)
    assert commands[sent:] == [("helper.usage", 1_230)] and not turn.accounting_uncertain
