"""The Integrator's batch calls run in a pool of their own, so a Library view never waits
behind a freeze. No model runs."""
from __future__ import annotations

import asyncio
import threading

import pytest

from formal_geyser.coordination import pools
from formal_geyser.coordination.batch_integration import BATCH_DELAY_MS
from formal_geyser.coordination.models import Actor, Role
from tests.coordination.publication_helpers import new_hub
from tests.coordination.test_collaborative_core import command, quiet, start, worker_actor
from tests.coordination.test_integrator_batches import choose, ready

BATCH_CALLS = {"_batch_source_tree", "prepare", "resolve", "finalize", "verify_publication"}


@pytest.fixture
async def batch_case(tmp_path):
    hub = await new_hub(tmp_path)
    now = [1_800_000_000_000]
    hub.clock = lambda: now[0]
    await hub.db.call(hub._enable_integrator, write=True)
    run = await start(hub)
    try:
        yield hub, run, now
    finally:
        await hub.close()


async def test_a_batch_runs_its_repository_calls_in_the_integration_pool(batch_case, monkeypatch):
    hub, run, now = batch_case
    seen = []

    def recorded(call):
        # Every call given to a pool, through either of its two entries: its pool, the
        # function's name and the thread that ran it.
        async def entry(kind, function, *args):
            def named(*values):
                seen.append((kind, getattr(function, "__name__", ""), threading.current_thread().name))
                return function(*values)
            return await call(kind, named, *args)
        return entry
    monkeypatch.setattr(pools, "run", recorded(pools.run))
    monkeypatch.setattr(pools, "collected", recorded(pools.collected))

    for index in range(2):
        await ready(hub, run, f"Accepted note {index}")
    now[0] += BATCH_DELAY_MS
    assignment = await choose(hub, run)
    actor = worker_actor(assignment)
    runtime = Actor(role=Role.RUNNER, worker_id=actor.worker_id, attempt_id=actor.attempt_id,
                    fencing_token=actor.fencing_token)

    async def call(name, payload, *, actor=actor, suffix=""):
        return await command(hub, name, payload, actor)

    batch = await hub.prepare_integration_batch(actor, call)
    status = await hub.resolve_integration_batch(actor, [])
    assert status["conflicts"] == []
    frozen = await hub.freeze_integration_batch(actor)
    batch = await command(hub, "integrator.freeze.store",
                          {"workspace_id": batch["workspace_id"], "frozen": frozen}, runtime)
    reports = {item["candidate_id"]: {
        "verdict": "accepted", "policy": "general.peer@1", "qualifications": [],
        "details": {"integration_snapshot": frozen["snapshot"], "fresh_integrated_validation": True}}
        for item in batch["items"]}
    await command(hub, "integrator.validation", {"round_id": batch["round_id"], "reports": reports}, runtime)
    await command(hub, "integrator.publish", {"round_id": batch["round_id"]}, actor)
    await quiet(hub, assignment)
    assert hub._repository().head() == frozen["commit"]
    view = await hub.public_content()
    assert view.commit == frozen["commit"]

    integration = [(name, thread) for kind, name, thread in seen if kind == pools.INTEGRATION]
    assert {name for name, _ in integration} == BATCH_CALLS  # Exactly these, each at least once.
    assert all(thread.startswith("taskhub-integration") for _, thread in integration)
    elsewhere = {(kind, name) for kind, name, _ in seen if kind != pools.INTEGRATION}
    assert not {name for _, name in elsewhere} & BATCH_CALLS
    assert (pools.LIBRARY, "public_view") in elsewhere


async def test_a_library_call_does_not_wait_behind_the_integrators_pool():
    size = pools.executor(pools.INTEGRATION)._max_workers
    assert size == pools.executor(pools.LIBRARY)._max_workers == 2
    release = threading.Event()
    freezes = [asyncio.create_task(pools.run(pools.INTEGRATION, release.wait, 10)) for _ in range(size + 2)]
    try:
        await asyncio.sleep(0.05)
        name = await asyncio.wait_for(pools.run(pools.LIBRARY, lambda: threading.current_thread().name), 2)
        assert name.startswith("taskhub-library")
        lines = pools.load()
        assert any(line.startswith("Integration pool: ") and "2 calls queued" in line for line in lines), lines
    finally:
        release.set()
        await asyncio.gather(*freezes)
