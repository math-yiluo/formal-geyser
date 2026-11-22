"""Heavy file work runs in pools of its own, so light calls never wait behind it."""
from __future__ import annotations

import asyncio
import contextvars
import threading

import pytest

from formal_geyser.coordination import pools

MARK: contextvars.ContextVar[str] = contextvars.ContextVar("pool_test_mark", default="unset")


async def test_a_call_runs_in_its_pool_with_the_callers_context():
    MARK.set("from the caller")
    name, mark = await pools.run(pools.WORKSPACES, lambda: (threading.current_thread().name, MARK.get()))
    assert name.startswith("taskhub-workspaces") and mark == "from the caller"
    assert (await pools.collected(pools.LIBRARY, lambda: threading.current_thread().name)).startswith("taskhub-library")


async def test_a_collected_call_outlives_its_cancelled_caller():
    started, release, finished = threading.Event(), threading.Event(), threading.Event()

    def change_files():
        started.set()
        release.wait(10)
        finished.set()

    caller = asyncio.create_task(pools.collected(pools.MAINTENANCE, change_files))
    assert await asyncio.to_thread(started.wait, 5)
    caller.cancel()
    await asyncio.sleep(0.05)
    assert not caller.done()  # It waits for the change to end, never leaving it running.
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await caller
    assert finished.is_set()


async def test_light_calls_do_not_wait_behind_a_full_heavy_pool():
    size = pools.executor(pools.WORKSPACES)._max_workers
    release = threading.Event()
    heavy = [asyncio.create_task(pools.run(pools.WORKSPACES, release.wait, 10)) for _ in range(size + 3)]
    try:
        await asyncio.sleep(0.05)
        assert await asyncio.wait_for(asyncio.to_thread(lambda: "light"), 2) == "light"
        lines = pools.load()
        assert any(line.startswith("Workspaces pool: ") and "3 calls queued" in line for line in lines), lines
    finally:
        release.set()
        await asyncio.gather(*heavy)
