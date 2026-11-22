"""Thread pools that keep TaskHub's heavy file work apart from its light calls.

Python's default executor (`asyncio.to_thread`) has min(32, CPUs + 4) threads and runs every call in
the order it came. Heavy file work runs in pools of its own, each bounded, and the default
executor keeps the light calls:

- `WORKSPACES`: a worker's own workspace: snapshots, Library copy restores and refreshes, the
  files of a submission.
- `LIBRARY`: shared trees: Library views and the Library pointer.
- `INTEGRATION`: the Integrator's batch: its source tree, checkout, staging, freeze and the
  publication check. In `LIBRARY`, a freeze of the whole Library would hold both threads while
  turn packets' views wait behind it.
- `SOURCES`: a candidate's whole source tree, when it is staged or validated: the pairing and
  hole checks, the module order, the statement's closure (mathematical_artifacts.source_work).
- `MAINTENANCE`: background passes: workspace retention, conversation archives, pruning.

The bounds limit TaskHub's bookkeeping, not its agents.
"""
from __future__ import annotations

import asyncio
import contextvars
import functools
import os
import threading
from concurrent.futures import ThreadPoolExecutor
from time import monotonic
from typing import Any, Callable, TypeVar

from .instruments import timed

T = TypeVar("T")

WORKSPACES = "workspaces"
LIBRARY = "library"
INTEGRATION = "integration"
SOURCES = "sources"
MAINTENANCE = "maintenance"


def _sizes() -> dict[str, int]:
    cpus = os.cpu_count() or 4
    return {WORKSPACES: max(4, min(16, cpus // 2)), LIBRARY: 2, INTEGRATION: 2, SOURCES: 2, MAINTENANCE: 2}


_LOCK = threading.Lock()
_POOLS: dict[str, ThreadPoolExecutor] = {}


def executor(kind: str) -> ThreadPoolExecutor:
    """The pool for `kind`, started on first use."""
    with _LOCK:
        pool = _POOLS.get(kind)
        if pool is None:
            size = _sizes()[kind]  # KeyError: an unknown kind is a programming error.
            pool = _POOLS[kind] = ThreadPoolExecutor(max_workers=size, thread_name_prefix="taskhub-" + kind)
        return pool


def _submit(kind: str, function: Callable[..., T], *args: Any) -> asyncio.Future[T]:
    loop = asyncio.get_running_loop()
    context = contextvars.copy_context()
    # Every pool's calls record how long they waited for a thread, by the pool's name.
    return asyncio.ensure_future(loop.run_in_executor(
        executor(kind), functools.partial(context.run, timed, kind, monotonic(), function, *args)))


async def run(kind: str, function: Callable[..., T], *args: Any) -> T:
    """`function(*args)` in the `kind` pool, with the caller's context variables: what
    asyncio.to_thread does in the default executor. A cancelled caller stops waiting."""
    return await _submit(kind, function, *args)


async def collected(kind: str, function: Callable[..., T], *args: Any) -> T:
    """The same, but like storage.collected_thread_call a caller cancelled meanwhile waits for
    the call to end, so a filesystem change never outlives the lock that protects it."""
    pending = _submit(kind, function, *args)
    cancelled = False
    while not pending.done():
        try:
            await asyncio.shield(pending)
        except asyncio.CancelledError:
            cancelled = True
        except BaseException:
            if not cancelled:
                raise
    if cancelled:
        raise asyncio.CancelledError
    return pending.result()


def load() -> list[str]:
    """One line per started pool: its threads, how many are busy and how many calls wait (for
    stall reports)."""
    with _LOCK:
        pools = dict(_POOLS)
    lines = []
    for kind, pool in sorted(pools.items()):
        try:
            threads = len(pool._threads)
            busy = threads - pool._idle_semaphore._value
            lines.append(f"{kind.capitalize()} pool: {threads} of {pool._max_workers} threads, about {busy} busy, "
                         f"{pool._work_queue.qsize()} calls queued.")
        except AttributeError:
            lines.append(f"{kind.capitalize()} pool: not readable.")
    return lines


def shutdown() -> None:
    """Stop the pools after their calls end (TaskHub's shutdown)."""
    with _LOCK:
        pools = dict(_POOLS)
        _POOLS.clear()
    for pool in pools.values():
        pool.shutdown(wait=True)
