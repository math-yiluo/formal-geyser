"""CPU-bound file bookkeeping in worker processes, off the Lean service's interpreter lock.

Each check reads, compares, syncs and hashes the whole Library several times. With `configure`,
`call` runs such a function in a pool of worker processes; without it, in a thread. Either way the
result is the same function's result.
"""
from __future__ import annotations

import asyncio
import concurrent.futures
import logging
import multiprocessing
import threading
from concurrent.futures.process import BrokenProcessPool
from typing import Any, Callable

from .coordination.storage import collected_thread_call

logger = logging.getLogger(__name__)
_LOCK = threading.Lock()
_POOL: concurrent.futures.ProcessPoolExecutor | None = None
_PROCESSES = 0


def configure(processes: int) -> None:
    """Use `processes` worker processes from now on; 0 runs calls in threads."""
    global _POOL, _PROCESSES
    with _LOCK:
        previous, _POOL, _PROCESSES = _POOL, None, max(0, processes)
        if _PROCESSES:
            # A worker process starts from a clean interpreter, never as a fork of a service
            # that has threads running.
            _POOL = concurrent.futures.ProcessPoolExecutor(
                max_workers=_PROCESSES, mp_context=multiprocessing.get_context("forkserver"))
    if previous is not None:
        previous.shutdown(wait=True)


def shutdown() -> None:
    configure(0)


def _replace_broken(pool: concurrent.futures.ProcessPoolExecutor) -> None:
    global _POOL
    with _LOCK:
        if _POOL is not pool:
            return
        _POOL = concurrent.futures.ProcessPoolExecutor(
            max_workers=_PROCESSES, mp_context=multiprocessing.get_context("forkserver"))
    pool.shutdown(wait=False)


def configured() -> bool:
    """Whether calls run in worker processes."""
    return _POOL is not None


def run(function: Callable[..., Any], *args: Any) -> Any:
    """`function(*args)` from a thread that may block: in a worker process when a pool is
    configured, the thread waiting without the interpreter lock; otherwise in this thread. As
    with call, a worker that dies has the call made again here, so `function` may run twice."""
    pool = _POOL
    if pool is None:
        return function(*args)
    try:
        future = pool.submit(function, *args)
    except (BrokenProcessPool, RuntimeError):
        _replace_broken(pool)
        return function(*args)
    try:
        return future.result()
    except BrokenProcessPool:
        logger.warning("A bookkeeping worker process ended; %s runs in a thread", getattr(function, "__name__", function))
        _replace_broken(pool)
        return function(*args)


async def call(function: Callable[..., Any], *args: Any) -> Any:
    """`function(*args)` in a worker process, or in a thread when no pool is configured. Like
    collected_thread_call, a caller cancelled meanwhile waits for the call to end, so a
    filesystem mutation never outlives the lock that protects it. `function` and its arguments
    must be picklable: module-level functions and plain data."""
    pool = _POOL
    if pool is None:
        return await collected_thread_call(function, *args)
    loop = asyncio.get_running_loop()
    try:
        pending = asyncio.ensure_future(loop.run_in_executor(pool, function, *args))
    except (BrokenProcessPool, RuntimeError):
        _replace_broken(pool)
        return await collected_thread_call(function, *args)
    cancelled = False
    while not pending.done():
        try:
            await asyncio.shield(pending)
        except asyncio.CancelledError:
            cancelled = True
        except BaseException:
            if not cancelled:
                break
    if cancelled:
        if not pending.cancelled():
            pending.exception()
        raise asyncio.CancelledError
    error = pending.exception()
    if isinstance(error, BrokenProcessPool):
        # A worker died (its memory was reclaimed, say): the call is made again in a thread,
        # and later calls use a new pool. Every offloaded function may be run again.
        logger.warning("A bookkeeping worker process ended; %s runs in a thread", getattr(function, "__name__", function))
        _replace_broken(pool)
        return await collected_thread_call(function, *args)
    return pending.result()
