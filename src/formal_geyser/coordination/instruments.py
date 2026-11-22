"""TaskHub's own measurements, summarized in its log every five minutes.

Each instrument counts in fixed windows, as storage.CallStatistics does for the coordination
database: a window opens at its first event, the first event `window` seconds later closes it,
and the closed window is logged as one line of JSON. `/v1/status` returns the open window and
the last closed one. An event costs a few additions under a lock nothing holds for long, on the
thread where it happens; nothing is kept per event but a bounded sample of tool call durations.

- `CountingConnection`: the SQL statements of each coordination call and read (storage.py).
- `LoopLateness`: how late the stall watchdog's one-second beat ran on the event loop.
- `PoolWaits`: how long a call waited for a thread of its pool (pools.py, and the default
  executor's calls made through storage.collected_thread_call).
- `ToolCalls`: how long each native tool call took to serve, by operation (runtime/runner.py).

`timed` and `CountingConnection.execute` are frames between the measured call and its caller, so
the CPU profile looks through this file's frames (cpu_profile.TRANSPARENT).
"""
from __future__ import annotations

import json
import logging
import random
import sqlite3
import statistics
import threading
from datetime import datetime, timezone
from time import monotonic
from typing import Any, Callable, TypeVar

T = TypeVar("T")
logger = logging.getLogger(__name__)

WINDOW_SECONDS = 300.0
LATE_SECONDS = 0.1
VERY_LATE_SECONDS = 1.0
# Durations kept per operation and window: up to this many calls their percentiles are exact,
# beyond it they are those of a uniform sample of the window's calls.
TOOL_SAMPLES = 256
# Operations counted by name in one window; the catalog has about sixty.
TOOL_OPERATIONS = 256
OTHER_OPERATIONS = "(other)"
DEFAULT_POOL = "default"

_EXECUTE = sqlite3.Connection.execute
_EXECUTEMANY = sqlite3.Connection.executemany
_EXECUTESCRIPT = sqlite3.Connection.executescript


class CountingConnection(sqlite3.Connection):
    """A connection that counts the calls that run SQL through it (`execute`, `executemany`,
    `executescript`, each call once); in everything else it is sqlite3.Connection. A counted
    call costs about a quarter of a microsecond more."""

    statements = 0

    def execute(self, sql: str, parameters: Any = (), /) -> sqlite3.Cursor:
        self.statements += 1
        return _EXECUTE(self, sql, parameters)  # No parameters and () are the same call.

    def executemany(self, sql: str, parameters: Any, /) -> sqlite3.Cursor:
        self.statements += 1
        return _EXECUTEMANY(self, sql, parameters)

    def executescript(self, sql_script: str, /) -> sqlite3.Cursor:
        self.statements += 1
        return _EXECUTESCRIPT(self, sql_script)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def summary_line(summary: dict[str, Any]) -> str:
    return json.dumps(summary, separators=(",", ":"), sort_keys=True)


class Windowed:
    """Counts in fixed windows. A subclass adds each event under the lock between `_open` and
    `_close`, and says what a window holds in `_body` and how to empty it in `_clear`."""

    def __init__(self, window: float = WINDOW_SECONDS):
        self.window = window
        self._lock = threading.Lock()
        self._started: float | None = None
        self.previous: dict[str, Any] | None = None
        self._clear()

    def _clear(self) -> None:
        raise NotImplementedError

    def _body(self) -> dict[str, Any]:
        raise NotImplementedError

    def _open(self, now: float) -> None:
        if self._started is None:
            self._started = now

    def _close(self, now: float) -> dict[str, Any] | None:
        """The window's summary when the event just added ends it."""
        if self._started is None or now - self._started < self.window:
            return None
        summary = self.previous = self._summary(now)
        self._started = None
        self._clear()
        return summary

    def _summary(self, now: float) -> dict[str, Any]:
        started = now if self._started is None else self._started
        return {"ended_at": _utc_now(), "window_seconds": round(now - started, 3), **self._body()}

    def snapshot(self, now: float | None = None) -> dict[str, Any]:
        """The open window so far and the last closed one."""
        with self._lock:
            current = None if self._started is None else self._summary(monotonic() if now is None else now)
            return {"current": current, "previous": self.previous}


class LoopLateness(Windowed):
    """How late the event loop ran a timer that was due every second: what its callbacks and
    blocking calls made everything else on the loop wait."""

    def _clear(self) -> None:
        self._beats = self._late = self._very_late = 0
        self._total = self._longest = 0.0

    def record(self, late: float, now: float) -> dict[str, Any] | None:
        """Add one beat that ran `late` seconds after it was due."""
        with self._lock:
            self._open(now)
            self._beats += 1
            self._total += late
            if late > self._longest:
                self._longest = late
            if late > LATE_SECONDS:
                self._late += 1
                if late > VERY_LATE_SECONDS:
                    self._very_late += 1
            return self._close(now)

    def _body(self) -> dict[str, Any]:
        return {"beats": self._beats, "late_seconds": round(self._total, 3),
                "max_late_seconds": round(self._longest, 3),
                "late_over_100_ms": self._late, "late_over_1_s": self._very_late}


class PoolWaits(Windowed):
    """How long calls waited for a thread, by pool name."""

    def _clear(self) -> None:
        self._pools: dict[str, list[float]] = {}

    def record(self, pool: str, wait: float, now: float) -> dict[str, Any] | None:
        """Add one call that started `wait` seconds after it was handed to `pool`."""
        with self._lock:
            self._open(now)
            entry = self._pools.get(pool)
            if entry is None:
                entry = self._pools[pool] = [0, 0.0, 0.0]
            entry[0] += 1
            entry[1] += wait
            if wait > entry[2]:
                entry[2] = wait
            return self._close(now)

    def _body(self) -> dict[str, Any]:
        return {"calls": sum(int(entry[0]) for entry in self._pools.values()),
                "pools": {pool: {"calls": int(entry[0]), "wait_seconds": round(entry[1], 3),
                                 "max_wait_seconds": round(entry[2], 3)}
                          for pool, entry in sorted(self._pools.items())}}


class ToolCalls(Windowed):
    """How long native tool calls took, by operation: count, median, 90th percentile, longest."""

    def __init__(self, window: float = WINDOW_SECONDS, samples: int = TOOL_SAMPLES,
                 operations: int = TOOL_OPERATIONS):
        self.samples, self.operations = samples, operations
        super().__init__(window)

    def _clear(self) -> None:
        self._operations: dict[str, list[Any]] = {}

    def record(self, operation: str, seconds: float, now: float) -> dict[str, Any] | None:
        """Add one call of `operation` that took `seconds`."""
        with self._lock:
            self._open(now)
            entry = self._operations.get(operation)
            if entry is None:
                if len(self._operations) >= self.operations:
                    operation = OTHER_OPERATIONS
                entry = self._operations.setdefault(operation, [0, 0.0, []])
            entry[0] += 1
            if seconds > entry[1]:
                entry[1] = seconds
            kept = entry[2]
            if len(kept) < self.samples:
                kept.append(seconds)
            else:
                # Reservoir sampling: every call of the window is kept with the same probability.
                slot = int(random.random() * entry[0])
                if slot < self.samples:
                    kept[slot] = seconds
            return self._close(now)

    def _body(self) -> dict[str, Any]:
        operations = []
        for operation, (calls, longest, kept) in sorted(
                self._operations.items(), key=lambda item: (-item[1][0], item[0])):
            ordered = sorted(kept)
            operations.append({
                "operation": operation, "calls": calls,
                "median_seconds": round(statistics.median(ordered), 3),
                "p90_seconds": round(ordered[(9 * len(ordered) + 9) // 10 - 1], 3),
                "max_seconds": round(longest, 3)})
        return {"calls": sum(item["calls"] for item in operations), "operations": operations}


LOOP_LATENESS = LoopLateness()
POOL_WAITS = PoolWaits()
TOOL_CALLS = ToolCalls()


def timed(pool: str, queued: float, function: Callable[..., T], *args: Any) -> T:
    """`function(*args)` on a thread of `pool`, where it was handed over at `queued` (monotonic):
    its wait for the thread is recorded first."""
    now = monotonic()
    summary = POOL_WAITS.record(pool, now - queued, now)
    if summary is not None:
        logger.info("Thread pool summary: %s", summary_line(summary))
    return function(*args)


def tool_call(operation: str, seconds: float) -> None:
    """Record one served native tool call."""
    summary = TOOL_CALLS.record(operation, seconds, monotonic())
    if summary is not None:
        logger.info("Tool call summary: %s", summary_line(summary))


def snapshot() -> dict[str, Any]:
    """Each instrument's open window and last closed one, for /v1/status."""
    now = monotonic()
    return {"event_loop": LOOP_LATENESS.snapshot(now), "thread_pools": POOL_WAITS.snapshot(now),
            "tool_calls": TOOL_CALLS.snapshot(now)}
