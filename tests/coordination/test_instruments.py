"""TaskHub's own five-minute summaries: writer jobs, the event loop, thread pools, tool calls."""
from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
import sys
import threading
import time
from collections import deque
from uuid import uuid4

from fastapi.testclient import TestClient

from formal_geyser.coordination import cpu_profile, instruments, pools, storage
from formal_geyser.coordination.api import create_app
from formal_geyser.coordination.config import initialize
from formal_geyser.coordination.hub import Hub
from formal_geyser.coordination.instruments import (
    CountingConnection,
    LoopLateness,
    PoolWaits,
    ToolCalls,
)
from formal_geyser.coordination.models import Actor, Command, ProjectConfig, Role
from formal_geyser.coordination.runtime import (
    ScriptedAction,
    ScriptedHarness,
    ScriptedTurn,
    WorkerRunner,
)
from formal_geyser.coordination.stall_watchdog import StallWatchdog

INSTRUMENTS = "formal_geyser.coordination.instruments"
SCHEMA = "CREATE TABLE sample(n INTEGER);"


def summaries(caplog, title):
    return [json.loads(record.getMessage().split(": ", 1)[1]) for record in caplog.records
            if record.getMessage().startswith(title + ": ")]


def by_label(statistics):
    return {item["label"]: item for item in statistics.snapshot(time.monotonic())["current"]["top"]}


# -- Writer jobs and reads ---------------------------------------------------------------------


def test_the_counting_connection_is_a_plain_connection_that_counts(tmp_path):
    connection = sqlite3.connect(tmp_path / "plain.sqlite3", autocommit=True, factory=CountingConnection)
    try:
        connection.row_factory = sqlite3.Row
        connection.executescript("CREATE TABLE sample(n INTEGER); CREATE TABLE other(n INTEGER);")
        connection.execute("BEGIN IMMEDIATE")
        assert connection.in_transaction
        connection.executemany("INSERT INTO sample VALUES(?)", [(1,), (2,), (3,)])
        row = connection.execute("SELECT n, n * 2 AS twice FROM sample WHERE n=?", (2,)).fetchone()
        assert isinstance(row, sqlite3.Row) and row["twice"] == 4
        connection.execute("ROLLBACK")
        assert not connection.in_transaction and connection.autocommit is True
        assert connection.execute("SELECT count(*) FROM sample").fetchone()[0] == 0
        assert isinstance(connection, sqlite3.Connection) and connection.statements == 6
    finally:
        connection.close()


async def test_a_writer_job_records_its_statements_and_its_cpu(tmp_path, caplog):
    caplog.set_level(logging.INFO, logger="formal_geyser.coordination.storage")
    db = storage.Database(tmp_path / "state.sqlite3", SCHEMA)
    try:
        await db.call(lambda c: None, label="open")  # The first job also opens the database.

        def insert(c):
            for number in range(3):
                c.execute("INSERT INTO sample VALUES(?)", (number,))

        def burn(c):
            until = time.thread_time() + 0.05
            while time.thread_time() < until:
                pass

        await db.write(insert, label="command:insert")
        await db.call(lambda c: c.execute("SELECT count(*) FROM sample").fetchone(), label="query:count")
        await db.call(burn, label="burn")
        await db.call(lambda c: time.sleep(0.05), label="wait")
        top = by_label(db.statistics)
        assert top["command:insert"]["statements"] == 5  # BEGIN IMMEDIATE, three inserts, COMMIT.
        assert top["query:count"]["statements"] == 1 and top["wait"]["statements"] == 0
        assert top["burn"]["cpu_seconds"] >= 0.05
        # What a job ran, less its CPU and its commit, is what it waited: here, its sleep.
        waited = top["wait"]["execute_seconds"] - top["wait"]["cpu_seconds"] - top["wait"]["commit_seconds"]
        assert top["wait"]["execute_seconds"] >= 0.05 and waited >= 0.03
        assert top["query:count"]["commit_seconds"] == 0
        db.statistics.window = 0  # The next call closes the window.
        await db.call(lambda c: None, label="open")
        summary = summaries(caplog, "Coordination database summary")[-1]
        assert summary == db.diagnostics()["previous"]
        assert summary["statements"] == sum(item["statements"] for item in summary["top"]) >= 6
        assert summary["cpu_seconds"] >= 0.05 and summary["commit_seconds"] >= 0
    finally:
        await db.close()


async def test_commit_time_is_recorded_apart_from_the_job(tmp_path, monkeypatch):
    db = storage.Database(tmp_path / "state.sqlite3", SCHEMA)
    try:
        await db.call(lambda c: None, label="open")
        # Queued at 0, started at 1, COMMIT from 3 to 3.5, finished at 4.
        ticks = iter((0, 1, 3, 3.5, 4))
        monkeypatch.setattr(storage, "monotonic", lambda: next(ticks))
        await db.write(lambda c: c.execute("INSERT INTO sample VALUES(1)"), label="command:insert")
        monkeypatch.undo()
        insert = by_label(db.statistics)["command:insert"]
        assert insert["execute_seconds"] == 3 and insert["commit_seconds"] == 0.5 and insert["queue_seconds"] == 1

        def refused(c):
            c.execute("INSERT INTO sample VALUES(2)")
            raise ValueError("refused")

        try:
            await db.write(refused, label="command:refused")
        except ValueError:
            pass
        refused_job = by_label(db.statistics)["command:refused"]
        # BEGIN IMMEDIATE, the insert and ROLLBACK: no COMMIT, so no commit time.
        assert refused_job["statements"] == 3 and refused_job["commit_seconds"] == 0
    finally:
        await db.close()


async def test_reads_record_their_cpu_and_statements(tmp_path):
    db = storage.Database(tmp_path / "state.sqlite3", SCHEMA)
    try:
        def opening(c):
            return None

        def two(c):
            c.execute("SELECT 1").fetchone()
            return c.execute("SELECT 2").fetchone()[0]

        for _ in db.readers:  # Each read connection opens at its first read.
            await db.read(opening)
        for _ in db.readers:
            assert await db.read(two) == 2
        top = by_label(db.read_statistics)
        read = next(item for label, item in top.items() if label.endswith("two"))
        # BEGIN, two selects and ROLLBACK for each read.
        assert read["calls"] == len(db.readers) and read["statements"] == 4 * len(db.readers)
        assert read["commit_seconds"] == 0 and read["cpu_seconds"] >= 0
    finally:
        await db.close()


def test_the_cpu_profile_charges_sql_to_the_code_that_ran_it():
    # The connection's counting is a frame between a statement and its caller; the profile
    # looks through it, so the innermost project frame stays the function that ran the SQL.
    during = []
    connection = sqlite3.connect(":memory:", factory=CountingConnection)
    try:
        connection.create_function(
            "probe", 0, lambda: during.append(cpu_profile._project_frames(sys._getframe())) or 1)

        def run_sql():
            return connection.execute("SELECT probe()").fetchone()[0]

        assert run_sql() == 1 and connection.statements == 1
    finally:
        connection.close()
    assert during == [("(outside the project)", "(outside the project)")]
    assert cpu_profile.TRANSPARENT in CountingConnection.execute.__code__.co_filename.replace("\\", "/")


# -- The event loop ----------------------------------------------------------------------------


def test_lateness_counts_beats_over_a_tenth_of_a_second_and_over_a_second():
    lateness = LoopLateness(window=300)
    for second, late in enumerate((0.0, 0.004, 0.1, 0.25, 1.0, 7.5)):
        assert lateness.record(late, float(second)) is None
    current = lateness.snapshot(6.0)["current"]
    assert current["beats"] == 6 and current["window_seconds"] == 6.0
    assert current["late_over_100_ms"] == 3 and current["late_over_1_s"] == 1  # Strictly later.
    assert current["max_late_seconds"] == 7.5 and current["late_seconds"] == 8.854
    summary = lateness.record(0.0, 300.0)
    assert summary is not None and summary["beats"] == 7 and summary["window_seconds"] == 300.0
    assert lateness.snapshot(301.0) == {"current": None, "previous": summary}


async def test_the_watchdog_records_how_late_its_beat_ran(caplog):
    lateness = LoopLateness(window=0.5)
    watchdog = StallWatchdog(loop_seconds=3600, check_seconds=0.05, cpu_sample_seconds=0.01, lateness=lateness)
    with caplog.at_level(logging.INFO, logger="formal_geyser.coordination.stall_watchdog"):
        watchdog.start()
        try:
            await asyncio.sleep(0.12)
            time.sleep(0.3)  # Blocks the event loop on purpose: far short of a stall.
            for _ in range(200):
                await asyncio.sleep(0.05)
                if lateness.previous is not None:
                    break
        finally:
            watchdog.stop()
    summary = lateness.previous
    assert summary is not None and summary["beats"] >= 2
    assert summary["late_over_100_ms"] >= 1 and summary["max_late_seconds"] >= 0.2
    assert summary["late_seconds"] >= summary["max_late_seconds"]
    assert summary in summaries(caplog, "Event loop summary")
    assert not any(record.getMessage().startswith("TaskHub stall") for record in caplog.records)


# -- Thread pools ------------------------------------------------------------------------------


async def test_each_pool_records_how_long_its_calls_waited_for_a_thread(monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger=INSTRUMENTS)
    waits = PoolWaits()
    monkeypatch.setattr(instruments, "POOL_WAITS", waits)
    size = pools.executor(pools.LIBRARY)._max_workers
    running, release = threading.Semaphore(0), threading.Event()

    def hold():
        running.release()
        release.wait(10)

    held = [asyncio.create_task(pools.run(pools.LIBRARY, hold)) for _ in range(size)]
    try:
        for _ in range(size):
            assert await asyncio.to_thread(running.acquire, True, 5)
        queued = asyncio.create_task(pools.collected(pools.LIBRARY, lambda: threading.current_thread().name))
        await asyncio.sleep(0.2)  # Every thread of the pool is busy: the call waits.
    finally:
        release.set()
    assert (await queued).startswith("taskhub-library")
    await asyncio.gather(*held)
    assert await pools.run(pools.MAINTENANCE, lambda: "light") == "light"
    assert await storage.collected_thread_call(lambda: "default") == "default"
    current = waits.snapshot()["current"]
    assert current["calls"] == size + 3 and set(current["pools"]) == {"default", "library", "maintenance"}
    library = current["pools"]["library"]
    assert library["calls"] == size + 1
    assert library["wait_seconds"] >= library["max_wait_seconds"] >= 0.15
    assert current["pools"]["maintenance"]["calls"] == current["pools"]["default"]["calls"] == 1
    # Any pool is counted by its name, and the first call after five minutes closes the window.
    waits.window = 0
    assert instruments.timed("another", time.monotonic() - 2.0, lambda: "ran") == "ran"
    summary = waits.previous
    assert summary is not None and 2.0 <= summary["pools"]["another"]["max_wait_seconds"] < 3.0
    assert summary["calls"] == size + 4 and summaries(caplog, "Thread pool summary") == [summary]


def test_the_cpu_profile_charges_a_pool_call_to_the_operation_it_runs():
    # The wrapper that times a pool call is its outermost frame; the profile looks through it.
    frames = instruments.timed("profiled", time.monotonic(), lambda: cpu_profile._project_frames(sys._getframe()))
    assert frames == ("(outside the project)", "(outside the project)")

    def canonical_frames():
        seen = []

        class Probe(dict):
            def items(self):
                seen.append(cpu_profile._project_frames(sys._getframe()))
                return super().items()
        storage.canonical(Probe(value=1))
        return seen[0]

    assert instruments.timed("profiled", time.monotonic(), canonical_frames) == (
        "storage.py:canonical", "storage.py:canonical")


# -- Tool calls --------------------------------------------------------------------------------


def test_tool_calls_give_count_median_ninetieth_percentile_and_longest_by_operation():
    calls = ToolCalls()
    for seconds in (4, 9, 1, 10, 3, 8, 2, 7, 5, 6):
        assert calls.record("inspect", float(seconds), 0.0) is None
    calls.record("stage", 294.5, 1.0)
    current = calls.snapshot(2.0)["current"]
    assert current["calls"] == 11 and current["window_seconds"] == 2.0
    assert current["operations"] == [
        {"operation": "inspect", "calls": 10, "median_seconds": 5.5, "p90_seconds": 9.0, "max_seconds": 10.0},
        {"operation": "stage", "calls": 1, "median_seconds": 294.5, "p90_seconds": 294.5, "max_seconds": 294.5}]
    summary = calls.record("fetch", 1.25, 300.0)
    assert summary is not None and [item["operation"] for item in summary["operations"]] == [
        "inspect", "fetch", "stage"]
    assert calls.snapshot(301.0) == {"current": None, "previous": summary}


def test_a_window_keeps_a_bounded_sample_and_a_bounded_number_of_operations():
    calls = ToolCalls(samples=8, operations=2)
    for number in range(1000):
        calls.record("sync", number / 1000, 0.0)
    assert len(calls._operations["sync"][2]) == 8
    for operation in ("fetch", "invented-1", "invented-2"):
        calls.record(operation, 1.0, 0.0)
    operations = {item["operation"]: item for item in calls.snapshot(1.0)["current"]["operations"]}
    assert set(operations) == {"sync", "fetch", "(other)"} and operations["(other)"]["calls"] == 2
    sync = operations["sync"]
    assert sync["calls"] == 1000 and sync["max_seconds"] == 0.999  # Exact, whatever the sample.
    assert 0 <= sync["median_seconds"] <= sync["p90_seconds"] <= sync["max_seconds"]


async def command(hub, name, payload):
    return await hub.execute(Command(name=name, key=uuid4().hex, payload=payload), Actor(role=Role.OPERATOR))


async def test_a_served_native_call_is_counted_under_its_operation(tmp_path, monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger=INSTRUMENTS)
    calls = ToolCalls()
    monkeypatch.setattr(instruments, "TOOL_CALLS", calls)
    initialize(tmp_path, ProjectConfig())
    hub = Hub(tmp_path)
    try:
        task = await command(hub, "task.publish", {"contract": {"title": "Timed work", "objective": "Work on it."}})
        run = await command(hub, "run.start", {})
        worker = await command(hub, "worker.register", {})
        claim = await command(hub, "task.claim", {"task_id": task["id"], "revision": 1,
                                                  "worker_id": worker["id"], "run_id": run["id"]})
        actions = [
            ScriptedAction("taskhub_actions", {}),
            ScriptedAction("taskhub_call", {"operation": "sync", "arguments": {}}),
            ScriptedAction("taskhub_call", {"operation": "inspect", "arguments": {"task_id": task["id"]}}),
            # A name an agent made up is never a label of its own.
            ScriptedAction("taskhub_call", {"operation": "made_up_" + uuid4().hex, "arguments": {}}),
            ScriptedAction("taskhub_call", {"operation": "pause", "arguments": {
                "predicate": {"external_response_id": "unanswered-request"},
                "reason": "Nothing more to do in this test.",
                "checkpoint": {"summary": "Done", "next_action": "Wait"}}}),
        ]
        harness = ScriptedHarness([ScriptedTurn(actions)])
        await WorkerRunner(hub, lambda: harness).run_until_idle(run["id"], claims=deque([claim]))
        assert len(harness.results) == 5 and "error" in harness.results[3]
        current = calls.snapshot()["current"]
        assert {item["operation"]: item["calls"] for item in current["operations"]} == {
            "taskhub_actions": 1, "sync": 1, "inspect": 1, "(unknown)": 1, "pause": 1}
        assert all(0 <= item["median_seconds"] <= item["p90_seconds"] <= item["max_seconds"] < 60
                   for item in current["operations"])
        calls.window = 0  # The next call closes the window.
        instruments.tool_call("fetch", 1.5)
        summary = summaries(caplog, "Tool call summary")[-1]
        assert summary == calls.previous and summary["calls"] == 6
        assert {"operation": "fetch", "calls": 1, "median_seconds": 1.5, "p90_seconds": 1.5,
                "max_seconds": 1.5} in summary["operations"]
    finally:
        await hub.close()


def test_the_status_gives_every_instrument_beside_the_database(tmp_path, monkeypatch):
    for name, kind in (("LOOP_LATENESS", LoopLateness), ("POOL_WAITS", PoolWaits), ("TOOL_CALLS", ToolCalls)):
        monkeypatch.setattr(instruments, name, kind())
    initialize(tmp_path, ProjectConfig())
    with TestClient(create_app(tmp_path)) as client:
        instruments.LOOP_LATENESS.record(0.25, time.monotonic())
        instruments.timed("library", time.monotonic(), lambda: None)
        instruments.tool_call("inspect", 0.75)
        status = client.get("/v1/status").json()
    assert status["event_loop"]["current"]["late_over_100_ms"] == 1 and status["event_loop"]["previous"] is None
    assert status["thread_pools"]["current"]["pools"]["library"]["calls"] == 1
    assert status["tool_calls"]["current"]["operations"] == [
        {"operation": "inspect", "calls": 1, "median_seconds": 0.75, "p90_seconds": 0.75, "max_seconds": 0.75}]
    job = status["coordination"]["current"]["top"][0]
    assert {"cpu_seconds", "commit_seconds", "statements"} <= set(job)
