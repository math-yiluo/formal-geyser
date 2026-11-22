"""Writes that share a transaction (storage.GroupedWrites): the runtimes' usage samples, and the
hub's use of it for `usage.record`."""
from __future__ import annotations

import asyncio
import sqlite3
import threading
from uuid import uuid4

import pytest

from formal_geyser.coordination.errors import HubError
from formal_geyser.coordination.models import Actor, Command, Role
from formal_geyser.coordination.storage import Database, GroupedWrites
from tests.coordination.test_archive_publication import archive_case as archive_case

SCHEMA = "CREATE TABLE IF NOT EXISTS notes(name TEXT PRIMARY KEY, value INTEGER NOT NULL);"


@pytest.fixture
async def database(tmp_path):
    db = Database(tmp_path / "state.sqlite3", SCHEMA)
    try:
        yield db
    finally:
        await db.close()


def put(name, value):
    def write(c):
        c.execute("INSERT INTO notes VALUES(?,?)", (name, value))
        return value
    return write


def counted(db) -> list:
    """The labels of the jobs the database is given from now on."""
    labels, original = [], db.call

    async def call(function, write=False, *, label=None):
        labels.append(label)
        return await original(function, write, label=label)
    db.call = call
    return labels


class Busy:
    """Keeps the coordination thread busy, as a slow job ahead in its queue does."""

    def __init__(self, db):
        self.db, self.release = db, threading.Event()

    async def __aenter__(self):
        self.job = asyncio.create_task(self.db.call(lambda c: self.release.wait(30)))
        await asyncio.sleep(0.05)
        return self

    async def __aexit__(self, *error):
        self.release.set()
        await self.job


async def notes(db) -> dict:
    return await db.read(lambda c: {row[0]: row[1] for row in c.execute("SELECT name,value FROM notes")})


async def test_writes_that_waited_together_share_one_job_and_one_commit(database):
    group, labels = GroupedWrites(database, "notes"), counted(database)
    async with Busy(database):
        waiting = [asyncio.create_task(group.call(put(f"n{index}", index))) for index in range(5)]
        await asyncio.sleep(0.05)
    assert await asyncio.gather(*waiting) == [0, 1, 2, 3, 4]
    assert labels.count("notes") == 1 and await notes(database) == {f"n{index}": index for index in range(5)}
    # Alone, one is a job of its own, answered after its COMMIT like any write.
    assert await group.call(put("alone", 9)) == 9 and labels.count("notes") == 2
    assert (await notes(database))["alone"] == 9


async def test_one_that_fails_is_undone_alone_and_its_caller_gets_what_it_raised(database):
    group = GroupedWrites(database, "notes")

    def half(c):
        c.execute("INSERT INTO notes VALUES('half',1)")
        raise ValueError("refused")

    async with Busy(database):
        waiting = [asyncio.create_task(group.call(function)) for function in
                   (put("a", 1), half, put("a", 2), put("c", 3))]
        await asyncio.sleep(0.05)
    results = await asyncio.gather(*waiting, return_exceptions=True)
    assert results[0] == 1 and results[3] == 3
    assert isinstance(results[1], ValueError) and isinstance(results[2], sqlite3.IntegrityError)
    assert await notes(database) == {"a": 1, "c": 3}


async def test_one_whose_caller_gave_up_before_the_job_started_is_not_run(database):
    group = GroupedWrites(database, "notes")
    async with Busy(database):
        kept = asyncio.create_task(group.call(put("kept", 1)))
        dropped = asyncio.create_task(group.call(put("dropped", 2)))
        await asyncio.sleep(0.05)
        dropped.cancel()
        await asyncio.gather(dropped, return_exceptions=True)
    assert await kept == 1 and await notes(database) == {"kept": 1}


async def test_when_sqlite_ends_the_transaction_every_caller_of_the_job_fails_and_nothing_is_kept(database):
    group = GroupedWrites(database, "notes")

    def full(c):
        c.execute("ROLLBACK")  # As SQLite does by itself when the disk is full.
        raise sqlite3.OperationalError("database or disk is full")

    async with Busy(database):
        waiting = [asyncio.create_task(group.call(function)) for function in (put("a", 1), full, put("b", 2))]
        await asyncio.sleep(0.05)
    results = await asyncio.gather(*waiting, return_exceptions=True)
    assert all(isinstance(result, sqlite3.OperationalError) for result in results)
    assert await notes(database) == {}
    assert await group.call(put("after", 3)) == 3  # The next job is a transaction of its own.


async def test_a_job_takes_no_more_than_its_most_and_the_rest_go_with_the_next(database):
    group, labels = GroupedWrites(database, "notes", most=2), counted(database)
    async with Busy(database):
        waiting = [asyncio.create_task(group.call(put(f"n{index}", index))) for index in range(5)]
        await asyncio.sleep(0.05)
    assert await asyncio.gather(*waiting) == [0, 1, 2, 3, 4] and labels.count("notes") == 3


async def test_a_closed_database_refuses_them(tmp_path):
    db = Database(tmp_path / "state.sqlite3", SCHEMA)
    group = GroupedWrites(db, "notes")
    assert await group.call(put("a", 1)) == 1
    await db.close()
    with pytest.raises(RuntimeError):
        await asyncio.wait_for(group.call(put("b", 2)), 5)


async def test_usage_samples_sent_while_the_writer_is_busy_are_recorded_in_one_job(archive_case):
    """Samples sent while the writer is busy share one job, each recorded as if it came alone."""
    hub, worker_id = archive_case.hub, archive_case.author["worker_id"]
    labels = counted(hub.db)

    def record(key=None, **payload):
        return hub.execute(Command(name="usage.record", key=key or "runtime:" + uuid4().hex,
                                   payload={"worker_id": worker_id, **payload}), Actor(role=Role.RUNNER))

    async with Busy(hub.db):
        first = asyncio.create_task(record(sample={"totalTokens": 10}))
        await asyncio.sleep(0.02)
        stale = asyncio.create_task(record(sample={"totalTokens": 99}, epoch=12345))
        await asyncio.sleep(0.02)
        second = asyncio.create_task(record(samples=[{"totalTokens": 25}, {"totalTokens": 40}]))
        await asyncio.sleep(0.05)
    results = await asyncio.gather(first, stale, second, return_exceptions=True)
    # Each as if it had come alone, in the order they were sent; the refused one touches nothing.
    assert results[0]["charged_tokens"] == 10 and results[2]["charged_tokens"] == 30
    assert isinstance(results[1], HubError) and results[1].code == "STALE_USAGE"
    assert labels.count("command:usage.record") == 1
    assert (await hub.run(archive_case.run["id"]))["tokens_used"] == 40
    # Two workers that charge the same run in one job: both charges count.
    other = archive_case.reviewer["worker_id"]
    async with Busy(hub.db):
        mine = asyncio.create_task(record(sample={"totalTokens": 50}))
        await asyncio.sleep(0.02)
        theirs = asyncio.create_task(hub.execute(Command(
            name="usage.record", key="runtime:" + uuid4().hex,
            payload={"worker_id": other, "sample": {"totalTokens": 7}}), Actor(role=Role.RUNNER)))
        await asyncio.sleep(0.05)
    charged = await asyncio.gather(mine, theirs)
    assert [item["charged_tokens"] for item in charged] == [10, 7] and labels.count("command:usage.record") == 2
    assert (await hub.run(archive_case.run["id"]))["tokens_used"] == 57
    # A sample that is not the runtime's own keeps its receipt and a job of its own.
    keyed = uuid4().hex
    again = await record(keyed, sample={"totalTokens": 60})
    assert await record(keyed, sample={"totalTokens": 60}) == again and labels.count("command:usage.record") == 4
