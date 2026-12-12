"""The Lean service's database stays bounded: results kept result_days and compressed, an expired job keeps only
its telemetry, freed pages are given back, reuses are counted, and `compact` rewrites an existing database."""
from __future__ import annotations

import json
import os
import sqlite3
import threading
import time

import pytest

from formal_geyser.coordination.models import LeanServiceConfig
from formal_geyser.lean_service import store as store_module
from formal_geyser.lean_service.store import PACKED, Store, compact, unpack

DAY = 86400.0


def job(job_id, *, finished_at, key=None, state="done", outcome="completed", definitive=1, spec=None, result=None):
    return {"id": job_id, "content_key": key, "estimate_key": "lane:official", "lane": "official", "kind": "check",
            "owner": "w", "label": job_id, "spec_json": json.dumps(spec or {"kind": "check", "pad": os.urandom(2000).hex()}),
            "state": state, "outcome": outcome, "definitive": definitive,
            "submitted_at": (finished_at or time.time()) - 60, "finished_at": finished_at,
            "started_at": (finished_at or time.time()) - 30,
            **({"result_json": json.dumps(result)} if result is not None else {})}


def raw(path, sql, args=()):
    db = sqlite3.connect(path)
    try:
        return db.execute(sql, args).fetchall()
    finally:
        db.close()


def test_results_are_kept_result_days_by_default(tmp_path):
    assert LeanServiceConfig().result_days == 2
    with pytest.raises(ValueError):
        LeanServiceConfig(result_days=0)
    store = Store(tmp_path / "service.sqlite3")
    assert store.result_days == 2


def test_specifications_and_results_are_stored_compressed_and_read_back(tmp_path):
    path = tmp_path / "service.sqlite3"
    store = Store(path)
    store.insert(job("a", finished_at=time.time(), key="k"))
    store.update("a", result={"ok": True, "report": "y" * 10000})
    stored_spec, stored_result = raw(path, "SELECT spec_json,result_json FROM jobs WHERE id='a'")[0]
    assert stored_spec.startswith(PACKED) and stored_result.startswith(PACKED)
    assert len(stored_result) < 1000  # 10,000 repeated characters compress to little.
    row = store.get("a")
    assert json.loads(row["spec_json"])["kind"] == "check"
    assert json.loads(row["result_json"]) == {"ok": True, "report": "y" * 10000}
    # A row written uncompressed is read as it was.
    store.insert(job("old", finished_at=time.time(), result={"plain": 1}))
    raw_db = sqlite3.connect(path)
    raw_db.execute("UPDATE jobs SET spec_json=? WHERE id='old'", ('{"kind": "plain"}',))
    raw_db.commit()
    raw_db.close()
    assert json.loads(store.get("old")["spec_json"]) == {"kind": "plain"}
    assert json.loads(store.get("old")["result_json"]) == {"plain": 1}
    assert unpack(None) is None


def test_an_expired_job_keeps_only_its_telemetry_and_its_pages_are_given_back(tmp_path):
    path = tmp_path / "service.sqlite3"
    store = Store(path)
    assert raw(path, "PRAGMA auto_vacuum")[0][0] == 2  # A new database frees pages as it goes.
    now = time.time()
    for index in range(1200):  # More than one bounded step of PRUNE_ROWS.
        store.insert(job(f"old{index}", finished_at=now - 3 * DAY))
        store.update(f"old{index}", result={"report": os.urandom(1500).hex()})
    store.insert(job("recent", finished_at=now - 0.5 * DAY, key="r"))
    store.update("recent", result={"ok": 1})
    store.insert(job("ancient", finished_at=now - 100 * DAY))
    store.insert(job("live", finished_at=None, state="running"))
    counts = store.prune(now)
    # The 1,200 three-day-old jobs and the ancient one, expired before it is deleted.
    assert counts["expired"] == 1201 and counts["deleted"] == 1 and counts["pages_freed"] > 0
    expired = store.get("old7")
    assert expired["result_json"] is None and expired["spec_json"] == "" and expired["run_seconds"] is None
    assert expired["lane"] == "official" and expired["started_at"] is not None  # Its telemetry stays.
    assert store.get("recent")["result_json"] is not None and store.get("ancient") is None
    assert json.loads(store.get("live")["spec_json"])["kind"] == "check"  # A live job keeps what it runs.
    assert raw(path, "PRAGMA freelist_count")[0][0] == 0
    assert store.prune(now) == {"expired": 0, "deleted": 0, "pages_freed": 0}


def test_reuses_are_counted_with_the_results_age(tmp_path):
    store = Store(tmp_path / "service.sqlite3", result_days=1)
    now = time.time()
    store.insert(job("fresh", finished_at=now - 3600, key="k"))
    store.update("fresh", result={"ok": 1})
    store.insert(job("stale", finished_at=now - 2 * DAY, key="s"))
    store.update("stale", result={"ok": 1})
    assert store.reusable("k")["id"] == "fresh"
    assert store.reusable("s") is None  # Older than result_days.
    reuses = store.telemetry(now - DAY)["reuses"]
    assert reuses["count"] == 1 and reuses["result_days"] == 1
    assert 0.9 < reuses["age_hours_p50"] < 1.1


def test_compact_rewrites_an_existing_database_small_and_freeing_as_it_goes(tmp_path):
    path = tmp_path / "service.sqlite3"
    db = sqlite3.connect(path)  # A database made without auto-vacuum.
    db.executescript(store_module.SCHEMA)
    db.commit()
    db.close()
    store = Store(path)
    now = time.time()
    for index in range(300):
        store.insert(job(f"old{index}", finished_at=now - 5 * DAY))
        store.update(f"old{index}", result={"report": "z" * 50000})
    store.insert(job("recent", finished_at=now - 3600, key="k"))
    store.update("recent", result={"ok": 1})
    store.close()
    assert raw(path, "PRAGMA auto_vacuum")[0][0] == 0
    result = compact(path, result_days=2, now=now)
    assert result["expired"] == 300 and result["bytes_after"] < result["bytes_before"]
    assert raw(path, "PRAGMA auto_vacuum")[0][0] == 2
    assert raw(path, "PRAGMA integrity_check")[0][0] == "ok"
    reopened = Store(path)
    assert json.loads(reopened.get("recent")["result_json"]) == {"ok": 1}
    assert reopened.get("old0")["result_json"] is None and reopened.get("old0")["lane"] == "official"
    assert not path.with_name(path.name + ".compact").exists()


def test_a_database_made_before_takes_the_columns_added_since(tmp_path):
    path = tmp_path / "service.sqlite3"
    added = ",\n  held_each INTEGER,\n  thread_limit INTEGER,\n  held_processes INTEGER"
    before = store_module.SCHEMA.replace(added, "")
    assert before != store_module.SCHEMA
    db = sqlite3.connect(path)
    db.executescript(before)
    db.close()
    assert not set(store_module.ADDED_COLUMNS) & {row[1] for row in raw(path, "PRAGMA table_info(jobs)")}
    store = Store(path)
    store.insert(job("a", finished_at=None, state="queued", outcome=None))
    assert (store.get("a")["held_each"], store.get("a")["thread_limit"], store.get("a")["held_processes"]) == (
        None, None, None)
    store.write_row("a", {"held_each": 5, "thread_limit": 1, "held_processes": 2},
                    ["held_each", "thread_limit", "held_processes"])
    assert [(row["held_each"], row["thread_limit"], row["held_processes"]) for row in store.live()] == [(5, 1, 2)]
    store.close()
    Store(path).close()  # Opened again, it has them already.
    columns = [row[1] for row in raw(path, "PRAGMA table_info(jobs)")]
    assert columns.count("held_each") == 1 and columns.count("held_processes") == 1
    # One that has all of them but the last takes the last.
    between = tmp_path / "between.sqlite3"
    db = sqlite3.connect(between)
    db.executescript(store_module.SCHEMA.replace(",\n  held_processes INTEGER", ""))
    db.close()
    assert "held_processes" not in {row[1] for row in raw(between, "PRAGMA table_info(jobs)")}
    Store(between).close()
    columns = [row[1] for row in raw(between, "PRAGMA table_info(jobs)")]
    assert columns.count("held_each") == 1 and columns.count("held_processes") == 1


def test_the_operators_settings_are_kept_and_given_back(tmp_path):
    path = tmp_path / "service.sqlite3"
    store = Store(path)
    assert store.settings() == {}
    store.set_setting("integrator_first", True)
    store.set_setting("integrator_threads", 32)
    store.set_setting("paused_lanes", ["official"])
    store.set_setting("integrator_threads", 24)
    # A later field failing to encode rolls the whole Apply back.
    with pytest.raises(TypeError):
        store.set_settings({"replay_proofs": False, "replay_integrations": object()})
    store.close()
    again = Store(path)
    assert again.settings() == {"integrator_first": True, "integrator_threads": 24, "paused_lanes": ["official"]}
    again.set_setting("integrator_first", None)
    again.set_setting("never_set", None)
    assert again.settings() == {"integrator_threads": 24, "paused_lanes": ["official"]}
    # A job keeps what the operator set for it.
    again.insert(job("pinned", finished_at=None, state="queued", outcome=None, definitive=0))
    again.update("pinned", pinned_at=12.5, paused=1, thread_cap=6)
    [row] = again.live()
    assert (row["pinned_at"], row["paused"], row["thread_cap"]) == (12.5, 1, 6)
    again.close()


def test_a_database_made_before_the_controls_takes_their_columns(tmp_path):
    path = tmp_path / "service.sqlite3"
    Store(path).close()
    db = sqlite3.connect(path)
    for name in ("pinned_at", "paused", "thread_cap"):
        db.execute(f"ALTER TABLE jobs DROP COLUMN {name}")
    db.execute("DROP TABLE settings")
    db.commit()
    db.close()
    store = Store(path)
    assert store.settings() == {}
    store.insert(job("old", finished_at=None, state="queued", outcome=None, definitive=0))
    store.update("old", pinned_at=1.0)
    assert store.live()[0]["pinned_at"] == 1.0
    store.close()


def statements(store):
    """The statements the store runs from now on, as SQLite ran them (values in place)."""
    seen = []
    store._db.set_trace_callback(seen.append)
    return seen


def test_the_expiry_finds_jobs_by_when_they_finished_and_writes_them_by_rowid(tmp_path):
    """The expiry finds jobs through the covering index of `finished_at`, reading no job, and
    writes them by rowid."""
    path = tmp_path / "service.sqlite3"
    store = Store(path)
    now = time.time()
    for index in range(40):
        store.insert(job(f"old{index}", finished_at=now - 3 * DAY))
        store.update(f"old{index}", result={"report": "r"})
    seen = statements(store)
    assert store.prune(now)["expired"] == 40
    store._db.set_trace_callback(None)
    searches = [sql for sql in seen if sql.startswith("SELECT rowid,finished_at FROM jobs")]
    writes = [sql for sql in seen if sql.startswith("UPDATE jobs SET result_json=NULL")]
    assert len(searches) == 1 and len(writes) == 2  # Found in one hold of the lock, written 25 to a hold.
    plan = " | ".join(row[3] for row in raw(path, "EXPLAIN QUERY PLAN " + searches[0]))
    assert "COVERING INDEX jobs_finished" in plan and "TEMP B-TREE" not in plan, plan  # No job is read, nothing sorted.
    plan = " | ".join(row[3] for row in raw(path, "EXPLAIN QUERY PLAN " + writes[0]))
    assert "INTEGER PRIMARY KEY" in plan and "jobs_live" not in plan, plan
    # A search that also tests the kept result: the planner, left to choose, takes the index of
    # `state`.
    plan = " | ".join(row[3] for row in raw(
        path, "EXPLAIN QUERY PLAN SELECT rowid FROM jobs WHERE finished_at<1 AND state='done' AND "
              "(result_json IS NOT NULL OR length(spec_json)>0) LIMIT 5"))
    assert "jobs_live" in plan, plan


def test_jobs_that_finished_at_one_moment_are_all_expired_across_steps(tmp_path, monkeypatch):
    monkeypatch.setattr(store_module, "PRUNE_ROWS", 7)
    store = Store(tmp_path / "service.sqlite3")
    now = time.time()
    moment = now - 3 * DAY
    for index in range(30):  # More than four steps' worth at the very same time.
        store.insert(job(f"same{index}", finished_at=moment))
    for index in range(10):
        store.insert(job(f"later{index}", finished_at=moment + index))
    store.insert(job("kept", finished_at=now - DAY))
    store.insert(job("queued", finished_at=None, state="queued"))
    assert store.prune(now)["expired"] == 40
    assert all(store.get(f"same{index}")["spec_json"] == "" for index in range(30))
    assert store.get("kept")["spec_json"] and store.get("queued")["spec_json"]
    assert store.prune(now)["expired"] == 0


def test_a_later_expiry_begins_where_the_one_before_ended(tmp_path, monkeypatch):
    monkeypatch.setattr(store_module, "PRUNE_ROWS", 50)
    path = tmp_path / "service.sqlite3"
    store = Store(path)
    now = time.time()
    for index in range(120):
        store.insert(job(f"old{index}", finished_at=now - 3 * DAY - index))
    for index in range(3):  # They pass result_days within the next hour.
        store.insert(job(f"next{index}", finished_at=now - 2 * DAY + 600 * (index + 1)))

    def searched(seen):
        return sum(sql.startswith("SELECT rowid,finished_at FROM jobs") for sql in seen)

    seen = statements(store)
    assert store.prune(now)["expired"] == 120 and searched(seen) == 3  # Every job that ever finished, in steps.
    del seen[:]
    assert store.prune(now + 3600)["expired"] == 3 and searched(seen) == 1  # Only what finished since that bound.
    # A result written to a job the expiry has passed stays until the service starts again...
    store.update("old5", result={"late": 1})
    assert store.prune(now + 7200)["expired"] == 0
    assert Store(path).prune(now + 7200)["expired"] == 1
    # ... or the clock goes back: then every job is looked at again.
    store.update("old6", result={"late": 1})
    del seen[:]
    assert store.prune(now + 60)["expired"] == 1 and searched(seen) == 3
    store._db.set_trace_callback(None)


def test_telemetry_does_not_wait_for_the_stores_lock(tmp_path):
    """Its search reads the columns behind every kept result; the service's records must not wait for it."""
    store = Store(tmp_path / "service.sqlite3")
    now = time.time()
    store.insert({**job("ran", finished_at=now - 60), "queue_seconds": 4.0, "run_seconds": 30.0, "cpu_seconds": 12.0})
    store.sample(at=now - 30, cpu_busy=0.5, memory_available=8, commit_available=8, threads_in_use=2, running=1,
                 queued=0, suspended=0)
    answer = []
    with store._lock:
        reader = threading.Thread(target=lambda: answer.append(store.telemetry(now - 3600)), daemon=True)
        reader.start()
        reader.join(20)
    assert answer and answer[0]["lanes"]["official"]["jobs"] == 1 and answer[0]["machine"]["samples"] == 1
    assert answer[0]["lanes"]["official"]["run_seconds"]["max"] == 30.0


def test_a_validation_attempt_goes_with_the_job_it_is_bound_to(tmp_path):
    # One binding for every validation there ever was, and nothing removed them.
    path = tmp_path / "service.sqlite3"
    store = Store(path)
    now = time.time()
    store.insert(job("old", finished_at=now - (store_module.TELEMETRY_DAYS + 1) * DAY))
    store.insert(job("recent", finished_at=now - DAY))
    store.reserve_validation("a" * 64, "inputs", True, "old")
    store.reserve_validation("b" * 64, "inputs", False, "recent")
    store.reserve_validation("c" * 64, "inputs", True, "admitted-next")  # Reserved before its job is admitted.
    assert store.prune(now)["deleted"] == 1
    assert store.validation_attempt("a" * 64) is None
    assert store.validation_attempt("b" * 64)["job_id"] == "recent"
    assert store.validation_attempt("c" * 64)["job_id"] == "admitted-next"
