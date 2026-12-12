"""The Lean service's own records: jobs and their results, estimates and machine samples.

Jobs survive the service: one queued, running or suspended when the service stops is queued
again when it starts. Results of finished jobs are kept `[lean_service] result_days` for their
callers and for reuse by content; then a job keeps only its telemetry (queue time, running time,
CPU time, peak memory) for TELEMETRY_DAYS, as machine samples and reuses are, for tuning and
long-term evaluation. Evidence is TaskHub's: it records every result it accepts.

Results are kept two days by default and compressed, an expired job also drops its specification,
new databases free their pages as they go (incremental auto-vacuum), and `compact` rewrites an
existing one, with the service stopped, into a small copy that does.
"""
from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
import zlib
from pathlib import Path
from typing import Any, Iterable

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs(
  id TEXT PRIMARY KEY,
  content_key TEXT,
  estimate_key TEXT NOT NULL,
  lane TEXT NOT NULL,
  kind TEXT NOT NULL,
  owner TEXT NOT NULL,
  label TEXT NOT NULL,
  blocking INTEGER NOT NULL DEFAULT 0,
  spec_json TEXT NOT NULL,
  state TEXT NOT NULL,
  outcome TEXT,
  result_json TEXT,
  definitive INTEGER NOT NULL DEFAULT 0,
  submitted_at REAL NOT NULL,
  started_at REAL,
  finished_at REAL,
  last_polled_at REAL,
  threads INTEGER NOT NULL DEFAULT 0,
  requeues INTEGER NOT NULL DEFAULT 0,
  suspensions INTEGER NOT NULL DEFAULT 0,
  suspended_seconds REAL NOT NULL DEFAULT 0,
  queue_seconds REAL,
  run_seconds REAL,
  cpu_seconds REAL,
  peak_private_memory INTEGER,
  peak_committed_memory INTEGER,
  held_each INTEGER,
  thread_limit INTEGER,
  held_processes INTEGER
);
CREATE INDEX IF NOT EXISTS jobs_live ON jobs(state);
CREATE INDEX IF NOT EXISTS jobs_content ON jobs(content_key, finished_at);
CREATE INDEX IF NOT EXISTS jobs_finished ON jobs(finished_at);
CREATE TABLE IF NOT EXISTS validation_attempts(
  attempt TEXT PRIMARY KEY,
  inputs TEXT NOT NULL,
  kernel_replay INTEGER NOT NULL,
  job_id TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS validation_attempts_job ON validation_attempts(job_id);
CREATE TABLE IF NOT EXISTS estimates(
  key TEXT PRIMARY KEY,
  memory INTEGER NOT NULL,
  committed INTEGER NOT NULL,
  processes INTEGER NOT NULL,
  seconds REAL NOT NULL,
  samples INTEGER NOT NULL,
  updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS machine_samples(
  at REAL PRIMARY KEY,
  cpu_busy REAL,
  memory_available INTEGER,
  commit_available INTEGER,
  threads_in_use INTEGER NOT NULL,
  running INTEGER NOT NULL,
  queued INTEGER NOT NULL,
  suspended INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS reuses(
  at REAL NOT NULL,
  job_id TEXT NOT NULL,
  lane TEXT NOT NULL,
  age_seconds REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS reuses_at ON reuses(at);
CREATE TABLE IF NOT EXISTS modules(
  module TEXT PRIMARY KEY,
  memory INTEGER NOT NULL,
  seconds REAL NOT NULL,
  samples INTEGER NOT NULL,
  updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS settings(
  name TEXT PRIMARY KEY,
  value_json TEXT NOT NULL,
  updated_at REAL NOT NULL
);
"""
# Columns of `jobs` that a database without them takes when it is opened. A job queued again keeps
# there what each of its processes held, how many processes that run could have, and the threads it
# may start with; the operator's controls of one job: when it was pinned, whether it is paused,
# and the most threads it may hold; whether the rule that pins a development check after a long
# wait leaves it alone: it pinned it once, or the operator took a pin away from it; and the replay
# setting its submission named (`replay_proofs`, say): while the job waits, its replay choice is
# that setting's (LeanService._follow). It is a column, not a field of the specification, so that
# a service whose code does not know the column reads the jobs of this one.
ADDED_COLUMNS = {"held_each": "INTEGER", "thread_limit": "INTEGER", "held_processes": "INTEGER",
                 "pinned_at": "REAL", "paused": "INTEGER", "thread_cap": "INTEGER", "pin_rule_done": "INTEGER",
                 "replay_setting": "TEXT"}
RESULT_DAYS = 2.0  # The default of [lean_service] result_days.
TELEMETRY_DAYS = 90
PRUNE_ROWS = 500  # Jobs the expiry finds in one hold of the lock: it is let go between them.
EXPIRE_ROWS = 25  # Jobs it writes in one: to free a job's result SQLite reads through its pages.
VACUUM_PAGES = 25_000  # Free pages given back in one transaction (about 100 MB).
# A JSON column holds its text compressed, after this prefix.
PACKED = b"z1"


def pack(text: str) -> bytes:
    return PACKED + zlib.compress(text.encode("utf-8"), 6)


def prepare_result(result: dict) -> tuple[dict, bytes]:
    """One serialization for the waiting clients' JSON view and the database's compressed record."""
    text = json.dumps(result)
    return json.loads(text), pack(text)


def unpack(value: Any) -> str | None:
    """The text of a stored JSON column, as pack wrote it; an expired job's is empty or NULL."""
    if isinstance(value, bytes):
        return zlib.decompress(value[len(PACKED):]).decode("utf-8")
    return value


def _decoded(row: dict[str, Any]) -> dict[str, Any]:
    for name in ("spec_json", "result_json"):
        if name in row:
            row[name] = unpack(row[name])
    return row


def _result_for_waiter(row: dict, kernel_replay: bool | None = None) -> dict:
    from .executor import check_replay_evidence

    result = json.loads(row["result_json"])
    compilation = result.get("compilation")
    if isinstance(compilation, dict):
        if kernel_replay is None:
            spec = json.loads(row["spec_json"]) if row.get("spec_json") else {}
            kernel_replay = spec.get("request", {}).get("kernel_replay", True) is not False
        if not check_replay_evidence(compilation, kernel_replay):
            result["definitive"] = False
    return result


def _expire(db: sqlite3.Connection, since: float, before: float, hold: threading.Lock) -> int:
    """Drop the result and the specification of the jobs that finished from `since` to before
    `before`; how many had one. PRUNE_ROWS jobs to a step, in the order they finished; the lock is
    held to find a step's jobs and again for each EXPIRE_ROWS of them that are written.

    A job is found by the index of `finished_at` alone, which holds its rowid, and written by its
    rowid. As one statement (`WHERE finished_at<? AND state='done' AND ...`) the search would take
    the index of `state`, since without statistics SQLite judges an equality the narrower term, and
    walk every job under the lock every record of the service waits for."""
    expired, last, row = 0, since, -1
    while True:
        with hold:
            found = db.execute(
                "SELECT rowid,finished_at FROM jobs INDEXED BY jobs_finished WHERE finished_at>=? AND finished_at<? "
                "AND (finished_at>? OR rowid>?) ORDER BY finished_at,rowid LIMIT ?",
                (last, before, last, row, PRUNE_ROWS)).fetchall()
        for start in range(0, len(found), EXPIRE_ROWS):
            rows = [item[0] for item in found[start:start + EXPIRE_ROWS]]
            with hold:
                # `+state` is tested on the row and offered to no index.
                expired += db.execute(
                    f"UPDATE jobs SET result_json=NULL,spec_json='' WHERE rowid IN ({','.join('?' * len(rows))}) "
                    "AND (result_json IS NOT NULL OR length(spec_json)>0) AND +state='done'", rows).rowcount
        if len(found) < PRUNE_ROWS:
            return expired
        row, last = found[-1][0], found[-1][1]


def _prune(db: sqlite3.Connection, now: float, result_days: float, lock: threading.Lock | None = None,
           since: float = 0.0) -> dict[str, int]:
    """Expire finished jobs past `result_days` (their result and specification; of those that
    finished before `since` an earlier call has taken them), delete what is past TELEMETRY_DAYS,
    then give the freed pages back if the database frees them as it goes; the counts. `lock`,
    when given, is held for one bounded step at a time."""
    hold = lock or threading.Lock()
    expired = _expire(db, since, now - result_days * 86400, hold)
    with hold:
        # A validation attempt is bound to its job: the binding goes with the job's row. Nothing
        # else removes them, one row for every validation there ever was.
        db.execute("DELETE FROM validation_attempts WHERE job_id IN (SELECT id FROM jobs WHERE finished_at<?)",
                   (now - TELEMETRY_DAYS * 86400,))
        deleted = db.execute("DELETE FROM jobs WHERE finished_at<?", (now - TELEMETRY_DAYS * 86400,)).rowcount
        db.execute("DELETE FROM machine_samples WHERE at<?", (now - TELEMETRY_DAYS * 86400,))
        db.execute("DELETE FROM reuses WHERE at<?", (now - TELEMETRY_DAYS * 86400,))
        incremental = db.execute("PRAGMA auto_vacuum").fetchone()[0] == 2
    freed = 0
    while incremental:
        with hold:
            free = db.execute("PRAGMA freelist_count").fetchone()[0]
            if not free:
                break
            # Each row of the pragma frees one page: it runs only as far as it is read.
            db.execute(f"PRAGMA incremental_vacuum({min(free, VACUUM_PAGES)})").fetchall()
        freed += min(free, VACUUM_PAGES)
    return {"expired": expired, "deleted": deleted, "pages_freed": freed}


class Store:
    def __init__(self, path: Path, *, result_days: float = RESULT_DAYS):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.result_days = result_days
        self._path = path
        self._lock = threading.Lock()
        self._expired = 0.0  # Jobs that finished before this have been expired (prune).
        self._db = sqlite3.connect(str(path), check_same_thread=False, isolation_level=None)
        self._db.row_factory = sqlite3.Row
        if not self._db.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone():
            # Only a database without tables yet takes it; `compact` gives it to an existing one.
            self._db.execute("PRAGMA auto_vacuum=INCREMENTAL")
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=NORMAL")
        self._db.executescript(SCHEMA)
        columns = {row["name"] for row in self._db.execute("PRAGMA table_info(jobs)")}
        for name, kind in ADDED_COLUMNS.items():
            if name not in columns:
                self._db.execute(f"ALTER TABLE jobs ADD COLUMN {name} {kind}")

    def close(self) -> None:
        with self._lock:
            self._db.close()

    def _rows(self, sql: str, args=()) -> list[dict[str, Any]]:
        with self._lock:
            return [_decoded(dict(row)) for row in self._db.execute(sql, args).fetchall()]

    def _read(self, sql: str, args=()) -> list[dict[str, Any]]:
        """Rows of a search that may walk many jobs, on a connection of its own: the service's
        records do not wait for it (the database is in WAL mode, so neither does it for them)."""
        db = sqlite3.connect(str(self._path), timeout=60)
        try:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA query_only=ON")
            return [dict(row) for row in db.execute(sql, args).fetchall()]
        finally:
            db.close()

    def insert(self, row: dict[str, Any]) -> None:
        stored = {**row, **({"spec_json": pack(row["spec_json"])} if isinstance(row.get("spec_json"), str) else {})}
        names = ",".join(stored)
        with self._lock:
            self._db.execute(f"INSERT INTO jobs({names}) VALUES({','.join('?' * len(stored))})",
                             tuple(stored.values()))

    def update(self, job_id: str, **fields: Any) -> None:
        with self._lock:
            self._update(job_id, fields)

    def write_row(self, job_id: str, row: dict[str, Any], names: Iterable[str]) -> None:
        """Write these fields of a job as `row` holds them when the write is made, under the lock:
        of writes in flight at once, whatever their order, the last one made carries the latest
        values, and a write made again after it failed sets nothing back."""
        with self._lock:
            self._update(job_id, {name: row[name] for name in names})

    def _update(self, job_id: str, fields: dict[str, Any]) -> None:
        if "result" in fields:
            result = fields.pop("result")
            fields["result_json"] = None if result is None else pack(json.dumps(result))
        for name in ("spec_json", "result_json"):
            if isinstance(fields.get(name), str):
                fields[name] = pack(fields[name])
        assignments = ",".join(f"{name}=?" for name in fields)
        self._db.execute(f"UPDATE jobs SET {assignments} WHERE id=?", (*fields.values(), job_id))

    def get(self, job_id: str, *, for_waiter: bool = False) -> dict[str, Any] | None:
        rows = self._rows("SELECT * FROM jobs WHERE id=?", (job_id,))
        if rows and for_waiter and rows[0].get("result_json"):
            rows[0]["result"] = _result_for_waiter(rows[0])
        return rows[0] if rows else None

    def live(self) -> list[dict[str, Any]]:
        return self._rows("SELECT * FROM jobs WHERE state IN ('queued','running','suspended') ORDER BY submitted_at,id")

    def validation_attempt(self, attempt: str) -> dict[str, Any] | None:
        rows = self._rows("SELECT * FROM validation_attempts WHERE attempt=?", (attempt,))
        return rows[0] if rows else None

    def reserve_validation(self, attempt: str, inputs: str, replay: bool, job_id: str) -> None:
        with self._lock:
            self._db.execute("INSERT INTO validation_attempts VALUES(?,?,?,?)", (attempt, inputs, replay, job_id))

    def bind_validation_job(self, attempt: str, job_id: str, replay: bool | None = None) -> None:
        """The attempt's job from now on, and that job's replay choice when it is another."""
        with self._lock:
            if replay is None:
                self._db.execute("UPDATE validation_attempts SET job_id=? WHERE attempt=?", (job_id, attempt))
            else:
                self._db.execute("UPDATE validation_attempts SET job_id=?,kernel_replay=? WHERE attempt=?",
                                 (job_id, replay, attempt))

    def follow_validations(self, job_id: str, replay: bool) -> None:
        """The attempts bound to a job take its replay choice (LeanService._follow)."""
        with self._lock:
            self._db.execute("UPDATE validation_attempts SET kernel_replay=? WHERE job_id=? AND kernel_replay<>?",
                             (replay, job_id, replay))

    def job_identity(self, job_id: str) -> dict[str, Any] | None:
        rows = self._rows("SELECT content_key,state,outcome,result_json IS NOT NULL AS has_result FROM jobs WHERE id=?",
                          (job_id,))
        return rows[0] if rows else None

    def job_spec(self, job_id: str):
        from .executor import JobSpec

        rows = self._rows("SELECT spec_json FROM jobs WHERE id=?", (job_id,))
        return JobSpec.model_validate_json(rows[0]["spec_json"]) if rows and rows[0]["spec_json"] else None

    def reusable(self, content_key: str, since: float | None = None, *,
                 kernel_replay: bool | None = None) -> dict[str, Any] | None:
        """The latest definitive completed result of this content still kept (finished since `since`,
        by default within result_days); each reuse is counted, with the result's age."""
        now = time.time()
        rows = self._rows("SELECT * FROM jobs WHERE content_key=? AND state='done' AND outcome='completed' "
                          "AND definitive=1 AND finished_at>=? AND result_json IS NOT NULL "
                          "ORDER BY finished_at DESC LIMIT 1",
                          (content_key, now - self.result_days * 86400 if since is None else since))
        if not rows:
            return None
        if kernel_replay is not None:
            result = _result_for_waiter(rows[0], kernel_replay)
            if result.get("definitive") is False:
                return None
            rows[0]["result"] = result
        try:
            with self._lock:
                self._db.execute("INSERT INTO reuses(at,job_id,lane,age_seconds) VALUES(?,?,?,?)",
                                 (now, rows[0]["id"], rows[0]["lane"], max(0.0, now - rows[0]["finished_at"])))
        except sqlite3.Error:
            pass  # Only a count: a full disk, say, must not cost the reuse.
        return rows[0]

    def estimate(self, key: str) -> dict[str, Any] | None:
        rows = self._rows("SELECT * FROM estimates WHERE key=?", (key,))
        return rows[0] if rows else None

    def record_estimate(self, key: str, *, memory: int, committed: int, processes: int, seconds: float) -> None:
        """The observed peak of jobs like this one: a higher one at once, a lower one a tenth at
        a time, since a check Lake answered from its cache measures far less than a rebuild."""
        with self._lock:
            self._db.execute(
                "INSERT INTO estimates(key,memory,committed,processes,seconds,samples,updated_at) "
                "VALUES(?,?,?,?,?,1,?) ON CONFLICT(key) DO UPDATE SET "
                "memory=MAX(excluded.memory,CAST(memory*0.9 AS INTEGER)),"
                "committed=MAX(excluded.committed,CAST(committed*0.9 AS INTEGER)),"
                "processes=excluded.processes,seconds=excluded.seconds,"
                "samples=samples+1,updated_at=excluded.updated_at",
                (key, memory, committed, processes, seconds, time.time()))

    def settings(self) -> dict[str, Any]:
        """The settings the operator changed (LeanService.set_settings): they stand in for
        project.toml's until they are reset."""
        with self._lock:
            return {row["name"]: json.loads(row["value_json"])
                    for row in self._db.execute("SELECT name,value_json FROM settings")}

    def set_setting(self, name: str, value: Any) -> None:
        """Keep the operator's value of a setting; None gives it back to project.toml."""
        self.set_settings({name: value})

    def set_settings(self, values: dict[str, Any]) -> None:
        """Persist one application of the dashboard controls as a single transaction."""
        with self._lock:
            self._db.execute("BEGIN")
            try:
                for name, value in values.items():
                    if value is None:
                        self._db.execute("DELETE FROM settings WHERE name=?", (name,))
                    else:
                        self._db.execute("INSERT INTO settings(name,value_json,updated_at) VALUES(?,?,?) ON CONFLICT(name) "
                                         "DO UPDATE SET value_json=excluded.value_json,updated_at=excluded.updated_at",
                                         (name, json.dumps(value), time.time()))
                self._db.execute("COMMIT")
            except BaseException:
                self._db.execute("ROLLBACK")
                raise

    def module_sizes(self) -> dict[str, tuple[int, float]]:
        """What each module's compile held at its peak, in bytes, and the seconds it ran, when it
        last ran in full (permits.py)."""
        with self._lock:
            return {row["module"]: (row["memory"], row["seconds"])
                    for row in self._db.execute("SELECT module,memory,seconds FROM modules")}

    def record_modules(self, measured: Iterable[tuple[str, int, float]]) -> None:
        """Modules whose compiles ended: module, the size it now has, the seconds its compile
        runs, as the permits keep them (Permits._record decides how far one compile moves them)."""
        now = time.time()
        with self._lock:
            self._db.execute("BEGIN")
            try:
                self._db.executemany(
                    "INSERT INTO modules(module,memory,seconds,samples,updated_at) VALUES(?,?,?,1,?) "
                    "ON CONFLICT(module) DO UPDATE SET memory=excluded.memory,"
                    "seconds=excluded.seconds,samples=samples+1,updated_at=excluded.updated_at",
                    [(module, memory, seconds, now) for module, memory, seconds in measured])
                self._db.execute("COMMIT")
            except BaseException:
                self._db.execute("ROLLBACK")
                raise

    def sample(self, **fields: Any) -> None:
        names = ",".join(fields)
        with self._lock:
            self._db.execute(f"INSERT OR REPLACE INTO machine_samples({names}) VALUES({','.join('?' * len(fields))})",
                             tuple(fields.values()))

    def prune(self, now: float) -> dict[str, int]:
        with self._lock:
            # A module that has not compiled for as long as telemetry is kept is gone or renamed.
            self._db.execute("DELETE FROM modules WHERE updated_at<?", (now - TELEMETRY_DAYS * 86400,))
        # Only a service's first expiry, or one after the clock went back, looks at every job
        # that ever finished: later ones begin where the one before ended.
        before = now - self.result_days * 86400
        counts = _prune(self._db, now, self.result_days, self._lock, self._expired if self._expired <= before else 0.0)
        self._expired = before
        return counts

    def telemetry(self, since: float) -> dict[str, Any]:
        """Per lane: jobs, queue and running time, CPU time and peak memory; the machine's load."""
        lanes: dict[str, dict[str, Any]] = {}
        # These columns lie behind a job's result in its row: over the kept results the search may
        # read gigabytes, so it does not take the lock.
        for row in self._read("SELECT lane,outcome,queue_seconds,run_seconds,cpu_seconds,peak_private_memory,"
                              "peak_committed_memory,threads,requeues,suspensions FROM jobs INDEXED BY jobs_finished "
                              "WHERE finished_at>=? AND started_at IS NOT NULL", (since,)):
            lane = lanes.setdefault(row["lane"], {"jobs": 0, "outcomes": {}, "queue_seconds": [], "run_seconds": [],
                                                   "cpu_seconds": 0.0, "peak_private_memory": 0,
                                                   "peak_committed_memory": 0, "requeues": 0, "suspensions": 0})
            lane["jobs"] += 1
            lane["outcomes"][row["outcome"]] = lane["outcomes"].get(row["outcome"], 0) + 1
            for name in ("queue_seconds", "run_seconds"):
                if row[name] is not None:
                    lane[name].append(row[name])
            lane["cpu_seconds"] += row["cpu_seconds"] or 0.0
            for name in ("peak_private_memory", "peak_committed_memory"):
                lane[name] = max(lane[name], row[name] or 0)
            lane["requeues"] += row["requeues"]
            lane["suspensions"] += row["suspensions"]
        for lane in lanes.values():
            for name in ("queue_seconds", "run_seconds"):
                values = sorted(lane.pop(name))
                lane[name] = ({"mean": sum(values) / len(values), "p50": values[len(values) // 2],
                               "p95": values[min(len(values) - 1, int(len(values) * 0.95))], "max": values[-1]}
                              if values else None)
        machine = self._read("SELECT count(*) AS samples,avg(cpu_busy) AS cpu_busy,min(memory_available) AS "
                             "memory_available_min,avg(threads_in_use) AS threads_in_use,max(queued) AS queued_max "
                             "FROM machine_samples WHERE at>=?", (since,))[0]
        # How old a result was when it was reused: what result_days should cover.
        ages = sorted(row["age_seconds"] for row in self._read("SELECT age_seconds FROM reuses WHERE at>=?", (since,)))
        reuses = {"count": len(ages), "result_days": self.result_days,
                  **({"age_hours_p50": ages[len(ages) // 2] / 3600,
                      "age_hours_p95": ages[min(len(ages) - 1, int(len(ages) * 0.95))] / 3600,
                      "age_hours_max": ages[-1] / 3600} if ages else {})}
        return {"since": since, "lanes": lanes, "machine": machine, "reuses": reuses}


def compact(path: Path, *, result_days: float = RESULT_DAYS, now: float | None = None) -> dict[str, Any]:
    """Rewrite the database at `path`, with the service stopped, into a copy that keeps only what
    `result_days` keeps and gives freed pages back as it goes (incremental auto-vacuum), then put
    it in place. A plain VACUUM needs about as much free space as the file; this needs only the
    size of the copy. The bytes before and after."""
    path = Path(path)
    before = path.stat().st_size + sum(
        (path.with_name(path.name + suffix).stat().st_size for suffix in ("-wal", "-shm")
         if path.with_name(path.name + suffix).exists()), 0)
    copy = path.with_name(path.name + ".compact")
    copy.unlink(missing_ok=True)
    db = sqlite3.connect(str(path), isolation_level=None)
    try:
        # The expiry searches by this index; a database the service has not opened may lack it.
        db.execute("CREATE INDEX IF NOT EXISTS jobs_finished ON jobs(finished_at)")
        counts = _prune(db, time.time() if now is None else now, result_days)
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        db.execute("PRAGMA auto_vacuum=INCREMENTAL")  # VACUUM INTO writes the copy with it.
        db.execute("VACUUM INTO ?", (str(copy),))
    finally:
        db.close()
    check = sqlite3.connect(str(copy))
    try:
        if check.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
            raise sqlite3.DatabaseError("The compacted copy failed its integrity check; the original is unchanged")
        if check.execute("PRAGMA auto_vacuum").fetchone()[0] != 2:
            raise sqlite3.DatabaseError("The compacted copy does not free pages as it goes; the original is unchanged")
    finally:
        check.close()
    for suffix in ("-wal", "-shm"):
        path.with_name(path.name + suffix).unlink(missing_ok=True)
    os.replace(copy, path)
    return {**counts, "bytes_before": before, "bytes_after": path.stat().st_size}
