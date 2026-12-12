"""Operator edits of the Library from outside the task pipeline (docs/library-edits.md).

An edit is a change set made against a named base commit: the files of a directory on the hub's
machine to write, at the same Library-relative paths, and paths to delete. Its manifest is frozen
when its source is first read. It passes the one door every publication passes:

- check, at any time and without any lock: the change set is applied to the current head by the
  three-way rule of a batch's source tree (RepositoryStore.freeze_edit), and a conflict refuses
  it with the conflicting paths; then the checks that need no task contract, and the domain's
  validation of the exact final tree (for a Lean Library, the Integrator round's), run;
- publish, at a batch boundary. From the request on the edit holds the door: no batch is
  admitted, and an open batch not yet bound to the head is not handed to the Integrator. The
  edit waits until no batch is bound to the head (a round prepared, frozen, validated or being
  published, or the Integrator working on the batch now), applies itself to the head of that
  moment, validates that exact tree, records its intent, moves the branch through
  RepositoryStore.publish with its frozen receipt, records the publication and lets go. A
  conflict, a failed validation, a cancel, a restart and the end of the hold's life let go too;
  an intent recorded before a crash is reconciled against the exact head.

Nothing of it runs on the coordination thread but its ledger writes: the RunDriver's timer starts
each edit's work (tend_library_edits), Git work runs in pools.INTEGRATION and source checks in
pools.SOURCES.
"""
from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from contextlib import nullcontext
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from ..bootstrap_pins import EXTERNAL_DIRECTORY, LOCK_NAME
from . import instance_wording, pools
from .errors import HubError, ValidationContinues
from .git_transport import STATE_DIRECTORY
from .knowledge import documentation_report
from .models import Role
from .repository import EditConflict, HeadMoved, RepositoryError
from .repository import _relative as repository_path
from .storage import canonical, collected_thread_call

logger = logging.getLogger(__name__)

EDIT_STATES = ("checking", "checked", "refused", "publishing", "published", "cancelled")
# Of an edit being published: waiting at the door, applying itself to the head, validating that
# tree, committing (its intent is recorded and the branch moves).
EDIT_PHASES = ("waiting", "applying", "validating", "committing")
HOLD_MINUTES = 6 * 60
HOLD_MAX_MINUTES = 2 * 24 * 60
DOOR_POLL_SECONDS = 2.0
# How often the timer looks for due edits when no command marked one due: it also ends holds
# whose life is over and takes up again work that stopped.
SCAN_SECONDS = 30.0
MAX_SUMMARY = 2000
MAX_DELETIONS_BYTES = 16 * 1024 * 1024
_UNSAFE_PARTS = frozenset({".", "..", ".git", ".task-based", ".taskhub-integration", ".private"})
# The files at the top of a Lean Library that name its environment. An edit's validation builds in
# the project's registered environment, not in what these files say, so it cannot judge a change of
# them; changing the environment is a migration of the project, not an edit of the Library.
ENVIRONMENT_FILES = frozenset({LOCK_NAME, "lean-toolchain", "lake-manifest.json", "lakefile.lean", "lakefile.toml"})
# Checks of a candidate that need its task contract, which an edit has not.
CONTRACT_CHECKS = (
    "the candidate record's schema and publication policy (validate_publication)",
    "the binding of a candidate to its task revision and to the environment its task pins",
    "the publication paths of a note candidate (validate_note_publication_paths)",
    "each contribution's machine validation under its own policy (proof, development, metadata)",
    "independent review, and the original validation every batch item needs",
)
EXPIRED = ("The hold's life ended before the edit was published; it let go of the door. Publish it again, "
           "with a longer hold if a batch keeps the head for long.")
RESTARTED = "TaskHub restarted before the edit was published; it let go of the door. Publish it again."

LIBRARY_EDIT_SCHEMA = """
CREATE TABLE IF NOT EXISTS library_edits(
 id TEXT PRIMARY KEY,state TEXT NOT NULL,phase TEXT,base_commit TEXT NOT NULL,summary TEXT NOT NULL,
 source_json TEXT NOT NULL,change_sha TEXT,written INTEGER,deleted INTEGER,check_json TEXT,
 target_head TEXT,commit_sha TEXT,snapshot_sha TEXT,validation_json TEXT,hold_minutes INTEGER,
 publish_requested_at INTEGER,hold_expires_at INTEGER,door_opened_at INTEGER,error TEXT,
 tries INTEGER NOT NULL DEFAULT 1,created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL,ended_at INTEGER);
CREATE INDEX IF NOT EXISTS library_edits_state ON library_edits(state);
CREATE UNIQUE INDEX IF NOT EXISTS one_publishing_library_edit ON library_edits((1)) WHERE state='publishing';
CREATE TABLE IF NOT EXISTS library_edit_publications(
 commit_sha TEXT PRIMARY KEY,edit_id TEXT NOT NULL UNIQUE REFERENCES library_edits(id),
 previous_head TEXT NOT NULL,base_commit TEXT NOT NULL,snapshot_sha TEXT NOT NULL,change_sha TEXT NOT NULL,
 paths INTEGER NOT NULL,written INTEGER NOT NULL,deleted INTEGER NOT NULL,lean_changed INTEGER NOT NULL,
 summary TEXT NOT NULL,requested_at INTEGER NOT NULL,created_at INTEGER NOT NULL);
"""
for _column, _values in (("state", EDIT_STATES), ("phase", EDIT_PHASES)):
    _allowed = ",".join("'" + value + "'" for value in _values)
    for _operation in ("INSERT", "UPDATE"):
        LIBRARY_EDIT_SCHEMA += f"""
CREATE TRIGGER IF NOT EXISTS library_edits_{_column}_{_operation.lower()}
 BEFORE {_operation} ON library_edits WHEN NEW.{_column} IS NOT NULL AND NEW.{_column} NOT IN ({_allowed})
 BEGIN SELECT RAISE(ABORT, 'Invalid library_edits {_column}'); END;
"""


class LibraryEditRefused(ValueError):
    """The edit's own input is refused: a missing source, a path the Library does not take."""


def edit_path_problem(path: Any, *, packages: bool = False, environment: bool = False) -> str | None:
    """Why the Library does not take `path` from an edit, or None. The rules are those every
    contribution meets: the repository's (unsafe characters, reserved names, drafts, graphs) and
    those of a candidate's publication paths; the top-level names Git sync publishes beside
    the Library (taskhub/ always, external/ while the repository keeps vendored packages); and,
    with `environment` (a Lean Library), the files that name its environment (ENVIRONMENT_FILES)."""
    if not isinstance(path, str):
        return "not a path"
    try:
        repository_path(path)
    except RepositoryError as error:
        return str(error)
    parts = path.split("/")
    if (path.startswith("/") or ":" in path or "\\" in path or "" in parts
            or any(part.upper().casefold() in _UNSAFE_PARTS for part in parts)):
        return "not a safe relative source path"
    top = parts[0].upper().casefold()
    if top == STATE_DIRECTORY:
        return f"{STATE_DIRECTORY}/ is where Git sync publishes TaskHub's state"
    if packages and top == EXTERNAL_DIRECTORY:
        return f"{EXTERNAL_DIRECTORY}/ is where Git sync publishes the vendored packages"
    if environment and len(parts) == 1 and path.casefold() in {name.casefold() for name in ENVIRONMENT_FILES}:
        return ("it names the Library's environment, which an edit's validation does not read: changing the "
                "environment is a migration of the project, not an edit")
    return None


def latest_recorded_publication(c) -> str | None:
    """The commit of the Library's latest recorded publication, a batch's or an edit's; None
    before the first. A ledger from before edits existed has only batches."""
    if c.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='library_edit_publications'").fetchone():
        row = c.execute("SELECT commit_sha FROM (SELECT commit_sha,created_at,rowid AS number,0 AS kind "
                        "FROM repository_publications UNION ALL SELECT commit_sha,created_at,rowid,1 "
                        "FROM library_edit_publications) ORDER BY created_at DESC,kind DESC,number DESC LIMIT 1"
                        ).fetchone()
    else:
        row = c.execute("SELECT commit_sha FROM repository_publications "
                        "ORDER BY created_at DESC,rowid DESC LIMIT 1").fetchone()
    return row[0] if row else None


def _changes_lean(paths: list[str]) -> bool:
    """Whether an edit needs the Lean validation: it changes or deletes anything but Markdown."""
    return any(not path.lower().endswith(".md") for path in paths)


def _text(value: Any, name: str, limit: int) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > limit or "\0" in value:
        raise HubError("INVALID_INPUT", f"{name} is nonempty text of at most {limit} characters", 422)
    return value


class LibraryEdits:
    if TYPE_CHECKING:
        db: Any
        clock: Any
        config: Any
        blobs: Any
        reports: Any
        _role: Any
        _event: Any
        _repository: Any
        _task: Any
        _wake: Any
        _refresh_waits: Any

    # Commands: operator only, each in one ledger transaction; the work runs afterwards.

    def _library_edit_command(self, c, name, p, actor):
        handler = LIBRARY_EDIT_OPERATIONS.get(name)
        if handler is None:
            raise HubError("UNKNOWN_COMMAND", "Unknown Library operation", 404)
        self._role(actor, Role.OPERATOR)
        return handler(self, c, p)

    def _edit_stage(self, c, p):
        """library.edit.stage: `base_commit`, `summary`, and `source_dir` (an absolute directory
        whose files are written at the same Library paths), `deletions` (paths), `deletions_file`
        (an absolute file naming one path a line), or several of them. Its check starts at once."""
        allowed = {"base_commit", "summary", "source_dir", "deletions", "deletions_file"}
        if set(p) - allowed:
            raise HubError("INVALID_INPUT", "A Library edit takes only " + ", ".join(sorted(allowed)), 422)
        repository = self._repository()
        base = p.get("base_commit")
        if not isinstance(base, str) or not re.fullmatch(r"[0-9a-f]{40}", base):
            raise HubError("INVALID_INPUT", "base_commit is the full commit ID the edit was made against", 422)
        summary = _text(p.get("summary"), "summary", MAX_SUMMARY)
        source, listed = p.get("source_dir"), p.get("deletions_file")
        for name, value in (("source_dir", source), ("deletions_file", listed)):
            if value is not None and (not isinstance(value, str) or not value or "\0" in value
                                      or not Path(value).is_absolute()):
                raise HubError("INVALID_INPUT", f"{name} is an absolute path on the hub's machine", 422)
        deletions = p.get("deletions", [])
        if (not isinstance(deletions, list) or len(deletions) > repository.max_files
                or not all(isinstance(path, str) for path in deletions)):
            raise HubError("INVALID_INPUT", f"deletions lists at most {repository.max_files} paths", 422)
        problems = [f"{path}: {problem}" for path in deletions
                    if (problem := edit_path_problem(path, environment=self.config.domain == "lean"))]
        if problems:
            raise HubError("INVALID_PATH", "The Library does not take these paths: " + "; ".join(problems[:20]), 422)
        if source is None and listed is None and not deletions:
            raise HubError("INVALID_INPUT", "An edit writes files (source_dir), deletes paths (deletions or "
                           "deletions_file), or both", 422)
        edit_id, now = uuid4().hex, self.clock()
        c.execute("INSERT INTO library_edits(id,state,base_commit,summary,source_json,created_at,updated_at) "
                  "VALUES(?,'checking',?,?,?,?,?)",
                  (edit_id, base, summary, canonical({"source_dir": source, "deletions": sorted(set(deletions)),
                                                      "deletions_file": listed}), now, now))
        self._event(c, "library.edit_staged", edit_id, {"base_commit": base, "summary": summary,
                                                        "source_dir": source, "deletions": len(deletions),
                                                        "deletions_file": listed})
        self._library_edits_due()
        return self._library_edit_view(c, edit_id)

    def _edit_check(self, c, p):
        """library.edit.check `edit_id`: check a checked or refused edit again against the head of
        now. Its change set stays the one first read."""
        edit = self._library_edit_row(c, p)
        if edit["state"] != "checking":
            if edit["state"] not in {"checked", "refused"}:
                raise HubError("LIBRARY_EDIT_STATE", f"An edit {edit['state']} is not checked again", 409)
            c.execute("UPDATE library_edits SET state='checking',error=NULL,tries=tries+1,updated_at=? WHERE id=?",
                      (self.clock(), edit["id"]))
            self._event(c, "library.edit_check_requested", edit["id"], {})
            self._library_edits_due()
        return self._library_edit_view(c, edit["id"])

    def _edit_publish(self, c, p):
        """library.edit.publish `edit_id`, `hold_minutes` (how long the edit may hold the door
        before it has recorded its intent; HOLD_MINUTES unless given)."""
        edit = self._library_edit_row(c, p)
        if edit["state"] == "publishing":
            return self._library_edit_view(c, edit["id"])
        if edit["state"] != "checked":
            raise HubError("LIBRARY_EDIT_NOT_CHECKED", "Only an edit whose last check passed is published; "
                           f"this one is {edit['state']}", 409)
        holder = c.execute("SELECT id FROM library_edits WHERE state='publishing'").fetchone()
        if holder is not None:
            raise HubError("LIBRARY_DOOR_HELD", f"Library edit {holder[0]} is being published; publish this one "
                           "after it", 409)
        minutes = p.get("hold_minutes", HOLD_MINUTES)
        if type(minutes) is not int or not 1 <= minutes <= HOLD_MAX_MINUTES:
            raise HubError("INVALID_INPUT", f"hold_minutes is a whole number from 1 to {HOLD_MAX_MINUTES}", 422)
        now = self.clock()
        c.execute("UPDATE library_edits SET state='publishing',phase='waiting',tries=tries+1,hold_minutes=?,"
                  "publish_requested_at=?,hold_expires_at=?,door_opened_at=NULL,target_head=NULL,commit_sha=NULL,"
                  "snapshot_sha=NULL,validation_json=NULL,error=NULL,updated_at=? WHERE id=?",
                  (minutes, now, now + minutes * 60_000, now, edit["id"]))
        self._event(c, "library.edit_publish_requested", edit["id"],
                    {"hold_minutes": minutes, "expires_at": now + minutes * 60_000})
        self._library_edits_due()
        return self._library_edit_view(c, edit["id"])

    def _edit_cancel(self, c, p):
        """library.edit.cancel `edit_id`, `reason`: end the edit; one that holds the door lets go,
        unless it is already moving the branch (committing)."""
        edit = self._library_edit_row(c, p)
        reason = p.get("reason")
        if reason is not None:
            reason = _text(reason, "reason", MAX_SUMMARY)
        if edit["state"] in {"published", "cancelled"}:
            raise HubError("LIBRARY_EDIT_ENDED", f"The edit is already {edit['state']}", 409)
        if edit["state"] == "publishing" and edit["phase"] == "committing":
            raise HubError("LIBRARY_EDIT_COMMITTING", "The edit is moving the Library's head; it is published or "
                           "refused within moments", 409)
        now = self.clock()
        c.execute("UPDATE library_edits SET state='cancelled',phase=NULL,error=?,ended_at=?,updated_at=? WHERE id=?",
                  (reason, now, now, edit["id"]))
        self._event(c, "library.edit_cancelled", edit["id"],
                    {"reason": reason, "released": edit["state"] == "publishing"})
        self._library_edits_due()  # The next pass stops its work.
        return self._library_edit_view(c, edit["id"])

    def _edit_status(self, c, p):
        """library.edit.status: one edit (`edit_id`), or the door and the latest edits."""
        if p.get("edit_id") is not None:
            return self._library_edit_view(c, self._library_edit_row(c, p)["id"])
        edits = [dict(row) for row in c.execute(
            "SELECT id,state,phase,summary,base_commit,commit_sha,error,created_at,updated_at,ended_at "
            "FROM library_edits ORDER BY created_at DESC,id LIMIT 20")]
        return {"door": self._library_door(c), "edits": edits, "publications": self._library_edit_publications(c)}

    async def library_edit_status(self, edit_id: str | None = None) -> dict:
        """What library.edit.status answers, read without a command or its receipt
        (GET /v1/library/edits); the CLI polls it."""
        return await self.db.read(lambda c: self._edit_status(c, {"edit_id": edit_id}))

    # Views and the door.

    @staticmethod
    def _library_edit_row(c, p) -> dict:
        edit_id = p.get("edit_id")
        if not isinstance(edit_id, str) or not edit_id:
            raise HubError("INVALID_INPUT", "edit_id names a Library edit", 422)
        row = c.execute("SELECT * FROM library_edits WHERE id=?", (edit_id,)).fetchone()
        if row is None:
            raise HubError("NOT_FOUND", f"No Library edit {edit_id}", 404)
        return dict(row)

    def _library_edit_view(self, c, edit_id: str) -> dict:
        result = self._library_edit_row(c, {"edit_id": edit_id})
        for name in ("source", "check", "validation"):
            raw = result.pop(name + "_json")
            result[name] = json.loads(raw) if raw else None
        publication = c.execute("SELECT * FROM library_edit_publications WHERE edit_id=?", (edit_id,)).fetchone()
        result["publication"] = dict(publication) if publication else None
        if result["state"] == "publishing":
            result["door"] = self._library_door(c)
        return result

    @staticmethod
    def _library_edit_publications(c, limit: int = 20) -> list[dict]:
        return [dict(row) for row in c.execute(
            "SELECT * FROM library_edit_publications ORDER BY created_at DESC,rowid DESC LIMIT ?", (limit,))]

    @staticmethod
    def _library_door_held(c) -> bool:
        """Whether an edit holds the door: from its publish request until it lets go."""
        return c.execute("SELECT 1 FROM library_edits WHERE state='publishing' LIMIT 1").fetchone() is not None

    @staticmethod
    def _library_door_entered(c) -> bool:
        """Whether an edit is past waiting: applying itself to the head, validating or committing."""
        return c.execute("SELECT 1 FROM library_edits WHERE state='publishing' AND phase<>'waiting' LIMIT 1"
                         ).fetchone() is not None

    @staticmethod
    def _door_blocker(c) -> dict | None:
        """What keeps a waiting edit out of the door: the open batch while it is bound to the head
        (a workspace prepared on it, a round frozen, validated or being published) or while the
        Integrator works on it now, which may bind it at any moment. None when the door is free."""
        row = c.execute("SELECT b.id,b.state,b.workspace_id,w.active_attempt FROM integration_batches b "
                        "JOIN workers w ON w.id=b.worker_id WHERE b.ended_at IS NULL").fetchone()
        if row is None:
            return None
        if row["state"] != "collecting" or row["workspace_id"] is not None:
            return {"batch_id": row["id"], "state": row["state"], "reason": "a round of it is bound to the head"}
        if row["active_attempt"] is not None:
            return {"batch_id": row["id"], "state": row["state"], "reason": "the Integrator is working on it"}
        return None

    def _library_door(self, c) -> dict | None:
        row = c.execute("SELECT id,phase,publish_requested_at,hold_expires_at,door_opened_at FROM library_edits "
                        "WHERE state='publishing'").fetchone()
        if row is None:
            return None
        result = {"edit_id": row["id"], "phase": row["phase"], "requested_at": row["publish_requested_at"],
                  "expires_at": row["hold_expires_at"], "entered_at": row["door_opened_at"]}
        if row["phase"] == "waiting":
            result["waiting_for"] = self._door_blocker(c)
        return result

    def _release_library_door(self, c, edit_id: str, state: str, reason: str, *, committing: bool = False,
                              check: dict | None = None) -> bool:
        """Let go of the door: the edit returns to `state` (checked: it may be published again;
        refused: its change was found wrong). Never from committing unless `committing`: an
        intent recorded is reconciled against the exact head, not dropped."""
        phases = EDIT_PHASES if committing else EDIT_PHASES[:3]
        assignments, values = "state=?,phase=NULL,error=?,updated_at=?", [state, reason[:4000], self.clock()]
        if check is not None:
            assignments += ",check_json=?"
            values.append(canonical(check))
        updated = c.execute(f"UPDATE library_edits SET {assignments} WHERE id=? AND state='publishing' AND phase "
                            f"IN ({','.join('?' * len(phases))})", (*values, edit_id, *phases)).rowcount
        if not updated:
            return False
        self._event(c, "library.edit_released", edit_id, {"state": state, "reason": reason[:1000]})
        return True

    def _recover_library_edits(self, c) -> None:
        """At start, inside its transaction: an edit holding the door without a recorded intent
        lets go; one committing keeps it, and its work reconciles it against the exact head."""
        for row in c.execute("SELECT id FROM library_edits WHERE state='publishing' AND phase<>'committing'"
                             ).fetchall():
            self._release_library_door(c, row["id"], "checked", RESTARTED)
        self._library_edits_due()

    # The work of each edit, outside the coordination thread.

    def _library_edits_due(self) -> None:
        self.__dict__["_library_edit_due"] = True

    def library_edit_tasks(self) -> list[asyncio.Task]:
        """The edits' running work, for the service to stop."""
        tasks = list(self.__dict__.get("_library_edit_jobs", {}).values())
        scan = self.__dict__.get("_library_edit_scan")
        return [task for task in [*tasks, scan] if task is not None and not task.done()]

    def tend_library_edits(self) -> None:
        """Start the work of each due edit; the RunDriver's timer calls this every second. The
        ledger is read when a command marked an edit due, else every SCAN_SECONDS."""
        jobs: dict[str, asyncio.Task] = self.__dict__.setdefault("_library_edit_jobs", {})
        for edit_id, task in list(jobs.items()):
            if task.done():
                jobs.pop(edit_id)
        scan = self.__dict__.get("_library_edit_scan")
        if scan is not None and not scan.done():
            return
        if not self.__dict__.get("_library_edit_due", True) and time.monotonic() < self.__dict__.get(
                "_library_edit_scan_at", 0.0):
            return
        self.__dict__["_library_edit_due"] = False
        self.__dict__["_library_edit_scan_at"] = time.monotonic() + SCAN_SECONDS
        self.__dict__["_library_edit_scan"] = asyncio.create_task(self._scan_library_edits(),
                                                                  name="taskhub-library-edits")

    async def _scan_library_edits(self) -> None:
        jobs: dict[str, asyncio.Task] = self.__dict__.setdefault("_library_edit_jobs", {})
        try:
            rows = await self.db.read(lambda c: [dict(row) for row in c.execute(
                "SELECT id,state,phase,hold_expires_at FROM library_edits WHERE state IN ('checking','publishing')")])
        except Exception as error:
            logger.warning("Reading the Library edits due failed: %s", error)
            return
        due = {row["id"] for row in rows}
        for edit_id, task in list(jobs.items()):
            if edit_id not in due and not task.done():
                task.cancel()  # Cancelled meanwhile; the cancel let go of the door.
        now = self.clock()
        for row in rows:
            running = jobs.get(row["id"])
            if (row["state"] == "publishing" and row["phase"] != "committing"
                    and row["hold_expires_at"] is not None and now >= row["hold_expires_at"]):
                released = await self.db.call(lambda c, edit_id=row["id"]: self._release_library_door(
                    c, edit_id, "checked", EXPIRED), write=True)
                if released and running is not None:
                    running.cancel()
                continue
            if running is None or running.done():
                jobs[row["id"]] = asyncio.create_task(self._library_edit_job(row["id"]),
                                                      name=f"taskhub-library-edit-{row['id']}")

    async def _library_edit_job(self, edit_id: str) -> None:
        try:
            await self.drive_library_edit(edit_id)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Library edit %s stopped; its work is taken up again within %.0f seconds",
                             edit_id, SCAN_SECONDS)

    async def drive_library_edit(self, edit_id: str, *, wait_for_door: bool = True) -> dict:
        """Do the due work of one edit, its check or its publication, to its next settled state,
        and return it. Without `wait_for_door` a publication whose door a batch keeps lets go at
        once (a command outside the service, where no Integrator finishes that batch)."""
        locks: dict[str, asyncio.Lock] = self.__dict__.setdefault("_library_edit_locks", {})
        async with locks.setdefault(edit_id, asyncio.Lock()):
            edit = await self.db.read(lambda c: self._library_edit_row(c, {"edit_id": edit_id}))
            if edit["state"] == "checking":
                await self._check_library_edit(edit)
            elif edit["state"] == "publishing":
                await self._publish_library_edit(edit, wait_for_door)
            return await self.db.read(lambda c: self._library_edit_view(c, edit_id))

    def _library_edit_plugin(self):
        from .plugins import load_plugin
        return load_plugin(self.config.domain)

    async def _capture_library_edit(self, edit: dict) -> str:
        """Freeze the edit's change set from its source, once: the manifest's blob."""
        source = json.loads(edit["source_json"])
        change = await pools.run(pools.INTEGRATION, self._read_library_edit_source, source)

        def record(c):
            c.execute("UPDATE library_edits SET change_sha=?,written=?,deleted=?,updated_at=? "
                      "WHERE id=? AND change_sha IS NULL",
                      (change["sha"], change["written"], change["deleted"], self.clock(), edit["id"]))
            return c.execute("SELECT change_sha FROM library_edits WHERE id=?", (edit["id"],)).fetchone()[0]
        return await self.db.call(record, write=True)

    def _read_library_edit_source(self, source: dict) -> dict:
        """The change set: each file of the source directory by its path there (a snapshot: what
        a snapshot leaves out, .git, .lake, .private and the like, is not read) and the paths to
        delete, checked against the Library's path rules."""
        repository = self._repository()
        writes: dict[str, str] = {}
        if source["source_dir"] is not None:
            directory = Path(source["source_dir"])
            if not directory.is_dir():
                raise LibraryEditRefused(f"The source {directory} is not a directory on the hub's machine")
            try:
                manifest = self.blobs.snapshot(directory, max_files=repository.max_files,
                                               max_bytes=repository.max_bytes, exact=True, remember=False)
            except ValueError as error:  # A linked file, a limit; a failing disk stays an OSError.
                raise LibraryEditRefused(f"The source {directory} cannot be read as an edit: {error}") from error
            writes = {item["path"]: item["sha256"] for item in self.blobs.get_json(manifest)["files"]}
        deletions = set(source["deletions"])
        if source["deletions_file"] is not None:
            listed = Path(source["deletions_file"])
            if not listed.is_file() or listed.stat().st_size > MAX_DELETIONS_BYTES:
                raise LibraryEditRefused(f"The deletions file {listed} is not a file of at most "
                                         f"{MAX_DELETIONS_BYTES} bytes")
            try:
                lines = listed.read_bytes().decode("utf-8").splitlines()
            except UnicodeDecodeError as error:
                raise LibraryEditRefused(f"The deletions file {listed} is not UTF-8 text") from error
            for line in lines:
                if line.strip() and not line.lstrip().startswith("#"):
                    deletions.add(line.strip())
        if not writes and not deletions:
            raise LibraryEditRefused("The edit writes no file and deletes no path")
        if len(writes) + len(deletions) > repository.max_files:
            raise LibraryEditRefused(f"The edit names more than {repository.max_files} paths")
        packages = bool(repository.package_commits())
        problems = [f"{path}: {problem}" for path in sorted({*writes, *deletions})
                    if (problem := edit_path_problem(path, packages=packages,
                                                     environment=self.config.domain == "lean"))]
        both = sorted(set(writes) & deletions)
        problems += [f"{path}: both written and deleted" for path in both]
        if problems:
            raise LibraryEditRefused(f"The Library does not take {len(problems)} of the edit's paths: "
                                     + "; ".join(problems[:50]) + (" and more" if len(problems) > 50 else ""))
        change = {"writes": [{"path": path, "sha256": sha} for path, sha in sorted(writes.items())],
                  "deletes": sorted(deletions)}
        return {"sha": self.blobs.put_json(change), "written": len(writes), "deleted": len(deletions)}

    def _freeze_library_edit(self, edit: dict, change: str) -> dict:
        manifest = self.blobs.get_json(change)
        writes = {item["path"]: item["sha256"] for item in manifest["writes"]}
        message = (f"TaskHub operator edit of the Library\n\n{edit['summary']}\n\n"
                   f"Edit: {edit['id']}\nBase: {edit['base_commit']}\n")
        return self._repository().freeze_edit(self.blobs, edit["base_commit"], writes, manifest["deletes"], message)

    async def _try_library_edit(self, edit: dict, change: str, *, lane: str, frozen_hook=None) -> dict:
        """Apply the change set to the head and run every check: the outcome, with its verdict
        accepted, rejected (the change is wrong for this head) or unavailable (it could not be
        judged now). `lane` is where the domain's validation asks for its build: a check holds
        nothing and may build for hours, so it takes a validation's lane (`official`); the
        publication holds the door and builds little after its check, so it takes the
        Integrator's, as the round of a batch does."""
        applied = ["the Library's path rules (repository and publication paths, Git sync's reserved names)",
                   "the base is an ancestor of the head", "three-way application to the head, refused on conflict",
                   "the repository's file and byte limits, case collisions, a path as file and directory"]
        try:
            frozen = await pools.run(pools.INTEGRATION, self._freeze_library_edit, edit, change)
        except EditConflict as conflict:
            return {"verdict": "rejected", "reason": str(conflict), "conflicts": conflict.paths,
                    "checks": {"applied": applied[:3], "not_applied": []}}
        except (RepositoryError, LibraryEditRefused) as error:
            return {"verdict": "rejected", "reason": str(error), "checks": {"applied": applied, "not_applied": []}}
        outcome: dict[str, Any] = {
            "target_head": frozen["target_head"], "commit": frozen["commit"], "snapshot": frozen["snapshot"],
            "head_snapshot": frozen["head_snapshot"], "changed": len(frozen["changed_paths"]),
            "written": frozen["written"], "deleted": frozen["deleted"],
            "unchanged": len(frozen["unchanged_paths"]), "files": frozen["files"], "bytes": frozen["bytes"],
            "lean_changed": _changes_lean(frozen["changed_paths"])}
        if frozen_hook is not None:
            await frozen_hook(outcome)
        judged = await self._judge_library_edit(edit, frozen, lane)
        judged["checks"]["applied"][:0] = applied
        return {**outcome, **judged}

    async def _judge_library_edit(self, edit: dict, frozen: dict, lane: str) -> dict:
        applied: list[str] = []
        not_applied: list[str] = []
        checks = {"applied": applied, "not_applied": not_applied}

        def refused(reason: str, **details) -> dict:
            not_applied.extend(CONTRACT_CHECKS)
            return {"verdict": "rejected", "reason": reason, "checks": checks, **details}
        if instance_wording.enabled(self):
            wording = await pools.run(pools.SOURCES, lambda: instance_wording.judge(
                self.blobs, self.blobs.get_json(frozen["head_snapshot"])["files"],
                self.blobs.get_json(frozen["snapshot"])["files"], paths=frozen["changed_paths"]))
            applied.append("instance wording in the Lean and Markdown files the edit writes")
            if wording["lines"]:
                return refused(instance_wording.reason(wording, "edit"), instance_wording=wording)
        else:
            not_applied.append("instance wording ([repository] instance_wording is off)")
        notes = await collected_thread_call(documentation_report, self.blobs, frozen["head_snapshot"],
                                            frozen["snapshot"], False)
        if notes is not None:
            applied.append("public notes: wiki/README.md present, each changed page nonempty UTF-8")
            if notes["verdict"] != "accepted":
                return refused(notes["details"].get("reason", "The public notes are refused"), notes=notes)
        plugin = self._library_edit_plugin()
        validate = getattr(plugin, "validate_library_edit", None)
        report: dict | None = None
        if callable(validate):
            task, artifact = await self.db.read(lambda c: self._library_edit_basis(c, edit, frozen))
            bind = getattr(plugin, "validation_attempt", None)
            identity = f"{edit['id']}:{frozen['snapshot']}:{task['contract']['payload'].get('environment_artifact')}"
            try:
                # One attempt for each request of a check or a publication: work taken up again
                # after a restart finds its job, and a new request does not get an ended one.
                with bind("library-edit", identity, edit["tries"]) if callable(bind) else nullcontext():
                    found = await validate(self, task, artifact, frozen["snapshot"], frozen["changed_paths"],
                                           lane=lane)
            except ValidationContinues as continues:
                return {"verdict": "unavailable", "reason": str(continues), "checks": checks}
            report = await collected_thread_call(self.reports.report, found.model_dump(mode="json"))
            applied.extend(report["details"].get("checks", []))
            not_applied.extend(report["details"].get("not_applied", []))
            verdict = report["verdict"] if report["verdict"] in {"accepted", "unavailable"} else "rejected"
            if verdict == "accepted" and report.get("qualifications"):
                verdict = "rejected"
        else:
            check_tree = getattr(plugin, "validate_repository_snapshot", None)
            verdict = "accepted"
            if callable(check_tree):
                try:
                    await pools.run(pools.SOURCES, check_tree, self, frozen["snapshot"])
                except OSError as error:
                    return {"verdict": "unavailable", "reason": str(error), "checks": checks}
                except (ValueError, KeyError, TypeError) as error:
                    return refused(str(error))
                applied.append(f"the {plugin.name} domain's check of a Library tree")
            else:
                not_applied.append(f"a domain validation of the final tree (the {plugin.name} domain has none)")
        not_applied.extend(CONTRACT_CHECKS)
        result: dict[str, Any] = {"verdict": verdict, "checks": checks, "validation": report}
        if verdict != "accepted":
            result["reason"] = (report or {}).get("details", {}).get("reason") or "The final tree's validation failed"
        return result

    def _library_edit_basis(self, c, edit: dict, frozen: dict) -> tuple[dict, dict]:
        """The task and artifact a domain's validation of the final tree reads: no contract of
        any task, only the project's environment (the root task's, as the Integrator's task has)
        and the head the edit was applied to."""
        row = c.execute("SELECT root_task_id FROM project_lifecycle WHERE id=1").fetchone()
        environment = None
        if row is not None and row[0]:
            environment = self._task(c, row[0])["contract"].get("payload", {}).get("environment_artifact")
        identity = "library-edit-" + edit["id"]
        domain = self.config.domain
        contract = {"title": "Operator edit of the Library", "domain": domain, "kind": "integration",
                    "objective": "Validate the complete final Library tree of an operator edit.",
                    "acceptance_policy": "lean.build@1" if domain == "lean" else "general.peer@1",
                    "inputs": [environment] if environment else [],
                    "payload": {"environment_artifact": environment} if environment else {}}
        task = {"id": identity, "revision": 1, "contract": contract}
        artifact = {"id": identity, "kind": "library.edit", "task_id": identity, "task_revision": 1,
                    "producer": "operator", "snapshot": frozen["snapshot"], "data": {},
                    "integration_base_commit": frozen["target_head"], "input_refs": task["contract"]["inputs"]}
        return task, artifact

    async def _library_edit_overlaps(self, paths: set[str]) -> list[dict]:
        """For information: the contributions not yet published whose paths the edit changes, as
        staged, accepted for integration or included in the open batch."""
        def read(c):
            included = {row[0] for row in c.execute(
                "SELECT i.candidate_id FROM integration_batch_items i JOIN integration_batches b ON b.id=i.batch_id "
                "WHERE b.ended_at IS NULL AND i.state='included'")}
            accepted = {row[0] for row in c.execute(
                "SELECT candidate_id FROM review_requests WHERE state='integrating'")}
            found = []
            for row in c.execute("SELECT r.artifact_id,r.base_commit,r.paths_json,a.task_id FROM candidate_repositories r "
                                 "JOIN artifacts a ON a.id=r.artifact_id WHERE a.status='staged'"):
                shared = sorted(paths.intersection(json.loads(row["paths_json"])))
                if shared:
                    found.append({"candidate_id": row["artifact_id"], "task_id": row["task_id"],
                                  "base_commit": row["base_commit"], "paths": shared[:20], "shared": len(shared),
                                  "stage": "in the open batch" if row["artifact_id"] in included else
                                  "accepted, awaiting integration" if row["artifact_id"] in accepted else "staged"})
            return found
        return await self.db.read(read)

    async def _check_library_edit(self, edit: dict) -> None:
        try:
            change = edit["change_sha"] or await self._capture_library_edit(edit)
            outcome = await self._try_library_edit(edit, change, lane="official")
            manifest = await collected_thread_call(self.blobs.get_json, change)
            outcome["overlaps"] = await self._library_edit_overlaps(
                {item["path"] for item in manifest["writes"]} | set(manifest["deletes"]))
        except asyncio.CancelledError:
            raise
        except (LibraryEditRefused, RepositoryError) as error:
            outcome = {"verdict": "rejected", "reason": str(error)}
        except Exception as error:
            # Whatever else failed, the edit settles with the reason; left in `checking`, the timer
            # would start the same work again every SCAN_SECONDS.
            if not isinstance(error, (HubError, OSError, ValueError, KeyError, TypeError, TimeoutError)):
                logger.exception("Library edit %s: its check failed unexpectedly", edit["id"])
            outcome = {"verdict": "unavailable",
                       "reason": f"The edit could not be checked: {type(error).__name__}: {error}"}

        def record(c):
            row = c.execute("SELECT state FROM library_edits WHERE id=?", (edit["id"],)).fetchone()
            if row is None or row["state"] != "checking":
                return  # Cancelled meanwhile.
            accepted = outcome["verdict"] == "accepted"
            c.execute("UPDATE library_edits SET state=?,check_json=?,error=?,updated_at=? WHERE id=?",
                      ("checked" if accepted else "refused", canonical(outcome),
                       None if accepted else outcome.get("reason", "")[:4000], self.clock(), edit["id"]))
            self._event(c, "library.edit_checked", edit["id"], {
                "verdict": outcome["verdict"], "target_head": outcome.get("target_head"),
                "commit": outcome.get("commit"), "reason": (outcome.get("reason") or "")[:1000]})
        await self.db.call(record, write=True)

    async def _publish_library_edit(self, edit: dict, wait_for_door: bool) -> None:
        edit_id = edit["id"]
        if edit["phase"] != "committing":
            if edit["phase"] != "waiting":
                # This process's earlier work stopped inside the door: enter it again.
                await self.db.call(lambda c: c.execute(
                    "UPDATE library_edits SET phase='waiting',door_opened_at=NULL,updated_at=? WHERE id=? AND "
                    "state='publishing' AND phase IN ('applying','validating')", (self.clock(), edit_id)), write=True)
            if not await self._enter_library_door(edit_id, wait_for_door):
                return

            async def frozen(outcome: dict) -> None:
                await self.db.call(lambda c: c.execute(
                    "UPDATE library_edits SET phase='validating',target_head=?,commit_sha=?,snapshot_sha=?,"
                    "updated_at=? WHERE id=? AND state='publishing' AND phase='applying'",
                    (outcome["target_head"], outcome["commit"], outcome["snapshot"], self.clock(), edit_id)),
                    write=True)
            try:
                outcome = await self._try_library_edit(edit, edit["change_sha"], lane="integrator",
                                                       frozen_hook=frozen)
            except asyncio.CancelledError:
                raise
            except Exception as error:
                # Whatever else failed, the edit lets go of the door with the reason: taken up again
                # every SCAN_SECONDS, the same failure would keep every batch out for the hold's life.
                if not isinstance(error, (HubError, OSError, ValueError, KeyError, TypeError, TimeoutError)):
                    logger.exception("Library edit %s: its publication failed unexpectedly", edit_id)
                outcome = {"verdict": "unavailable",
                           "reason": f"The edit could not be validated: {type(error).__name__}: {error}"}
            if outcome["verdict"] != "accepted":
                state = "refused" if outcome["verdict"] == "rejected" else "checked"
                await self.db.call(lambda c: self._release_library_door(
                    c, edit_id, state, outcome.get("reason") or "The edit was not published",
                    check=outcome if state == "refused" else None), write=True)
                return
            if not await self.db.call(lambda c: self._intend_library_edit(c, edit_id, outcome), write=True):
                return
            commit, target = outcome["commit"], outcome["target_head"]
        else:
            commit, target = edit["commit_sha"], edit["target_head"]  # An intent a crash left.
        try:
            # publish() inside the transaction then only rereads the frozen receipt.
            await pools.collected(pools.INTEGRATION, self._repository().verify_publication, commit, target)
        except (RepositoryError, OSError, TimeoutError) as error:
            logger.warning("Library edit %s: its publication checks before the transaction did not complete "
                           "(the transaction repeats them): %s", edit_id, error)
        await self.db.call(lambda c: self._commit_library_edit(c, edit_id), write=True)

    async def _enter_library_door(self, edit_id: str, wait_for_door: bool) -> bool:
        """Wait until no batch is bound to the head, then enter: True. False when the edit let go
        or ended meanwhile (cancel, the end of its hold, or a batch it does not wait for)."""
        def enter(c):
            row = c.execute("SELECT state,phase,hold_expires_at FROM library_edits WHERE id=?", (edit_id,)).fetchone()
            if row is None or row["state"] != "publishing" or row["phase"] != "waiting":
                return False
            if self.clock() >= row["hold_expires_at"]:
                self._release_library_door(c, edit_id, "checked", EXPIRED)
                return False
            blocker = self._door_blocker(c)
            if blocker is not None:
                if wait_for_door:
                    return None
                self._release_library_door(c, edit_id, "checked", (
                    f"Batch {blocker['batch_id']} keeps the head ({blocker['reason']}), and this command does not "
                    "wait for it: publish through the running TaskHub service, which waits for the batch."))
                return False
            c.execute("UPDATE library_edits SET phase='applying',door_opened_at=?,updated_at=? WHERE id=?",
                      (self.clock(), self.clock(), edit_id))
            self._event(c, "library.edit_door_entered", edit_id, {})
            return True
        def still_waiting(c) -> bool:
            return c.execute("SELECT 1 FROM library_edits WHERE id=? AND state='publishing' AND phase='waiting' "
                             "AND hold_expires_at>?", (edit_id, self.clock())).fetchone() is not None
        while True:
            # The cheap look runs on a read connection; only a free door, or an edit no longer
            # waiting, takes a transaction.
            if (wait_for_door and await self.db.read(self._door_blocker) is not None
                    and await self.db.read(still_waiting)):
                await asyncio.sleep(DOOR_POLL_SECONDS)
                continue
            entered = await self.db.call(enter, write=True)
            if entered is not None:
                return entered
            await asyncio.sleep(DOOR_POLL_SECONDS)

    def _intend_library_edit(self, c, edit_id: str, outcome: dict) -> bool:
        """Record the durable intent before the branch moves: the exact head, commit and snapshot."""
        row = c.execute("SELECT state,phase,hold_expires_at FROM library_edits WHERE id=?", (edit_id,)).fetchone()
        if row is None or row["state"] != "publishing" or row["phase"] != "validating":
            return False
        if self.clock() >= row["hold_expires_at"]:
            self._release_library_door(c, edit_id, "checked", EXPIRED)
            return False
        head = self._repository().head()
        if head != outcome["target_head"]:
            self._release_library_door(c, edit_id, "checked", (
                f"The head moved from {outcome['target_head']} to {head} while the edit was validated; check it "
                "and publish it again"))
            return False
        kept = {key: outcome[key] for key in ("changed", "written", "deleted", "unchanged", "files", "bytes",
                                              "lean_changed", "checks", "validation")}
        c.execute("UPDATE library_edits SET phase='committing',target_head=?,commit_sha=?,snapshot_sha=?,"
                  "validation_json=?,updated_at=? WHERE id=?",
                  (outcome["target_head"], outcome["commit"], outcome["snapshot"], canonical(kept), self.clock(),
                   edit_id))
        self._event(c, "library.edit_committing", edit_id,
                    {"target_head": outcome["target_head"], "commit": outcome["commit"]})
        return True

    def _commit_library_edit(self, c, edit_id: str) -> None:
        """Move the branch from the intent's head to its commit and record the publication, or
        reconcile an intent a crash left: a branch already at the commit is recorded, one still at
        the head is moved, any other head refuses the edit."""
        edit = self._library_edit_row(c, {"edit_id": edit_id})
        if edit["state"] != "publishing" or edit["phase"] != "committing":
            return
        repository = self._repository()
        target, commit = edit["target_head"], edit["commit_sha"]
        current = repository.head()
        if current == target:
            try:
                repository.publish(commit, target)
            except HeadMoved as error:
                self._release_library_door(c, edit_id, "refused", f"The edit was not published: {error}", committing=True)
                return
            except RepositoryError as error:
                self._release_library_door(c, edit_id, "refused", f"The edit's frozen publication was refused: "
                                           f"{error}", committing=True)
                return
            current = commit
        if current != commit:
            self._release_library_door(c, edit_id, "refused", (
                f"The head is {current}, neither the edit's target {target} nor its commit: it was not published"),
                committing=True)
            return
        kept = json.loads(edit["validation_json"])
        now = self.clock()
        c.execute("INSERT OR IGNORE INTO library_edit_publications VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                  (commit, edit_id, target, edit["base_commit"], edit["snapshot_sha"], edit["change_sha"],
                   kept["changed"], kept["written"], kept["deleted"], int(kept["lean_changed"]), edit["summary"],
                   edit["publish_requested_at"], now))
        c.execute("UPDATE library_edits SET state='published',phase=NULL,error=NULL,ended_at=?,updated_at=? WHERE id=?",
                  (now, now, edit_id))
        self._event(c, "repository.edit_published", commit, {
            "edit_id": edit_id, "previous_head": target, "base_commit": edit["base_commit"],
            "snapshot": edit["snapshot_sha"], "changed": kept["changed"], "written": kept["written"],
            "deleted": kept["deleted"], "summary": edit["summary"]})
        # Waits that the new head may end or reopen are judged as after a batch.
        self._wake(c)
        self._refresh_waits(c)


LIBRARY_EDIT_OPERATIONS = {
    "library.edit.stage": LibraryEdits._edit_stage,
    "library.edit.check": LibraryEdits._edit_check,
    "library.edit.publish": LibraryEdits._edit_publish,
    "library.edit.cancel": LibraryEdits._edit_cancel,
    "library.edit.status": LibraryEdits._edit_status,
}
