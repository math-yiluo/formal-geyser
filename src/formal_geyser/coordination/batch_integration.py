"""Persistent batch integration; independent acceptance remains per contribution.

The runtime calls reserve/prepare/freeze outside the database thread for Git work.
Publication is journaled before draining and reconciled against an exact Git head.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from . import pools
from .errors import HubError
from .models import Actor, Role, TaskContract, ValidationReport
from .storage import canonical

logger = logging.getLogger(__name__)

# When a new batch starts, unless the operator chose otherwise (runtime.set_integrator_batch):
# once this many contributions wait, or once this long has passed since the previous batch of
# mathematics ended (before the first, since the oldest has waited).
BATCH_DELAY_MS = 13 * 60 * 1000
BATCH_THRESHOLD = 5
BATCH_DELAY_MAX_MINUTES = 7 * 24 * 60
BATCH_THRESHOLD_MAX = 1000
# A new batch of public notes starts no sooner than this after the previous one ended.
NOTES_BATCH_REST_MS = 30 * 60 * 1000
# A contribution deferred for a fault of the service returns to the queue by itself once a batch of
# mathematics has been published since, or after this long: if the fault lasts, it is deferred again.
FAULT_RETRY_MS = 6 * 60 * 60 * 1000
# An automatic retry that waits for other contributions is given up after this long: the deferral
# then stands as an ordinary one, and the workers waiting on the contribution are told.
RETRY_ABANDON_MS = 7 * 24 * 60 * 60 * 1000
BATCH_STATES = ("collecting", "preparing", "prepared", "frozen", "validated", "validation_failed", "publishing", "published", "empty")
# Integration checkouts no open batch uses, reclaimed in one pass: each is read in full first. A
# preparation, which waits for its pass, reclaims fewer; the driver's background passes take the
# rest.
RECLAIM_PER_PASS = 4
RECLAIM_PER_PREPARATION = 1
# A checkout a pass kept (private files in it, say) is looked at again after this long, so it
# neither fills every pass nor keeps passes due.
KEPT_RETRY_SECONDS = 3600.0
ROUND_STATES = ("frozen", "validated", "validation_failed", "published", "invalidated")
ITEM_STATES = ("included", "deferred", "published")
BATCH_SCHEMA = """
CREATE TABLE IF NOT EXISTS integrator_control(
 id INTEGER PRIMARY KEY CHECK(id=1),worker_id TEXT REFERENCES workers(id),
 task_id TEXT REFERENCES tasks(id),last_finished_at INTEGER,enabled_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS integrator_batch_preferences(
 id INTEGER PRIMARY KEY CHECK(id=1),
 delay_minutes INTEGER CHECK(delay_minutes IS NULL OR delay_minutes BETWEEN 0 AND 10080),
 threshold INTEGER CHECK(threshold IS NULL OR threshold BETWEEN 1 AND 1000),updated_at INTEGER NOT NULL);
CREATE UNIQUE INDEX IF NOT EXISTS one_integrator ON workers(kind) WHERE kind='integrator';
CREATE TABLE IF NOT EXISTS integration_batches(
 id TEXT PRIMARY KEY,worker_id TEXT NOT NULL REFERENCES workers(id),task_id TEXT NOT NULL REFERENCES tasks(id),
 state TEXT NOT NULL,created_at INTEGER NOT NULL,ended_at INTEGER,workspace_id TEXT,
 target_head TEXT,prepared_json TEXT,round_id TEXT,error TEXT);
CREATE UNIQUE INDEX IF NOT EXISTS one_open_integration_batch ON integration_batches((1))
 WHERE ended_at IS NULL;
CREATE TABLE IF NOT EXISTS integration_batch_items(
 batch_id TEXT NOT NULL REFERENCES integration_batches(id),candidate_id TEXT NOT NULL REFERENCES artifacts(id),
 review_task_id TEXT NOT NULL REFERENCES tasks(id),reviewer_id TEXT NOT NULL REFERENCES workers(id),
 binding_json TEXT NOT NULL,accepted_at INTEGER NOT NULL,state TEXT NOT NULL,reason TEXT,
 PRIMARY KEY(batch_id,candidate_id));
CREATE TABLE IF NOT EXISTS integration_batch_rounds(
 id TEXT PRIMARY KEY,batch_id TEXT NOT NULL REFERENCES integration_batches(id),
 attempt_id TEXT NOT NULL REFERENCES attempts(id),workspace_id TEXT NOT NULL,
 target_head TEXT NOT NULL,commit_sha TEXT NOT NULL,snapshot_sha TEXT NOT NULL,
 candidates_json TEXT NOT NULL,validation_json TEXT,state TEXT NOT NULL,created_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS integration_batch_projections(
 round_id TEXT NOT NULL REFERENCES integration_batch_rounds(id),
 candidate_id TEXT NOT NULL REFERENCES artifacts(id),integration_id TEXT NOT NULL REFERENCES review_integrations(id),
 PRIMARY KEY(round_id,candidate_id));
CREATE TABLE IF NOT EXISTS integration_deferred(
 candidate_id TEXT PRIMARY KEY REFERENCES artifacts(id),reason TEXT NOT NULL,created_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS integration_retries(
 candidate_id TEXT PRIMARY KEY REFERENCES artifacts(id),awaits_json TEXT NOT NULL,created_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS integration_candidate_files(
 candidate_id TEXT PRIMARY KEY REFERENCES artifacts(id),snapshot TEXT NOT NULL,files_json TEXT NOT NULL);
"""


for _table, _states in (("integration_batches", BATCH_STATES),
                        ("integration_batch_rounds", ROUND_STATES),
                        ("integration_batch_items", ITEM_STATES)):
    _allowed_states = ",".join("'" + state + "'" for state in _states)
    for _operation in ("INSERT", "UPDATE"):
        BATCH_SCHEMA += f"""
CREATE TRIGGER IF NOT EXISTS {_table}_state_{_operation.lower()}
 BEFORE {_operation} ON {_table} WHEN NEW.state NOT IN ({_allowed_states})
 BEGIN SELECT RAISE(ABORT, 'Invalid {_table} state'); END;
"""




# The (backend, kind) a paused run's AdmissionScope names for the Integrator's own control group
# (Hub CONTROL_GROUPS "integrator"), which is on any backend.
INTEGRATOR_GROUP = (None, "integrator")


class BatchIntegration:
    _batch_admission_hint: tuple | None = None
    if TYPE_CHECKING:
        _worker_control: Any
        _group_of: Any
        _group_controls: Any
        _workspace_snapshot: Any
        _wake_after_batch: Any
        _publication_outcome: Any
        _release_conversation: Any
        db: Any
        clock: Any
        config: Any
        blobs: Any
        workspace: Any
        _get: Any
        _active: Any
        _role: Any
        _event: Any
        _task: Any
        _artifact: Any
        _record_body: Any
        _candidate_binding: Any
        _review_basis: Any
        _basis_valid: Any
        _require_original_validation: Any
        _review_acceptance: Any
        _review_waiver: Any
        _waiver_report: Any
        _candidate_repository: Any
        _internal_task: Any
        _new_worker: Any
        _lifecycle: Any
        _member: Any
        _claim: Any
        _assignment_metadata: Any
        _scope_admits: Any
        _repository: Any
        _require_recorded_repository_head: Any
        _integration: Any
        _archive_publication: Any
        _promote_candidate: Any
        _wake_publication_waits: Any
        _set_member_work: Any
        _recompute_task: Any
        _notify: Any
        _wake: Any
        _refresh_waits: Any
        _can_review: Any
        _admission_fault: Any
        _dispatch: Any
        _conditions: Any
        content: Any
        _archive_ledger: Any
        _checked_record_body: Any
        _library_door_held: Any
        _library_door_entered: Any

    def _batch_enabled(self, c):
        return c.execute("SELECT 1 FROM integrator_control WHERE id=1").fetchone() is not None

    def _enable_integrator(self, c):
        if not self.config.repository.enabled:
            return False
        if self._batch_enabled(c):
            return True
        c.execute(
            "INSERT OR IGNORE INTO integrator_control(id,enabled_at) VALUES(1,?)", (self.clock(),)
        )
        self._event(c, "integration.enabled", "singleton", {})
        return True

    # A candidate enters a batch on its reviewer's acceptance, or on the waiver that stands in its
    # place (review_scope.py): the two tables a queue is read from, and when each row was made.
    _CLEARANCES = (("review_acceptances a", "a.created_at", ""),
                   ("review_waivers a", "a.decided_at", "AND a.state='waived' "))
    _UNQUEUED = ("AND NOT EXISTS(SELECT 1 FROM integration_deferred d WHERE d.candidate_id=a.candidate_id) "
                 "AND NOT EXISTS(SELECT 1 FROM integration_batch_items i JOIN integration_batches b ON b.id=i.batch_id "
                 "WHERE i.candidate_id=a.candidate_id AND b.ended_at IS NULL AND i.state='included')")

    def _batch_waiting(self, c):
        """Cheap scheduling hint; exact eligibility is checked only at admission."""
        rows = [c.execute(
            f"SELECT count(*) AS count,min({moment}) AS oldest,"
            "COALESCE(sum(CASE WHEN f.kind='note.wiki' THEN 1 ELSE 0 END),0) AS documents "
            f"FROM {table} JOIN artifacts f ON f.id=a.candidate_id "
            f"JOIN review_requests r ON r.task_id=a.review_task_id WHERE r.state='integrating' {only}"
            + self._UNQUEUED).fetchone() for table, moment, only in self._CLEARANCES]
        oldest = [row["oldest"] for row in rows if row["oldest"] is not None]
        return {"count": sum(row["count"] for row in rows), "oldest": min(oldest) if oldest else None,
                "documents": sum(row["documents"] for row in rows)}

    def _batch_rule(self, c) -> dict:
        """When a new batch starts: once `threshold` contributions wait, or once `delay_minutes`
        have passed since the previous batch of mathematics ended (a batch of public notes does
        not count; before the first, since the oldest contribution has waited). Public notes are
        outside both numbers: they go at once, except during the rest after a batch of notes
        (`_notes_rest_until`). The operator's choice applies from the next admission pass; a
        field left unset is the default."""
        row = c.execute("SELECT delay_minutes,threshold FROM integrator_batch_preferences WHERE id=1").fetchone()
        delay = row["delay_minutes"] if row is not None else None
        threshold = row["threshold"] if row is not None else None
        return {"delay_minutes": BATCH_DELAY_MS // 60_000 if delay is None else delay,
                "threshold": BATCH_THRESHOLD if threshold is None else threshold,
                "source": {"delay_minutes": "config" if delay is None else "operator",
                           "threshold": "config" if threshold is None else "operator"}}

    def _batch_rule_command(self, c, name, p, actor):
        """runtime.set_integrator_batch: `delay_minutes` (0 to a week) and `threshold` (1 to
        1000); null returns a field to its default, and a field left out keeps its value."""
        self._role(actor, Role.OPERATOR)
        row = c.execute("SELECT delay_minutes,threshold FROM integrator_batch_preferences WHERE id=1").fetchone()
        values = {"delay_minutes": row["delay_minutes"] if row else None, "threshold": row["threshold"] if row else None}
        for key, low, high, unit in (("delay_minutes", 0, BATCH_DELAY_MAX_MINUTES, "minutes"),
                                     ("threshold", 1, BATCH_THRESHOLD_MAX, "contributions")):
            if key not in p:
                continue
            value = p[key]
            if value is not None and (not isinstance(value, int) or isinstance(value, bool) or not low <= value <= high):
                raise HubError("INVALID_INPUT", f"Expected {key} from {low} to {high} {unit}, or null for the default", 422)
            values[key] = value
        c.execute("INSERT INTO integrator_batch_preferences(id,delay_minutes,threshold,updated_at) VALUES(1,?,?,?) "
                  "ON CONFLICT(id) DO UPDATE SET delay_minutes=excluded.delay_minutes,threshold=excluded.threshold,"
                  "updated_at=excluded.updated_at", (values["delay_minutes"], values["threshold"], self.clock()))
        self._event(c, "runtime.integrator_batch_selected", "runtime", values)
        return self._batch_rule(c)

    def _notes_rest_until(self, c):
        """Until when no new batch of public notes starts: `NOTES_BATCH_REST_MS` after the last
        batch made of notes alone ended, published or empty; None when there has been none.
        Notes that wait meanwhile count for nothing, and mathematics starts under its own rule."""
        row = c.execute(
            "SELECT b.ended_at FROM integration_batches b WHERE b.ended_at IS NOT NULL "
            "AND EXISTS(SELECT 1 FROM integration_batch_items i WHERE i.batch_id=b.id) "
            "AND NOT EXISTS(SELECT 1 FROM integration_batch_items i JOIN artifacts a ON a.id=i.candidate_id "
            "WHERE i.batch_id=b.id AND a.kind<>'note.wiki') ORDER BY b.ended_at DESC LIMIT 1").fetchone()
        return None if row is None else row[0] + NOTES_BATCH_REST_MS

    def _batch_admission_key(self, c, waiting):
        """A negative scheduling hint, never cached publication authority."""
        evidence = c.execute("SELECT COALESCE(max(sequence),0) FROM evidence").fetchone()[0]
        event = c.execute("SELECT COALESCE(max(sequence),0) FROM events WHERE "
                          "kind GLOB 'artifact.*' OR kind GLOB 'review.*' OR kind GLOB 'integration.*' "
                          "OR kind GLOB 'repository.*' OR kind GLOB 'validation.*' "
                          "OR kind IN ('task.revised','task.retired','task.completed')").fetchone()[0]
        return waiting["count"], waiting["oldest"], evidence, event

    def _batch_eligible(self, c, *, report_failures=False):
        result = []
        rows = []
        for table, moment, only in self._CLEARANCES:
            # A waived candidate has no reviewer: reviewer_id is None until a batch takes it.
            reviewer = "NULL" if only else "a.reviewer_id"
            rows += [dict(row) for row in c.execute(
                f"SELECT a.review_task_id,a.candidate_id,{reviewer} AS reviewer_id,{moment} AS created_at "
                f"FROM {table} JOIN review_requests r ON r.task_id=a.review_task_id "
                f"WHERE r.state='integrating' {only}" + self._UNQUEUED)]
        for row in sorted(rows, key=lambda row: (row["created_at"], row["review_task_id"])):
            try:
                binding = self._candidate_binding(c, row["candidate_id"])
                if (
                    self._get(c, "artifacts", row["candidate_id"])["status"] != "staged"
                    or not self._basis_valid(c, binding)
                    or (row["reviewer_id"] is not None
                        and not self._can_review(c, row["review_task_id"], row["reviewer_id"]))
                ):
                    continue
                self._require_original_validation(c, binding)
                result.append({**row, "binding": binding,
                               "documentation": self._get(c, "artifacts", row["candidate_id"])["kind"] == "note.wiki"})
            except (HubError, ValueError, OSError) as error:
                if report_failures:
                    self._admission_fault(c, row["candidate_id"], row["review_task_id"], error)
                continue  # A concrete candidate blocker never halts other work.
        return result

    def _integrator_admitted(self, c, run_id, scope, worker_id):
        """Whether the run admits the Integrator now: as anyone, or, while the run is paused, with
        its group resumed, which admits an Integrator made after the scope was read too."""
        return (self._scope_admits(c, run_id, scope, worker_id)
                or INTEGRATOR_GROUP in getattr(scope, "groups", ()))

    def _batch_assignment(self, c, run_id, scope):
        if not self._batch_enabled(c):
            if scope is not None or not self._enable_integrator(c):
                return None
        control = c.execute("SELECT * FROM integrator_control WHERE id=1").fetchone()
        # The Integrator's own control, else its group's (Hub CONTROL_GROUPS "integrator"), which
        # the operator can set before the Integrator exists: paused, no batch starts or goes on.
        run = c.execute("SELECT * FROM runs WHERE id=?", (run_id,)).fetchone()
        if run is not None and (
                self._worker_control(c, run_id, control["worker_id"]) if control["worker_id"]
                else self._group_of(self._group_controls(c, run_id), None, "integrator")) == "paused":
            return None
        batch = c.execute("SELECT * FROM integration_batches WHERE ended_at IS NULL").fetchone()
        created = batch is None
        # An operator edit being published holds the door (library_edit.py): no batch is admitted,
        # and an open batch not bound to the head waits, so that the edit's head is the next one.
        held = self._library_door_held(c)
        if batch is None:
            if held:
                return None
            if (scope is not None and control["worker_id"] not in scope
                    and INTEGRATOR_GROUP not in getattr(scope, "groups", ())):
                # An individual resume creates no new work, except that a resumed Integrator, on
                # its own or with its group, receives the next batch under the usual rules.
                return None
            self._settle_deferred_retries(c)
            waiting = self._batch_waiting(c)
            if not waiting["count"]:
                return None
            rule = self._batch_rule(c)
            delay, threshold = rule["delay_minutes"] * 60_000, rule["threshold"]
            origin = control["last_finished_at"] if control["last_finished_at"] is not None else waiting["oldest"]
            # During the rest after a batch of notes, the notes that wait start nothing.
            rest = self._notes_rest_until(c) if waiting["documents"] else None
            resting = rest is not None and self.clock() < rest
            notes = 0 if resting else waiting["documents"]
            if resting and waiting["count"] == waiting["documents"]:
                return None
            if not notes and waiting["count"] - waiting["documents"] < threshold and self.clock() < origin + delay:
                return None
            # A changed rule is a new decision, whatever was decided under the old one; so is
            # the end of the notes' rest.
            hint_key = (*self._batch_admission_key(c, waiting), delay, threshold, resting)
            hint = self._batch_admission_hint
            if hint is not None and hint[0] == hint_key and self.clock() < hint[1]:
                return None
            eligible = self._batch_eligible(c, report_failures=True)
            if not eligible:
                self._batch_admission_hint = (hint_key, self.clock() + 30_000)
                return None
            if resting:
                eligible = [item for item in eligible if not item["documentation"]]
                if not eligible:
                    self._batch_admission_hint = (hint_key, min(self.clock() + 30_000, rest))
                    return None
            # Public notes form a standalone batch; never mix them with mathematics.
            documents = [item for item in eligible if item["documentation"]]
            eligible = documents or eligible
            # The cheap count is an upper bound. Preserve the exact threshold for other work.
            origin = control["last_finished_at"] if control["last_finished_at"] is not None else eligible[0]["created_at"]
            if not documents and len(eligible) < threshold and self.clock() < origin + delay:
                self._batch_admission_hint = (hint_key, min(self.clock() + 30_000, origin + delay))
                return None
            self._batch_admission_hint = None
            worker_id = control["worker_id"]
            if worker_id is None:
                worker_id = self._new_worker(c, kind="integrator")
                c.execute("UPDATE integrator_control SET worker_id=? WHERE id=1", (worker_id,))
            worker = self._get(c, "workers", worker_id)
            if (
                worker["active_attempt"]
                or worker["state"] == "recovery_required"
                or not self._integrator_admitted(c, run_id, scope, worker_id)
            ):
                return None
            task_id = control["task_id"]
            if task_id is None:
                root_id = c.execute(
                    "SELECT root_task_id FROM project_lifecycle WHERE id=1"
                ).fetchone()[0]
                root = self._task(c, root_id)
                payload = root["contract"].get("payload", {})
                environment = payload.get("environment_artifact")
                contract = TaskContract(
                    title="Integrate accepted contributions",
                    domain=self.config.domain,
                    kind="integration",
                    objective="Integrate the assigned accepted batch, preserve mathematical meaning, validate its complete final tree, and publish exact per-contribution evidence.",
                    acceptance_policy="lean.peer@1"
                    if self.config.domain == "lean"
                    else "general.peer@1",
                    inputs=[environment] if environment else [],
                    payload={"environment_artifact": environment} if environment else {},
                )
                task_id = self._internal_task(c, contract.model_dump(mode="json"), None, worker_id)
                self._lifecycle(c, task_id)
                c.execute(
                    "UPDATE task_lifecycle SET recruitment_decision='no' WHERE task_id=?",
                    (task_id,),
                )
                self._member(c, task_id, worker_id, executor=True, runnable=False)
                c.execute("UPDATE integrator_control SET task_id=? WHERE id=1", (task_id,))
            batch_id = uuid4().hex
            c.execute(
                "INSERT INTO integration_batches(id,worker_id,task_id,state,created_at) VALUES(?,?,?,'collecting',?)",
                (batch_id, worker_id, task_id, self.clock()),
            )
            for item in eligible:
                c.execute(
                    "INSERT INTO integration_batch_items VALUES(?,?,?,?,?,?,'included',NULL)",
                    (
                        batch_id,
                        item["candidate_id"],
                        item["review_task_id"],
                        # A waived candidate names the Integrator of its batch where a reviewed
                        # one names its reviewer; its row in review_waivers says which it is.
                        item["reviewer_id"] or worker_id,
                        canonical(self._review_basis(item["binding"])),
                        item["created_at"],
                    ),
                )
            self._event(
                c,
                "integration.batch_created",
                batch_id,
                {"candidates": [x["candidate_id"] for x in eligible]},
                task_id,
                worker_id,
            )
            batch = c.execute(
                "SELECT * FROM integration_batches WHERE id=?", (batch_id,)
            ).fetchone()
        if held and batch["state"] == "collecting" and not batch["workspace_id"]:
            return None
        worker = self._get(c, "workers", batch["worker_id"])
        if (
            worker["active_attempt"]
            or worker["state"] == "recovery_required"
            or not self._integrator_admitted(c, run_id, scope, worker["id"])
        ):
            return None
        if worker["work_intention"] == "waiting" and not created:
            return None
        if c.execute(
            "SELECT 1 FROM interruption_checkpoints WHERE worker_id=? AND state='parked'",
            (worker["id"],),
        ).fetchone():
            return None
        if created:
            # Batches are independent: each starts in a new conversation.
            self._release_conversation(c, worker["id"], "new_batch")
        c.execute(
            "UPDATE workers SET state='idle',work_intention='working' WHERE id=?", (worker["id"],)
        )
        c.execute("UPDATE tasks SET state='ready' WHERE id=?", (batch["task_id"],))
        self._set_member_work(c, batch["task_id"], worker["id"], True, "integration_batch")
        return self._assignment_metadata(
            c, self._claim(c, batch["task_id"], 1, worker["id"], run_id)
        )

    def _batch(self, c, batch_id=None):
        row = c.execute(
            "SELECT * FROM integration_batches WHERE id=?"
            if batch_id
            else "SELECT * FROM integration_batches WHERE ended_at IS NULL",
            (batch_id,) if batch_id else (),
        ).fetchone()
        if row is None:
            raise HubError("NO_INTEGRATION_BATCH", "There is no selected integration batch", 404)
        result = dict(row)
        last_error = result.pop("error")
        if last_error:
            result["last_error"] = last_error
        result["items"] = [
            dict(x)
            for x in c.execute(
                "SELECT * FROM integration_batch_items WHERE batch_id=? ORDER BY accepted_at,candidate_id",
                (row["id"],),
            )
        ]
        selected = [item for item in result["items"] if item["state"] == "included"]
        result["content_kind"] = "public-notes" if selected and all(
            self._get(c, "artifacts", item["candidate_id"])["kind"] == "note.wiki"
            for item in selected) else "library"
        if row["workspace_id"]:
            result["workspace"] = str(
                self.workspace(row["worker_id"]) / ".taskhub-integration" / row["workspace_id"]
            )
        if row["round_id"]:
            result["round"] = dict(
                c.execute(
                    "SELECT * FROM integration_batch_rounds WHERE id=?", (row["round_id"],)
                ).fetchone()
            )
        return result

    def _active_batch(self, c, actor, batch_id=None):
        attempt, _ = self._active(c, actor)
        batch = self._batch(c, batch_id)
        if (
            batch["worker_id"] != attempt["worker_id"]
            or batch["task_id"] != attempt["task_id"]
            or self._get(c, "workers", attempt["worker_id"])["kind"] != "integrator"
            or attempt["execution_mode"] != "work"
            or batch["ended_at"] is not None
        ):
            raise HubError("INTEGRATOR_REQUIRED", "Only the active integrator owns this batch", 403)
        return attempt, batch

    def _batch_basis(self, c, batch):
        reconciling = bool(
            batch.get("round")
            and batch["state"] == "publishing"
            and self._repository().head() == batch["round"]["commit_sha"]
        )
        selected = [item for item in batch["items"] if item["state"] == "included"]
        if not selected:
            raise HubError("EMPTY_BATCH", "Defer the empty batch instead of publishing it")
        for item in selected:
            binding = self._candidate_binding(c, item["candidate_id"])
            acceptance = self._review_acceptance(c, item["review_task_id"])
            request = c.execute(
                "SELECT state FROM review_requests WHERE task_id=?", (item["review_task_id"],)
            ).fetchone()
            # A waiver clears the candidate as an acceptance does; a candidate has one or the other.
            cleared = (self._review_waiver(c, item["review_task_id"]) is not None if acceptance is None
                       else acceptance["reviewer_id"] == item["reviewer_id"]
                       and self._can_review(c, item["review_task_id"], item["reviewer_id"]))
            if (
                request["state"] != "integrating"
                or not cleared
                or not self._basis_valid(c, binding)
                or json.loads(item["binding_json"]) != self._review_basis(binding)
            ):
                raise HubError(
                    "BATCH_INPUT_CHANGED",
                    "An accepted candidate changed or was withdrawn; exclude it and prepare again",
                )
            self._record_body(
                c, self._get(c, "artifacts", item["candidate_id"]), allow_relocation=reconciling
            )
            self._require_original_validation(c, binding)
        return selected

    def _integrator_command(self, c, name, p, actor):
        operation = INTEGRATOR_OPERATIONS.get(name)
        if operation is None:
            raise HubError("UNKNOWN_COMMAND", "Unknown integrator operation", 422)
        handler, required = operation
        for field, kind in required.items():
            if not isinstance(p.get(field), kind) or (kind is str and not p[field].strip()):
                raise HubError("INVALID_INTEGRATOR_INPUT", f"{name} requires {field} ({kind.__name__})", 422)
        if "batch_id" in p and (not isinstance(p["batch_id"], str) or not p["batch_id"]):
            raise HubError("INVALID_INTEGRATOR_INPUT", "batch_id must be a nonempty string", 422)
        for field, required_keys in (("prepared", ("target_head", "candidate_commit")),
                                     ("frozen", ("target_head", "commit", "snapshot"))):
            if field in required and any(not isinstance(p[field].get(key), str) or not p[field][key]
                                         for key in required_keys):
                raise HubError("INVALID_INTEGRATOR_INPUT", f"{field} lacks its exact Git/snapshot identity", 422)
        attempt, batch = (None, None) if name in {"integrator.enable", "integrator.retry"} else self._active_batch(c, actor, p.get("batch_id"))
        return handler(self, c, p, actor, attempt, batch)

    def _integrator_enable(self, c, p, actor, attempt, batch):
        self._role(actor, Role.OPERATOR, Role.RUNNER)
        return {"enabled": self._enable_integrator(c)}

    def _integrator_retry(self, c, p, actor, attempt, batch):
        if actor.role != Role.OPERATOR:
            self._active(c, actor)
        if actor.role != Role.OPERATOR and self._get(c, "workers", actor.worker_id)["kind"] != "integrator":
            raise HubError(
                "INTEGRATOR_REQUIRED",
                "Only the integrator or operator may requeue a deferred contribution",
                403,
            )
        request = c.execute(
            "SELECT state FROM review_requests WHERE candidate_id=?", (p["candidate_id"],)
        ).fetchone()
        if not request or request["state"] != "integrating":
            raise HubError(
                "REVIEW_ACCEPTANCE_REQUIRED",
                "Only an accepted unpublished contribution may be retried",
            )
        c.execute("DELETE FROM integration_deferred WHERE candidate_id=?", (p["candidate_id"],))
        c.execute("DELETE FROM integration_retries WHERE candidate_id=?", (p["candidate_id"],))
        self._event(c, "integration.retry_requested", p["candidate_id"], {"reason": p["reason"]})
        return {"candidate_id": p["candidate_id"], "queued_for_next_batch": True}

    @staticmethod
    def _deferred_integrations(c):
        """The deferred accepted contributions; `retry` on those that return to the queue by
        themselves (integration_retries)."""
        result = []
        for row in c.execute(
                "SELECT d.*,t.awaits_json FROM integration_deferred d JOIN review_requests r "
                "ON r.candidate_id=d.candidate_id LEFT JOIN integration_retries t ON t.candidate_id=d.candidate_id "
                "WHERE r.state='integrating' ORDER BY d.created_at,d.candidate_id"):
            item = dict(row)
            awaits = item.pop("awaits_json")
            if awaits is not None:
                item["retry"] = json.loads(awaits)
            result.append(item)
        return result

    @staticmethod
    def _deferral_retry(c, p):
        """When a deferred contribution returns to the queue by itself, from the Integrator's two
        optional fields: `retry_after_fault` (the contribution is sound; a fault of the service or
        the machine stopped its batch) and `retry_after` (accepted contributions it needs in the
        Library first, by candidate ID). None when neither is given: the deferral then stands
        until the Integrator or the operator retries it."""
        fault, after = p.get("retry_after_fault", False), p.get("retry_after", [])
        if (type(fault) is not bool or not isinstance(after, list) or len(after) > 50
                or not all(isinstance(item, str) and item for item in after)):
            raise HubError("INVALID_INTEGRATOR_INPUT", "retry_after_fault is true or false, and retry_after "
                           "lists at most 50 candidate IDs", 422)
        after = sorted(set(after))
        if p["candidate_id"] in after:
            raise HubError("INVALID_INTEGRATOR_INPUT", "A contribution does not wait for itself", 422)
        for candidate_id in after:
            if c.execute("SELECT 1 FROM candidate_bindings WHERE artifact_id=?", (candidate_id,)).fetchone() is None:
                raise HubError("NOT_FOUND", f"{candidate_id} is not a submitted contribution", 404)
        return {"fault": fault, "candidates": after} if fault or after else None

    @staticmethod
    def _retry_note(retry):
        """What the task of a deferred contribution is told about its automatic retry."""
        awaited = ", ".join(retry["candidates"])
        if not awaited:
            when = "the service works again"
        else:
            when = (("the service works again and " if retry["fault"] else "") + awaited
                    + (" is" if len(retry["candidates"]) == 1 else " are") + " published")
        return (f" It returns to the Integrator's queue by itself once {when}: do not resubmit it, and do not ask "
                "for a retry. A wait on its publication goes on.")

    def _mathematics_published_since(self, c, since):
        """Whether Lean has been published since `since`: by a batch of mathematics, or by an
        operator edit that changed more than Markdown (library_edit.py), whose validation built the
        Library as a batch's does."""
        batch = c.execute(
            "SELECT 1 FROM integration_batches b WHERE b.state='published' AND b.ended_at>=? AND EXISTS("
            "SELECT 1 FROM integration_batch_items i JOIN artifacts a ON a.id=i.candidate_id "
            "WHERE i.batch_id=b.id AND i.state='published' AND a.kind<>'note.wiki') LIMIT 1", (since,)).fetchone()
        return batch is not None or c.execute(
            "SELECT 1 FROM library_edit_publications WHERE lean_changed=1 AND created_at>=? LIMIT 1", (since,)
        ).fetchone() is not None

    def _settle_deferred_retries(self, c):
        """Decide the automatic retries of deferred contributions, when no batch is open. One
        whose condition holds returns to the queue: the contributions it waits for are published,
        and, for a fault, a batch of mathematics has been published since the deferral or
        FAULT_RETRY_MS have passed. One that can no longer hold (a contribution it waits for was
        rejected, withdrawn or superseded) or is older than RETRY_ABANDON_MS is given up: the
        deferral stands, and its task and the workers waiting on it are told. Returns the
        candidates queued again."""
        queued = []
        for row in c.execute(
                "SELECT t.candidate_id,t.awaits_json,t.created_at,r.state AS review,(SELECT 1 FROM integration_deferred d "
                "WHERE d.candidate_id=t.candidate_id) AS deferred FROM integration_retries t "
                "LEFT JOIN review_requests r ON r.candidate_id=t.candidate_id ORDER BY t.created_at,t.candidate_id").fetchall():
            candidate_id = row["candidate_id"]
            if not row["deferred"] or row["review"] != "integrating":
                # Queued again by hand, or no longer accepted: nothing is left to retry.
                c.execute("DELETE FROM integration_retries WHERE candidate_id=?", (candidate_id,))
                continue
            try:
                awaits = json.loads(row["awaits_json"])
                outcomes = {awaited: self._publication_outcome(c, awaited) for awaited in awaits["candidates"]}
            except (ValueError, KeyError, TypeError):
                awaits, outcomes = {"fault": False, "candidates": []}, {"its record": ("unreadable", "")}
            # A deferred contribution may still be published: it is waited for like one in review.
            lost = sorted(awaited for awaited, outcome in outcomes.items()
                          if outcome is not None and outcome[0] not in {"published", "deferred"})
            if lost or self.clock() > row["created_at"] + RETRY_ABANDON_MS:
                why = ("it waited for " + ", ".join(lost) + ", which will not be published" if lost
                       else "its condition did not hold in time")
                c.execute("DELETE FROM integration_retries WHERE candidate_id=?", (candidate_id,))
                self._event(c, "integration.retry_abandoned", candidate_id, {"reason": why})
                self._notify(c, self._candidate_binding(c, candidate_id)["task_id"], candidate_id,
                             f"The automatic retry of deferred candidate {candidate_id} was given up: {why}. The "
                             "deferral stands: correct and resubmit the contribution, or ask the Integrator.")
                self._wake_publication_waits(c, candidate_id)
                continue
            if any(outcome is None or outcome[0] != "published" for outcome in outcomes.values()):
                continue
            if (awaits.get("fault") and self.clock() < row["created_at"] + FAULT_RETRY_MS
                    and not self._mathematics_published_since(c, row["created_at"])):
                continue
            c.execute("DELETE FROM integration_deferred WHERE candidate_id=?", (candidate_id,))
            c.execute("DELETE FROM integration_retries WHERE candidate_id=?", (candidate_id,))
            self._event(c, "integration.retry_requested", candidate_id,
                        {"reason": "The condition of its deferral holds.", "automatic": True, "awaited": awaits})
            queued.append(candidate_id)
        return queued

    def _integrator_status(self, c, p, actor, attempt, batch):
        return {**batch, "deferred": self._deferred_integrations(c)}

    def _integrator_prepare_reserve(self, c, p, actor, attempt, batch):
        self._require_recorded_repository_head(c, self._repository())
        selected = self._batch_basis(c, batch)
        if batch["state"] == "publishing":
            raise HubError("PUBLICATION_PENDING", "Finish the submitted publication")
        if not batch["workspace_id"] and self._library_door_entered(c):
            # Not reached while the door works as designed: an edit enters only while the
            # Integrator works on no batch, and no batch is handed to it until the edit lets go.
            raise HubError("LIBRARY_EDIT_PUBLISHING", "An operator edit of the Library is being published; prepare "
                           "the batch again once it is published, on the head it makes", 409)
        # A checkout the batch already has is prepared further or moved to the batch as it now is
        # (repository.prepare). `fresh` replaces one that cannot be: it is let go as it stands.
        kept = bool(batch["workspace_id"]) and not p.get("fresh")
        if not kept:
            if batch["workspace_id"]:
                self._integration_workspace_released()
            if batch.get("round") and batch["round"]["state"] in {"frozen", "validated"}:
                c.execute("UPDATE integration_batch_rounds SET state='invalidated' WHERE id=?", (batch["round_id"],))
            c.execute(
                "UPDATE integration_batches SET workspace_id=?,state='preparing',target_head=NULL,"
                "prepared_json=NULL,round_id=NULL WHERE id=?",
                (uuid4().hex, batch["id"]),
            )
        sources = []
        for x in selected:
            candidate = {key: self._get(c, "artifacts", x["candidate_id"])[key]
                         for key in ("id", "snapshot", "body_sha")}
            repository = self._candidate_repository(c, x["candidate_id"])
            sources.append({"candidate": candidate, "repository": repository,
                            "files": self._stored_candidate_files(c, candidate, repository["paths"])})
        return {**self._batch(c, batch["id"]), "sources": sources, "workspace_kept": kept}

    def _integrator_prepare_store(self, c, p, actor, attempt, batch):
        self._role(actor, Role.RUNNER)
        self._batch_basis(c, batch)
        if p["workspace_id"] != batch["workspace_id"]:
            raise HubError(
                "BATCH_CHANGED", "The preparation belongs to an earlier batch workspace"
            )
        c.execute(
            "UPDATE integration_batches SET state='prepared',target_head=?,prepared_json=? WHERE id=?",
            (p["prepared"]["target_head"], canonical(p["prepared"]), batch["id"]),
        )
        return self._batch(c, batch["id"])

    def _integrator_freeze_store(self, c, p, actor, attempt, batch):
        self._role(actor, Role.RUNNER)
        selected = self._batch_basis(c, batch)
        frozen = p["frozen"]
        if (
            p["workspace_id"] != batch["workspace_id"]
            or frozen["target_head"] != batch["target_head"]
        ):
            raise HubError("BATCH_CHANGED", "The frozen round no longer belongs to this batch")
        round_id = uuid4().hex
        candidates = [x["candidate_id"] for x in selected]
        c.execute(
            "INSERT INTO integration_batch_rounds VALUES(?,?,?,?,?,?,?,?,NULL,'frozen',?)",
            (
                round_id,
                batch["id"],
                attempt["id"],
                batch["workspace_id"],
                batch["target_head"],
                frozen["commit"],
                frozen["snapshot"],
                canonical(candidates),
                self.clock(),
            ),
        )
        # Each artifact retains the established immutable integration/archive shape.
        prepared = json.loads(batch["prepared_json"])
        for item in selected:
            iid = uuid4().hex
            c.execute(
                "INSERT INTO review_integrations(id,workspace_id,review_task_id,candidate_id,reviewer_id,prepare_attempt,"
                "workspace_relative_path,base_commit,target_head,candidate_commit,commit_sha,snapshot_sha,state,created_at) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'frozen',?)",
                (
                    iid,
                    batch["workspace_id"],
                    item["review_task_id"],
                    item["candidate_id"],
                    item["reviewer_id"],
                    attempt["id"],
                    ".taskhub-integration/" + batch["workspace_id"],
                    batch["target_head"],
                    batch["target_head"],
                    prepared["candidate_commit"],
                    frozen["commit"],
                    frozen["snapshot"],
                    self.clock(),
                ),
            )
            c.execute(
                "INSERT INTO integration_batch_projections VALUES(?,?,?)",
                (round_id, item["candidate_id"], iid),
            )
        c.execute(
            "UPDATE integration_batches SET state='frozen',round_id=? WHERE id=?",
            (round_id, batch["id"]),
        )
        self._event(
            c,
            "integration.batch_frozen",
            batch["id"],
            {"round_id": round_id, "snapshot": frozen["snapshot"]},
        )
        return self._batch(c, batch["id"])

    def _integrator_validation(self, c, p, actor, attempt, batch):
        self._role(actor, Role.RUNNER)
        self._batch_basis(c, batch)
        if batch["round_id"] != p["round_id"] or batch["state"] != "frozen":
            raise HubError(
                "BATCH_CHANGED", "Validation must name the current frozen batch round"
            )
        reports = p["reports"]
        expected = json.loads(batch["round"]["candidates_json"])
        if set(reports) != set(expected):
            raise HubError(
                "VALIDATION_COVERAGE", "Every selected candidate requires its own final report"
            )
        ok = True
        for candidate_id in expected:
            binding = self._candidate_binding(c, candidate_id)
            report = ValidationReport.model_validate(reports[candidate_id])
            if (
                report.policy != binding["policy"]
                or report.details.get("integration_snapshot") != batch["round"]["snapshot_sha"]
            ):
                raise HubError(
                    "INTEGRATION_BINDING_MISMATCH",
                    "A report does not bind the final snapshot and candidate policy",
                )
            ok &= report.verdict == "accepted" and not report.qualifications
            projection = c.execute(
                "SELECT integration_id FROM integration_batch_projections WHERE round_id=? AND candidate_id=?",
                (p["round_id"], candidate_id),
            ).fetchone()[0]
            c.execute(
                "UPDATE review_integrations SET validation_json=?,state=? WHERE id=?",
                (
                    canonical(report.model_dump(mode="json")),
                    "validated"
                    if report.verdict == "accepted" and not report.qualifications
                    else "validation_failed",
                    projection,
                ),
            )
        phase = "validated" if ok else "validation_failed"
        c.execute(
            "UPDATE integration_batch_rounds SET state=?,validation_json=? WHERE id=?",
            (phase, canonical(reports), p["round_id"]),
        )
        c.execute("UPDATE integration_batches SET state=? WHERE id=?", (phase, batch["id"]))
        return self._batch(c, batch["id"])

    def _integrator_defer(self, c, p, actor, attempt, batch):
        if batch["state"] == "publishing":
            raise HubError(
                "PUBLICATION_PENDING", "Reconcile publication before changing its batch"
            )
        reason = p["reason"]  # _integrator_command requires it, nonblank.
        retry = self._deferral_retry(c, p)
        item = next(
            (
                x
                for x in batch["items"]
                if x["candidate_id"] == p["candidate_id"] and x["state"] == "included"
            ),
            None,
        )
        if item is None:
            raise HubError("NOT_IN_BATCH", "Select an included candidate", 404)
        c.execute(
            "UPDATE integration_batch_items SET state='deferred',reason=? WHERE batch_id=? AND candidate_id=?",
            (reason, batch["id"], p["candidate_id"]),
        )
        c.execute(
            "INSERT OR REPLACE INTO integration_deferred VALUES(?,?,?)",
            (p["candidate_id"], reason, self.clock()),
        )
        c.execute("DELETE FROM integration_retries WHERE candidate_id=?", (p["candidate_id"],))
        if retry is not None:
            # It returns to the queue by itself (_settle_deferred_retries), and waits on its
            # publication go on (_publication_outcome).
            c.execute("INSERT INTO integration_retries VALUES(?,?,?)",
                      (p["candidate_id"], canonical(retry), self.clock()))
        if batch.get("round") and batch["round"]["state"] in {"frozen", "validated"}:
            # The round froze a tree with this contribution in it: it is never published.
            c.execute("UPDATE integration_batch_rounds SET state='invalidated' WHERE id=?", (batch["round_id"],))
        if batch["workspace_id"] and any(
                x["state"] == "included" and x["candidate_id"] != p["candidate_id"] for x in batch["items"]):
            # The batch keeps its checkout: the next preparation takes this contribution's files
            # out of it (repository.prepare) and leaves the other files as they are, the
            # Integrator's edits among them. Until then nothing is frozen from it.
            c.execute(
                "UPDATE integration_batches SET state='preparing',target_head=NULL,prepared_json=NULL,round_id=NULL WHERE id=?",
                (batch["id"],),
            )
        else:
            c.execute(
                "UPDATE integration_batches SET state='collecting',workspace_id=NULL,target_head=NULL,prepared_json=NULL,round_id=NULL WHERE id=?",
                (batch["id"],),
            )
            if batch["workspace_id"]:
                self._integration_workspace_released()  # Nothing is left to prepare in it.
        self._notify(
            c,
            self._candidate_binding(c, p["candidate_id"])["task_id"],
            p["candidate_id"],
            reason if retry is None else reason + self._retry_note(retry),
        )
        self._wake_publication_waits(c, p["candidate_id"])
        self._event(
            c,
            "integration.deferred",
            p["candidate_id"],
            {"batch_id": batch["id"], "reason": reason, **({} if retry is None else {"retry": retry})},
        )
        return self._batch(c, batch["id"])

    def _integrator_publish(self, c, p, actor, attempt, batch):
        if batch["state"] != "validated" or p["round_id"] != batch["round_id"]:
            raise HubError(
                "MERGE_VALIDATION_REQUIRED",
                "Publish only the exact successfully validated batch round",
            )
        # Each original review is trusted for its fixed Library version; publication
        # needs the exact validated final tree, not a second semantic review.
        self._batch_basis(c, batch)
        # Durable intent precedes Git publication. Only normal process quiescence commits it.
        c.execute("UPDATE integration_batches SET state='publishing' WHERE id=?", (batch["id"],))
        c.execute(
            "UPDATE attempts SET state='draining',submission_json=? WHERE id=?",
            (canonical({"integration_batch": batch["id"]}), attempt["id"]),
        )
        c.execute("UPDATE workers SET state='draining' WHERE id=?", (attempt["worker_id"],))
        return {
            "runtime_directive": "drain_for_review",
            "batch_id": batch["id"],
            "round_id": batch["round_id"],
        }

    def _integrator_finish_empty(self, c, p, actor, attempt, batch):
        if any(x["state"] == "included" for x in batch["items"]):
            raise HubError("BATCH_NOT_EMPTY", "Publish or defer remaining contributions first")
        c.execute(
            "UPDATE attempts SET state='draining',submission_json=? WHERE id=?",
            (canonical({"integration_batch": batch["id"]}), attempt["id"]),
        )
        c.execute("UPDATE integration_batches SET state='empty' WHERE id=?", (batch["id"],))
        c.execute("UPDATE workers SET state='draining' WHERE id=?", (attempt["worker_id"],))
        return {"runtime_directive": "drain_for_review", "batch_id": batch["id"]}

    @staticmethod
    def _selected_files(paths, files):
        """The hash of each of `paths` in a snapshot's list of files; None where it has no such file."""
        wanted = set(paths)
        found = {x["path"]: x["sha256"] for x in files if x["path"] in wanted}
        return {path: found.get(path) for path in paths}

    def _record_candidate_files(self, c, candidate_id, snapshot, files):
        """Keep the hashes of a candidate's selected files (_selected_files of its snapshot): what
        a batch's source tree takes from that candidate, so no preparation reads its snapshot,
        which lists every file of its author's workspace."""
        c.execute("INSERT OR REPLACE INTO integration_candidate_files VALUES(?,?,?)",
                  (candidate_id, snapshot, canonical(files)))

    def _stored_candidate_files(self, c, candidate, paths):
        row = c.execute("SELECT snapshot,files_json FROM integration_candidate_files WHERE candidate_id=?",
                        (candidate["id"],)).fetchone()
        if row is None or row["snapshot"] != candidate["snapshot"]:
            return None
        files = json.loads(row["files_json"])
        return files if set(files) == set(paths) else None

    def _batch_source_tree(self, plan):
        """The tree the batch's contributions make of the Library's head, taken in their order.

        Each contribution changes only its selected paths: a path it left as its base had it is
        skipped, one the batch has not changed since that base takes the contribution's file, and
        any other becomes a marked conflict. So of a contribution's snapshot and of its base's,
        each listing the whole Library, only the hashes of those paths are used. The
        contribution's are stored when it is staged (_record_candidate_files); a source without
        them has its snapshot read here, and the hashes are returned to be stored. A base's
        snapshot is read once for all the contributions made on it.
        """
        started = time.monotonic()
        repository = self._repository()
        target = repository.head()

        def listed(snapshot):
            return self.blobs.get_json(snapshot)["files"]

        original = {x["path"]: x["sha256"] for x in listed(repository.snapshot(target, self.blobs))}
        files = dict(original)
        selected: dict[str, set[str]] = {}
        for source in plan["sources"]:
            selected.setdefault(source["repository"]["base_commit"], set()).update(source["repository"]["paths"])
        baselines = {commit: {path: original.get(path) for path in paths} if commit == target
                     else self._selected_files(sorted(paths), listed(repository.snapshot(commit, self.blobs)))
                     for commit, paths in selected.items()}
        conflicts = []
        learned = {}
        for source in plan["sources"]:
            artifact, binding = source["candidate"], source["repository"]
            baseline = baselines[binding["base_commit"]]
            incoming = source.get("files")
            if incoming is None:
                incoming = self._selected_files(binding["paths"], listed(artifact["snapshot"]))
                learned[artifact["id"]] = (artifact["snapshot"], incoming)
            for path in binding["paths"]:
                before, current, new = baseline.get(path), files.get(path), incoming.get(path)
                if current == new or new == before:
                    continue
                if current == before:
                    if new is None:
                        files.pop(path, None)
                    else:
                        files[path] = new
                else:
                    ours = self.blobs.get(current).decode("utf-8") if current else ""
                    theirs = self.blobs.get(new).decode("utf-8") if new else ""
                    body = f"<<<<<<< Batch before {artifact['id']}\n{ours}\n=======\n{theirs}\n>>>>>>> Accepted {artifact['id']}\n"
                    files[path] = self.blobs.put(body.encode())
                    conflicts.append({"path": path, "candidate_id": artifact["id"]})
        snapshot = self.blobs.put_json(
            {"files": [{"path": p, "sha256": s} for p, s in sorted(files.items())]}
        )
        changed = sorted(p for p in set(original) | set(files) if original.get(p) != files.get(p))
        logger.info("Batch %s: the source tree of %d contributions on %d bases took %.1f s (%d snapshots read "
                    "for their selected files)", plan.get("id"), len(plan["sources"]), len(baselines),
                    time.monotonic() - started, len(learned))
        return snapshot, target, changed, conflicts, learned

    async def resolve_integration_batch(self, actor, paths):
        _, batch = await self.db.call(lambda c: self._active_batch(c, actor))
        if not batch.get("workspace"):
            raise HubError("BATCH_NOT_PREPARED", "Prepare the batch first", 422)
        return await pools.run(pools.INTEGRATION, self._repository().resolve, Path(batch["workspace"]), paths)

    async def freeze_integration_batch(self, actor):
        _, batch = await self.db.call(lambda c: self._active_batch(c, actor))
        if not batch.get("workspace") or batch["state"] in {"collecting", "preparing"}:
            # After a deferral the checkout still holds the deferred contribution's files.
            raise HubError("BATCH_NOT_PREPARED", "Prepare the batch before validating it", 422)
        return await pools.run(pools.INTEGRATION, self._repository().finalize, Path(batch["workspace"]), self.blobs)

    async def batch_items_for_validation(self, actor, round_id):
        def read(c):
            _, batch = self._active_batch(c, actor)
            if batch["round_id"] != round_id or batch["state"] != "frozen":
                raise HubError("BATCH_CHANGED", "Validation belongs to a different round")
            items = []
            for item in batch["items"]:
                if item["state"] != "included":
                    continue
                artifact = self._artifact(c, item["candidate_id"])
                task = self._task(c, artifact["task_id"], artifact["task_revision"])
                task = {**task, "contract": {**task["contract"], "acceptance_policy": artifact["publication_policy"]}}
                items.append({"task": task, "artifact": {**artifact, "integration_base_commit": batch["target_head"]},
                              "selected_paths": self._candidate_repository(c, artifact["id"])["paths"]})
            return items
        return await self.db.call(read)

    async def batch_contributions(self, actor):
        await self._check_batch_files(actor.worker_id)

        def read(c):
            _, batch = self._active_batch(c, actor)
            result = []
            for item in batch["items"]:
                artifact = self._artifact(c, item["candidate_id"])
                host = self._task(c, artifact["task_id"], artifact["task_revision"])
                acceptance = self._review_acceptance(c, item["review_task_id"])
                waiver = None if acceptance is not None else self._review_waiver(c, item["review_task_id"])
                if waiver is not None:
                    # No reviewer accepted it: the Integrator is shown what stands in the report's place.
                    acceptance = {"waived": True, "report": self._waiver_report(
                        c, waiver, self._candidate_binding(c, item["candidate_id"]))}
                result.append({"item": item, "artifact": artifact, "host": host,
                               "review": self._task(c, item["review_task_id"]),
                               "conditions": self._conditions(c, host),
                               "acceptance": acceptance})
            return result
        return await self.db.call(read)

    async def _check_batch_files(self, worker_id):
        """Check the task and archive files of an open batch before the coordination call that
        builds its view. That call repeats every check and reuses one only while its files are
        unchanged, so a first read after a restart does not hold the coordination thread."""
        def plan(c):
            batch = c.execute("SELECT id,task_id FROM integration_batches WHERE worker_id=? AND ended_at IS NULL",
                              (worker_id,)).fetchone()
            if batch is None:
                return [], []
            records = []
            tasks: set[tuple[str, int | None]] = {(batch["task_id"], None)}  # None: the current revision.
            for item in c.execute("SELECT candidate_id,review_task_id FROM integration_batch_items WHERE batch_id=?",
                                  (batch["id"],)).fetchall():
                artifact = c.execute("SELECT id,kind,body_sha,task_id,task_revision FROM artifacts WHERE id=?",
                                     (item["candidate_id"],)).fetchone()
                if artifact is None:
                    continue
                native = c.execute("SELECT * FROM native_record_files WHERE record_id=?",
                                   (artifact["id"],)).fetchone()
                if native is not None:
                    records.append((dict(artifact), dict(native), *self._archive_ledger(c, artifact)))
                tasks |= {(artifact["task_id"], artifact["task_revision"]), (artifact["task_id"], 1),
                          (item["review_task_id"], None)}
            files = [tuple(row) for task_id, revision in tasks for row in c.execute(
                "SELECT n.task_id,n.revision,n.contract_sha256 FROM native_task_files n JOIN tasks t ON t.id=n.task_id "
                "WHERE n.task_id=? AND n.revision=COALESCE(?,t.current_revision)", (task_id, revision))]
            return records, files

        def check(records, files):
            for task_id, revision, contract_sha256 in files:
                self.content.read_task(task_id, revision, contract_sha256)
            for record, native, pinned, relocating in records:
                if pinned is not None:  # A check of an unpinned archive is never reused.
                    self._checked_record_body(record, native, pinned, relocating, None)
        try:
            records, files = await self.db.read(plan)
            await asyncio.to_thread(check, records, files)
        except (HubError, OSError, ValueError, KeyError, TypeError) as error:
            # The coordination call repeats every check and reports any real failure.
            logger.warning("Batch file checks before the coordination call did not complete: %s", error)

    def integration_workspaces_due(self) -> bool:
        """Whether a batch has let go of an integration checkout since the last reclaim pass (or
        TaskHub started, and checkouts let go before may wait)."""
        return self.__dict__.get("_integration_reclaim_due", True)

    def _integration_workspace_released(self) -> None:
        # Set inside the transaction that ends or detaches a batch's checkout: if it rolls
        # back, the next pass finds nothing more to reclaim.
        self.__dict__["_integration_reclaim_due"] = True

    async def reclaim_integration_workspaces(self, actor=None, *, limit: int = RECLAIM_PER_PASS):
        """Remove the integration checkouts no open batch uses (prune_integration_workspace),
        whatever let them go: a published or empty batch, a deferral or a recovery that prepares
        anew, a cancelled attempt. They are found on disk, not through recorded rounds. The
        checkouts are listed before the open batches are read, so one prepared meanwhile belongs to
        a reservation that read sees, and a checkout no batch uses is never used again (a batch
        reserves a fresh one). `actor`, given by an Integrator's preparation, must own the open
        batch. One pass runs at a time; a preparation that finds one running reclaims nothing rather
        than wait."""
        passes = self.__dict__.setdefault("_integration_reclaim_lock", asyncio.Lock())
        if actor is not None and passes.locked():
            return {"checked": 0, "remaining": 0, "reclaimed_bytes": 0, "workspaces": [], "state": "pass_running"}
        async with passes:
            return await self._reclaim_integration_pass(actor, limit)

    async def _reclaim_integration_pass(self, actor, limit):
        self.__dict__["_integration_reclaim_due"] = False

        def integrators(c):
            if actor is not None:
                self._active_batch(c, actor)
            return [row[0] for row in c.execute("SELECT id FROM workers WHERE kind='integrator' ORDER BY id")]

        def listed(workers):
            found = []
            for worker_id in workers:
                root = self.workspace(worker_id) / ".taskhub-integration"
                try:
                    names = sorted(entry.name for entry in root.iterdir()
                                   if entry.is_dir(follow_symlinks=False))
                except FileNotFoundError:
                    continue
                found += [(worker_id, name) for name in names]
            return found

        def in_use(c, names):
            open_ones = {row[0] for row in c.execute(
                "SELECT workspace_id FROM integration_batches WHERE ended_at IS NULL AND workspace_id IS NOT NULL")}
            batches = {}
            for name in names:
                row = c.execute("SELECT batch_id FROM integration_batch_rounds WHERE workspace_id=? "
                                "UNION SELECT id FROM integration_batches WHERE workspace_id=? LIMIT 1",
                                (name, name)).fetchone()
                if row is not None:
                    batches[name] = row[0]
            return open_ones, batches

        workers = await self.db.call(integrators)
        on_disk = await asyncio.to_thread(listed, workers)
        open_ones, batches = await self.db.call(lambda c: in_use(c, [name for _, name in on_disk]))
        kept = self.__dict__.setdefault("_integration_kept", {})
        now = time.monotonic()
        unused = [(worker_id, name) for worker_id, name in on_disk
                  if name not in open_ones and now - kept.get(name, -KEPT_RETRY_SECONDS) >= KEPT_RETRY_SECONDS]
        results = []
        for worker_id, name in unused[:limit]:
            workspace = self.workspace(worker_id) / ".taskhub-integration" / name
            try:
                result = await pools.run(pools.MAINTENANCE, self._repository().prune_integration_workspace,
                                         workspace, self.blobs)
            except (OSError, ValueError) as error:
                result = {"workspace": str(workspace), "state": "retained_error", "reason": str(error), "bytes": 0}
            if result["state"].startswith("retained"):
                kept[name] = time.monotonic()
            if result["state"] != "already_absent":
                results.append({**result, "batch_id": batches.get(name)})
        remaining = max(0, len(unused) - limit)
        if remaining:
            self._integration_workspace_released()  # The next pass takes the rest.
        report = {"checked": min(len(unused), limit), "remaining": remaining,
                  "reclaimed_bytes": sum(r["bytes"] for r in results if r["state"].startswith("reclaimed")),
                  "workspaces": results}
        if results:
            owner = actor.worker_id if actor is not None else (workers[0] if workers else None)
            await self.db.call(lambda c: self._event(c, "integration.workspace_retention", owner, report), write=True)
        return report

    async def prepare_batch_publication(self, command):
        """Check the Git publication that a quiet Integrator will make, before the transaction
        that records it; that transaction then only moves the branch (see repository.publish)."""
        if command.name != "runtime.quiescent" or not self.config.repository.enabled:
            return
        worker_id = command.payload.get("worker_id")

        def target(c):
            row = c.execute("SELECT a.submission_json FROM workers w JOIN attempts a ON a.id=w.active_attempt "
                            "WHERE w.id=?", (worker_id,)).fetchone()
            submission = json.loads(row[0]) if row and row[0] else {}
            batch_id = submission.get("integration_batch") if isinstance(submission, dict) else None
            if not batch_id:
                return None
            batch = c.execute("SELECT b.state,r.state,r.commit_sha,r.target_head FROM integration_batches b "
                              "JOIN integration_batch_rounds r ON r.id=b.round_id WHERE b.id=?",
                              (batch_id,)).fetchone()
            if batch is None or tuple(batch[:2]) != ("publishing", "validated"):
                return None
            return batch[2], batch[3]
        try:
            publication = await self.db.read(target)
            if publication is not None:
                await pools.collected(pools.INTEGRATION, self._repository().verify_publication, *publication)
        except (HubError, OSError, ValueError, KeyError, TypeError) as error:
            # The transaction repeats every check and reports any real failure.
            logger.warning("Publication checks before quiescence did not complete: %s", error)

    async def prepare_integration_batch(self, actor, command):
        plan = await command("integrator.prepare.reserve", {}, actor=actor, suffix=":reserve")
        retention = await self.reclaim_integration_workspaces(actor, limit=RECLAIM_PER_PREPARATION)
        snapshot, target, paths, conflicts, learned = await pools.run(
            pools.INTEGRATION, self._batch_source_tree, plan)
        if learned:
            def remember(c):
                for candidate_id, (source, files) in learned.items():
                    self._record_candidate_files(c, candidate_id, source, files)
            await self.db.call(remember, write=True)
        started = time.monotonic()
        try:
            prepared = await pools.run(pools.INTEGRATION, self._repository().prepare, self.blobs, snapshot,
                                       target, Path(plan["workspace"]), paths, plan["workspace_kept"])
        except Exception as error:
            if not plan["workspace_kept"]:
                raise
            # Whatever keeps the checkout the batch had from becoming the batch as it now is (the
            # Library's head moved, an earlier preparation of it never ended, a fault in the move
            # itself), the batch is not held up by it: the checkout is let go as it stands, to be
            # recorded and reclaimed, and a fresh one takes its place.
            logger.warning("Batch %s: its checkout is not kept (%s: %s); a fresh one is prepared",
                           plan["id"], type(error).__name__, error)
            plan = await command("integrator.prepare.reserve", {"fresh": True}, actor=actor, suffix=":fresh")
            prepared = await pools.run(pools.INTEGRATION, self._repository().prepare, self.blobs, snapshot,
                                       target, Path(plan["workspace"]), paths)
        logger.info("Batch %s: its checkout took %.1f s (%s)", plan["id"], time.monotonic() - started,
                    "kept" if prepared.get("checkout") else "fresh")
        prepared["candidate_conflicts"] = conflicts
        prepared["workspace_retention"] = retention
        bound = Actor(
            role=Role.RUNNER,
            worker_id=actor.worker_id,
            attempt_id=actor.attempt_id,
            fencing_token=actor.fencing_token,
        )
        return await command(
            "integrator.prepare.store",
            {"batch_id": plan["id"], "workspace_id": plan["workspace_id"], "prepared": prepared},
            actor=bound,
            suffix=":store",
        )

    def _recover_integration_batch(self, c, worker, attempt):
        submission = json.loads(attempt["submission_json"] or "{}")
        batch_id = submission.get("integration_batch")
        if batch_id is None:
            return None
        batch = self._batch(c, batch_id)
        snapshot = self._workspace_snapshot(worker["id"])
        c.execute("SAVEPOINT batch_recovery")
        try:
            c.execute("UPDATE attempts SET state='draining' WHERE id=?", (attempt["id"],))
            c.execute("UPDATE workers SET state='draining' WHERE id=?", (worker["id"],))
            result = self._dispatch(
                c,
                "runtime.quiescent",
                {"worker_id": worker["id"], "snapshot": snapshot},
                Actor(role=Role.RUNNER),
            )
        except HubError as error:
            c.execute("ROLLBACK TO batch_recovery")
            c.execute("RELEASE batch_recovery")
            if batch.get("round") and self._repository().head() == batch["round"]["commit_sha"]:
                # Git advanced: retain the exact intent for safe reconciliation.
                return None
            c.execute(
                "UPDATE integration_batches SET state='collecting',workspace_id=NULL,"
                "target_head=NULL,prepared_json=NULL,round_id=NULL,error=? WHERE id=?",
                (error.code + ": " + error.message, batch_id),
            )
            if batch["workspace_id"]:
                self._integration_workspace_released()
            if batch["round_id"]:
                c.execute(
                    "UPDATE integration_batch_rounds SET state='invalidated' WHERE id=?",
                    (batch["round_id"],),
                )
            c.execute("UPDATE attempts SET submission_json=NULL WHERE id=?", (attempt["id"],))
            self._event(
                c,
                "integration.batch_reprepare_required",
                batch_id,
                {"reason": error.code},
                batch["task_id"],
                worker["id"],
            )
            return None
        else:
            c.execute("RELEASE batch_recovery")
            self._event(
                c,
                "integration.batch_reconciled",
                batch_id,
                {"attempt_id": attempt["id"]},
                batch["task_id"],
                worker["id"],
            )
            return result

    def _finish_integration_batch(self, c, attempt, batch_id):
        """Called only after the runtime has recorded process quiescence."""
        batch = self._batch(c, batch_id)
        if batch["worker_id"] != attempt["worker_id"]:
            raise HubError("INTEGRATOR_REQUIRED", "The draining attempt does not own this batch")
        if batch["state"] == "publishing":
            selected = self._batch_basis(c, batch)
            round_record = batch["round"]
            if round_record["state"] != "validated":
                raise HubError(
                    "MERGE_VALIDATION_REQUIRED", "The batch no longer has a validated final round"
                )
            repository = self._repository()
            current = repository.head()
            if current not in {round_record["target_head"], round_record["commit_sha"]}:
                raise HubError(
                    "REPOSITORY_HEAD_CHANGED",
                    "The Library moved; preserve this batch and prepare a new final round",
                )
            for item in selected:
                projection = c.execute(
                    "SELECT integration_id FROM integration_batch_projections WHERE round_id=? AND candidate_id=?",
                    (batch["round_id"], item["candidate_id"]),
                ).fetchone()[0]
                if current == round_record["commit_sha"]:
                    c.execute(
                        "UPDATE review_integrations SET state='reconciling' WHERE id=? AND state='validated'",
                        (projection,),
                    )
                record = self._integration(c, projection)
                if (
                    record["state"] not in {"validated", "reconciling"}
                    or record["validation"]["verdict"] != "accepted"
                    or record["validation"]["qualifications"]
                ):
                    raise HubError(
                        "MERGE_VALIDATION_REQUIRED",
                        "Every batch member needs successful exact final validation",
                    )
            # This one expected-head update publishes the entire fixed batch.
            # Its durable publishing intent permits exact crash reconciliation.
            repository.publish(round_record["commit_sha"], round_record["target_head"])
            for item in selected:
                candidate_id, review_id = item["candidate_id"], item["review_task_id"]
                projection = c.execute(
                    "SELECT integration_id FROM integration_batch_projections WHERE round_id=? AND candidate_id=?",
                    (batch["round_id"], candidate_id),
                ).fetchone()[0]
                accepted = self._review_acceptance(c, review_id)
                waiver = self._review_waiver(c, review_id) if accepted is None else None
                waived = waiver is not None
                if accepted is None and waiver is None:
                    raise HubError("INDEPENDENT_ACCEPTANCE_REQUIRED",
                                   "A published contribution needs its review's acceptance or waiver")
                if waived:
                    # A waived candidate: the records of its publication say so where a
                    # reviewed one's carry its reviewer's report (review_scope.py).
                    accepted = {"report": self._waiver_report(c, waiver, self._candidate_binding(c, candidate_id))}
                report = {
                    **accepted["report"],
                    "integration_id": projection,
                    "batch_id": batch["id"],
                    "integrator_id": attempt["worker_id"],
                    "verdict": "approve",
                }
                c.execute(
                    "INSERT OR IGNORE INTO repository_publications VALUES(?,?,?,?,?,?,?,?)",
                    (
                        projection,
                        candidate_id,
                        item["reviewer_id"],
                        round_record["commit_sha"],
                        round_record["snapshot_sha"],
                        round_record["target_head"],
                        canonical(report),
                        self.clock(),
                    ),
                )
                c.execute(
                    "UPDATE review_integrations SET state='published',publication_attempt=?,published_at=? WHERE id=?",
                    (attempt["id"], self.clock(), projection),
                )
                publication = c.execute(
                    "SELECT * FROM repository_publications WHERE integration_id=?", (projection,)
                ).fetchone()
                self._archive_publication(c, candidate_id, publication)
                binding = self._candidate_binding(c, candidate_id)
                receipt_id = uuid4().hex
                c.execute(
                    "INSERT OR IGNORE INTO peer_review_receipts VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (
                        receipt_id,
                        review_id,
                        candidate_id,
                        item["reviewer_id"],
                        item["binding_json"],
                        "approve",
                        accepted["report"]["rationale"],
                        canonical(accepted["report"]["evidence"]),
                        "[]",
                        self.clock(),
                    ),
                )
                c.execute(
                    "UPDATE review_requests SET state='resolved' WHERE task_id=?", (review_id,)
                )
                c.execute(
                    "UPDATE tasks SET state='done',active_attempt=NULL WHERE id=?", (review_id,)
                )
                c.execute(
                    "UPDATE task_members SET runnable=0,work_reason='batch_published' WHERE task_id=?",
                    (review_id,),
                )
                # An in-flight answer may finish; do not kill it to retire a reviewer. A waived
                # candidate has none: its item names the Integrator, which stays.
                if not waived:
                    c.execute(
                        "UPDATE workers SET state='retired',work_intention='retired' WHERE id=? AND active_attempt IS NULL",
                        (item["reviewer_id"],),
                    )
                self._event(
                    c,
                    "review.submitted",
                    receipt_id,
                    {
                        "candidate_id": candidate_id,
                        "verdict": "approve",
                        "basis_valid": True,
                        "report_material_sha256": self.blobs.put_json(report),
                        **({"waived": True} if waived else {}),
                    },
                    binding["task_id"],
                    # A waived item names the Integrator where a reviewer would stand: the record is
                    # the author's news, not a message to the Integrator.
                    None if waived else item["reviewer_id"],
                )
                self._event(
                    c,
                    "repository.published",
                    projection,
                    {
                        "candidate_id": candidate_id,
                        "commit": round_record["commit_sha"],
                        "snapshot": round_record["snapshot_sha"],
                        "batch_id": batch["id"],
                        "integrator_id": attempt["worker_id"],
                    },
                    binding["task_id"],
                )
                self._promote_candidate(c, candidate_id)
                self._set_member_work(
                    c, binding["task_id"], binding["author_id"], True, "peer_review_received"
                )
                c.execute(
                    "UPDATE continuations SET state='reconsider',wake_reason='peer_review_received' WHERE task_id=? "
                    "AND preferred_worker=? AND state='waiting'",
                    (binding["task_id"], binding["author_id"]),
                )
                self._notify(
                    c,
                    binding["task_id"],
                    candidate_id,
                    "Accepted contribution was published in an integrated batch.",
                )
                self._recompute_task(c, binding["task_id"])
                c.execute(
                    "UPDATE integration_batch_items SET state='published' WHERE batch_id=? AND candidate_id=?",
                    (batch["id"], candidate_id),
                )
            c.execute(
                "UPDATE integration_batch_rounds SET state='published' WHERE id=?",
                (batch["round_id"],),
            )
            state = "published"
        elif batch["state"] == "empty":
            state = "empty"
        else:
            raise HubError(
                "BATCH_NOT_SUBMITTED",
                "The batch has no quiescent publication or empty-batch intent",
            )
        c.execute(
            "UPDATE integration_batches SET state=?,ended_at=? WHERE id=?",
            (state, self.clock(), batch["id"]),
        )
        self._integration_workspace_released()  # Published or empty, its checkout is let go.
        kinds = {row[0] for row in c.execute("SELECT a.kind FROM integration_batch_items i JOIN artifacts a "
                                             "ON a.id=i.candidate_id WHERE i.batch_id=?", (batch["id"],))}
        if kinds != {"note.wiki"}:
            # The delay counts from the last batch of mathematics: batches of public notes
            # would otherwise hold mathematics back each time.
            c.execute("UPDATE integrator_control SET last_finished_at=? WHERE id=1", (self.clock(),))
        if state == "published":
            # The waits subscribed to the tasks it published Lean from are judged now.
            self._wake_after_batch(c, batch["id"], attempt["run_id"])
        c.execute("UPDATE attempts SET state='integrated' WHERE id=?", (attempt["id"],))
        c.execute(
            "UPDATE workers SET state='suspended',work_intention='waiting',active_attempt=NULL WHERE id=?",
            (attempt["worker_id"],),
        )
        self._set_member_work(
            c, batch["task_id"], attempt["worker_id"], False, "between_integration_batches"
        )
        c.execute(
            "UPDATE tasks SET state='waiting',active_attempt=NULL WHERE id=?", (batch["task_id"],)
        )
        self._event(
            c,
            "integration.batch_finished",
            batch["id"],
            {"state": state},
            batch["task_id"],
            attempt["worker_id"],
        )
        self._wake(c)
        self._refresh_waits(c)
        return {"directive": "batch_finished", "batch_id": batch["id"], "state": state}


# The integrator's operations: each one's handler and the fields it requires.
INTEGRATOR_OPERATIONS: dict[str, tuple[Callable[..., Any], dict[str, type]]] = {
    "integrator.enable": (BatchIntegration._integrator_enable, {}),
    "integrator.retry": (BatchIntegration._integrator_retry, {"candidate_id": str, "reason": str}),
    "integrator.status": (BatchIntegration._integrator_status, {}),
    "integrator.prepare.reserve": (BatchIntegration._integrator_prepare_reserve, {}),
    "integrator.prepare.store": (BatchIntegration._integrator_prepare_store, {"workspace_id": str, "prepared": dict}),
    "integrator.freeze.store": (BatchIntegration._integrator_freeze_store, {"workspace_id": str, "frozen": dict}),
    "integrator.validation": (BatchIntegration._integrator_validation, {"round_id": str, "reports": dict}),
    "integrator.defer": (BatchIntegration._integrator_defer, {"candidate_id": str, "reason": str}),
    "integrator.publish": (BatchIntegration._integrator_publish, {"round_id": str}),
    "integrator.finish_empty": (BatchIntegration._integrator_finish_empty, {}),
}
