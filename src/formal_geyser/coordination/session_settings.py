"""What a new conversation starts with: its backend, model and effort.

The operator chooses a model and effort for workers on each backend, for reviewers and for the
Integrator (on Codex), the backend of the next new worker, and the backend an existing worker
moves to, and each account's number of concurrent sessions. Every model, effort and backend
choice applies only to conversations that begin after it. A role's new model and effort reach
the new conversations of workers that already exist only when the operator applies them to
existing workers; otherwise each of those keeps, for its new conversations on that backend,
what they started with until then (worker_kept_models). The operator may also choose one
worker's own model and effort on its current backend (worker_model_choices, ordinary workers
only); it applies to that worker's next conversations there, before any kept or role choice,
until the operator clears it or applies a role's choice to existing workers. A conversation keeps the
backend, model and effort it began with for as long as it is continued, after an interruption
too. A worker that asked to move to the other backend is admitted only on that account: its
next session waits for a free, unheld session there, and that activation continues its task in
a new conversation on it (a rotation, reason `backend`), not first in its old conversation.
While records bound to the old conversation are unsettled (_switch_blocked) it waits; it never
takes another session on the account it leaves. A worker between conversations moves at once,
and a new task is given to a worker that waits to move only when its new account has a session.

No role takes another's model or effort, and none has a default: each is chosen in project.toml
or by the operator, and a run starts only once every role has both (Hub._require_choices).
"""
from __future__ import annotations

import json
import re
import time
from typing import TYPE_CHECKING, Any, get_args

from .account_profiles import MODEL_LIMIT
from .errors import HubError
from .models import BACKENDS, Actor, Effort, Role

# role_models holds each role's choice, and session_limits each account's limit as the operator
# set it (-1: no limit).
SESSION_SETTINGS_SCHEMA = """
CREATE TABLE IF NOT EXISTS role_models(
 role TEXT NOT NULL CHECK(role IN ('worker','review','integrator')),
 backend TEXT NOT NULL CHECK(backend IN ('codex','claude')),
 model TEXT,effort TEXT,updated_at INTEGER NOT NULL,PRIMARY KEY(role,backend));
CREATE TABLE IF NOT EXISTS session_limits(
 backend TEXT PRIMARY KEY CHECK(backend IN ('codex','claude')),
 sessions INTEGER NOT NULL CHECK(sessions>=-1),updated_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS worker_backend_requests(
 worker_id TEXT PRIMARY KEY REFERENCES workers(id),
 backend TEXT NOT NULL CHECK(backend IN ('codex','claude')),requested_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS worker_kept_models(
 worker_id TEXT NOT NULL REFERENCES workers(id),
 backend TEXT NOT NULL CHECK(backend IN ('codex','claude')),
 model TEXT,effort TEXT,kept_at INTEGER NOT NULL,PRIMARY KEY(worker_id,backend));
CREATE TABLE IF NOT EXISTS worker_model_choices(
 worker_id TEXT NOT NULL REFERENCES workers(id),
 backend TEXT NOT NULL CHECK(backend IN ('codex','claude')),
 model TEXT NOT NULL,effort TEXT NOT NULL,chosen_at INTEGER NOT NULL,PRIMARY KEY(worker_id,backend));
"""
# Each role has its own choice; reviewers and the Integrator run on Codex.
ROLES = {"ordinary": "worker", "review": "review", "integrator": "integrator"}
ROLE_BACKENDS = {"worker": BACKENDS, "review": ("codex",), "integrator": ("codex",)}
ROLE_EFFORT_KEYS = {"review": "review_effort", "integrator": "integrator_effort"}
# Codex lists each model's efforts in its catalog; Claude Code takes these.
CODEX_EFFORT = re.compile(r"[a-z]{1,20}")
# Admission reads the session limits many times a second; a change applies within this.
LIMITS_SECONDS = 2.0
# The account a live session of worker `w` counts toward: its worker's, except while the
# admission that moves it to its requested backend has prepared that move (a ready or started
# rotation for it, `_prepare_backend_switch`): then the requested one. The first condition is
# the one_live_rotation index's own, so the lookup uses it.
SESSION_BACKEND = (
    "CASE WHEN EXISTS(SELECT 1 FROM rotations r WHERE r.worker_id=w.id AND r.state IN ('requested','ready','started') "
    "AND r.state<>'requested' AND r.reason='backend') "
    "THEN COALESCE((SELECT q.backend FROM worker_backend_requests q WHERE q.worker_id=w.id),w.backend) "
    "ELSE w.backend END")


def _model_name(model: Any) -> bool:
    return (isinstance(model, str) and bool(model.strip()) and len(model) <= 200
            and not any(ch.isspace() for ch in model))


def _effort_level(backend: str, effort: Any) -> bool:
    """Claude Code takes the Effort levels; Codex lists each model's own in its catalog."""
    if backend == "claude":
        return effort in get_args(Effort)
    return isinstance(effort, str) and bool(CODEX_EFFORT.fullmatch(effort))


def bound_settings(worker: dict) -> dict | None:
    """The model and effort the worker's current conversation began with; None without one."""
    if not worker.get("thread_id"):
        return None
    try:
        binding = json.loads(worker.get("profile_json") or "{}")
    except (TypeError, ValueError):
        return None
    settings = binding.get("settings") if isinstance(binding, dict) else None
    if isinstance(settings, dict) and settings.get("effort"):
        return {"model": settings.get("model"), "effort": settings["effort"]}
    profile = binding.get("codex_profile") if isinstance(binding, dict) else None
    if isinstance(profile, dict) and profile.get("effort"):
        # A binding without settings of its own records the project's, by role.
        return {"model": profile.get("model"),
                "effort": profile.get(ROLE_EFFORT_KEYS.get(str(worker.get("kind")), "effort")) or profile["effort"]}
    return None


class SessionSettings:
    if TYPE_CHECKING:
        config: Any
        db: Any
        clock: Any
        _get: Any
        _event: Any
        _role: Any
        _normalize_worker_fields: Any
        _dispatch_holds: Any
        _backend_full: Any
        _rotation_blocked: Any
        _live_rotation: Any
        _end_rotation: Any
        _ready_rotation: Any
        _release_conversation: Any

    _session_limits: tuple[float, dict[str, int]] | None = None

    def _session_limit(self, c, backend: str) -> int:
        """How many sessions may run at once on this backend's account (-1: no limit; 0: no
        worker session): the operator's setting, else the project's."""
        cached = self._session_limits
        if cached is None or time.monotonic() - cached[0] > LIMITS_SECONDS:
            cached = self._session_limits = (time.monotonic(), {
                row["backend"]: row["sessions"] for row in c.execute("SELECT backend,sessions FROM session_limits")})
        limits = cached[1]
        return limits[backend] if backend in limits else getattr(self.config.concurrency, backend)

    def _session_limits_view(self, c) -> dict:
        saved = {row["backend"] for row in c.execute("SELECT backend FROM session_limits")}
        return {backend: {"limit": self._session_limit(c, backend),
                          "source": "operator" if backend in saved else "config"} for backend in BACKENDS}

    def _configured_role(self, kind: str, backend: str) -> dict:
        """What project.toml chooses for this role on this backend: workers in [codex] or
        [claude], reviewers in [reviewers], the Integrator in [integrator] (or review_effort and
        integrator_effort in the backend's section). None for what it leaves open."""
        config = self.config.backend_config(backend)
        if kind in ("review", "integrator"):
            section = self.config.reviewers if kind == "review" else self.config.integrator
            return {"model": section.model, "effort": section.effort or config.effort_for(kind)}
        return {"model": config.model, "effort": config.effort}

    def _new_session_settings(self, c, kind: str, backend: str, worker_id: str | None = None) -> dict:
        """The model and effort a new conversation of this role starts with on this backend; for
        a worker with its own choice, that; for one that kept earlier ones, those. None where
        neither the operator nor project.toml chose."""
        role = ROLES.get(kind)
        row = None
        if worker_id:
            row = (c.execute("SELECT model,effort FROM worker_model_choices WHERE worker_id=? AND backend=?",
                             (worker_id, backend)).fetchone()
                   or c.execute("SELECT model,effort FROM worker_kept_models WHERE worker_id=? AND backend=?",
                                (worker_id, backend)).fetchone())
        if row is None and role:
            row = c.execute("SELECT model,effort FROM role_models WHERE role=? AND backend=?",
                            (role, backend)).fetchone()
        configured = self._configured_role(kind, backend)
        return {"model": (row["model"] if row else None) or configured["model"],
                "effort": (row["effort"] if row else None) or configured["effort"]}

    def _role_models(self, c) -> dict:
        """Each role's model and effort per backend for new conversations: the operator's
        choice, else the project configuration; how many existing workers keep earlier ones, and
        how many have their own (which also keeps them from the role's)."""
        saved = {(row["role"], row["backend"]) for row in c.execute("SELECT role,backend FROM role_models")}
        counts: dict[str, dict[tuple[str, str], int]] = {"kept": {}, "own": {}}
        for name, table in (("kept", "worker_kept_models"), ("own", "worker_model_choices")):
            for row in c.execute(f"SELECT w.kind,k.backend,COUNT(*) AS count FROM {table} k JOIN workers w "
                                 "ON w.id=k.worker_id AND w.backend=k.backend WHERE w.work_intention<>'retired' "
                                 "AND w.state<>'retired' AND NOT EXISTS(SELECT 1 FROM worker_model_choices o WHERE "
                                 f"o.worker_id=k.worker_id AND o.backend=k.backend AND '{name}'='kept') "
                                 "GROUP BY w.kind,k.backend"):
                if row["kind"] in ROLES:
                    key = (ROLES[row["kind"]], row["backend"])
                    counts[name][key] = counts[name].get(key, 0) + row["count"]
        return {role: {backend: {**self._new_session_settings(c, kind, backend),
                                 "source": "operator" if (role, backend) in saved
                                 else "config" if any(self._configured_role(kind, backend).values()) else None,
                                 "kept_by_existing": counts["kept"].get((role, backend), 0),
                                 "chosen_for_existing": counts["own"].get((role, backend), 0)}
                       for backend in ROLE_BACKENDS[role]}
                for role, kind in (("worker", "ordinary"), ("review", "review"), ("integrator", "integrator"))}

    def _claude_workers_possible(self) -> bool:
        """Whether Claude workers can start on this machine, so that their model must be chosen."""
        from .runtime.claude import claude_unavailable
        return claude_unavailable(self.config.claude) is None

    def _missing_role_choices(self, c) -> list[str]:
        """The worker, reviewer and Integrator choices still to make, in words."""
        roles = [("Workers on Codex", "ordinary", "codex"), ("Reviewers", "review", "codex"),
                 ("The Integrator", "integrator", "codex")]
        if self._claude_workers_possible():
            roles.insert(1, ("Workers on Claude", "ordinary", "claude"))
        missing = []
        for label, kind, backend in roles:
            chosen = self._new_session_settings(c, kind, backend)
            missing += [f"{label}: {field}" for field in ("model", "effort") if not chosen[field]]
        return missing

    async def session_settings(self, worker_id: str) -> dict:
        """The backend, role, model and effort of the worker's next turn: those its current
        conversation began with, or those a new conversation starts with now (`new`)."""
        def read(c):
            worker = self._get(c, "workers", worker_id)
            bound = bound_settings(worker)
            settings = bound or self._new_session_settings(c, worker["kind"], worker["backend"], worker["id"])
            return {"backend": worker["backend"], "kind": worker["kind"], **settings, "new": bound is None}
        return await self.db.read(read)

    def _counted_backend(self, c, worker_id: str) -> str | None:
        """The account the worker's live session counts toward (SESSION_BACKEND); None without one."""
        row = c.execute("SELECT " + SESSION_BACKEND + " FROM attempts a JOIN workers w ON w.id=a.worker_id "
                        "WHERE w.id=? AND a.ended_at IS NULL LIMIT 1", (worker_id,)).fetchone()
        return row[0] if row else None

    def _switch_possible(self, c, worker_id: str, target: str, kind: str) -> bool:
        """Whether the worker can start a session on `target` now: not held and, for a worker,
        not full (its own live session counted there already counts as admitted)."""
        if target in self._dispatch_holds(c):
            return False
        return kind != "ordinary" or not self._backend_full(
            c, target, admitted=self._counted_backend(c, worker_id) == target)

    def _adopt_requested_backend(self, c, worker_id: str) -> None:
        """A worker about to begin a new conversation moves to its requested backend when that
        account can start a session now (not held; for a worker, not full)."""
        row = c.execute("SELECT r.backend,w.backend AS current,w.thread_id,w.kind FROM worker_backend_requests r "
                        "JOIN workers w ON w.id=r.worker_id WHERE r.worker_id=?", (worker_id,)).fetchone()
        if row is None or row["thread_id"] is not None:
            return
        target = row["backend"]
        if target != row["current"]:
            if not self._switch_possible(c, worker_id, target, row["kind"]):
                return
            c.execute("UPDATE workers SET backend=? WHERE id=?", (target, worker_id))
            self._event(c, "worker.backend_switched", worker_id, {"from": row["current"], "to": target},
                        worker_id=worker_id)
        c.execute("DELETE FROM worker_backend_requests WHERE worker_id=?", (worker_id,))

    def _switch_blocked(self, c, worker) -> str | None:
        """What keeps a worker that asked to move in its current conversation, and so on its
        backend, for now: a parked interruption, which resumes in its own conversation; recovery;
        or records bound to the conversation that must settle first (_rotation_blocked)."""
        if not worker["thread_id"]:
            return None
        if worker["state"] == "recovery_required":
            return "recovery_required"
        if c.execute("SELECT 1 FROM interruption_checkpoints WHERE worker_id=? AND state='parked'",
                     (worker["id"],)).fetchone():
            return "interruption"
        return self._rotation_blocked(c, worker)

    def _admission_backend(self, c, worker_id: str, kind: str | None, backend: str) -> str | None:
        """The account an ordinary worker's next session needs: the backend it asked to move to,
        else its own. A worker waiting to move never takes a session on the account it leaves: while
        its current conversation keeps it there (_switch_blocked) it waits (None), and it moves once
        that settles."""
        if kind != "ordinary":
            return backend
        row = c.execute("SELECT backend FROM worker_backend_requests WHERE worker_id=?", (worker_id,)).fetchone()
        if row is None or row["backend"] == backend:
            return backend
        return None if self._switch_blocked(c, self._get(c, "workers", worker_id)) else row["backend"]

    def _prepare_backend_switch(self, c, worker_id: str, attempt_id: str) -> None:
        """Admission of a worker that moves: it moves now when there is no conversation to
        continue (none bound, or a message turn about no task in hand); else this activation
        continues its task in a new conversation there, the runner releasing the old one after
        writing its state file (Rotation.rotation_due returns this ready rotation). From here its
        session counts toward the new account (SESSION_BACKEND)."""
        worker, attempt = self._get(c, "workers", worker_id), self._get(c, "attempts", attempt_id)
        if not worker["thread_id"]:
            self._adopt_requested_backend(c, worker_id)
            return
        if attempt["execution_mode"] == "message_only":
            self._release_conversation(c, worker_id, "backend_switch")
            return
        live = self._live_rotation(c, worker_id)
        if live is not None:
            if (live["state"] == "ready" and live["reason"] == "backend" and live["thread_id"] == worker["thread_id"]
                    and live["task_id"] == attempt["task_id"]):
                return
            self._end_rotation(c, live["id"], "backend")
        self._ready_rotation(c, worker, attempt, "backend")

    def _session_settings_command(self, c, name: str, p: dict, actor: Actor):
        self._role(actor, Role.OPERATOR)
        if name == "runtime.set_role_model":
            role, backend, model, effort = p.get("role"), p.get("backend"), p.get("model"), p.get("effort")
            if role not in ROLE_BACKENDS:
                raise HubError("INVALID_INPUT", "Expected the worker, review or integrator role", 422)
            if backend not in ROLE_BACKENDS[role]:
                raise HubError("INVALID_INPUT", "Reviewers and the Integrator run on Codex" if role != "worker"
                               else "Expected the codex or claude backend", 422)
            if model is not None and not _model_name(model):
                raise HubError("INVALID_INPUT", "Expected a model name, or null for the project's", 422)
            if effort is not None and not _effort_level(backend, effort):
                raise HubError("INVALID_INPUT", "Expected an effort level, or null for the project's", 422)
            existing = p.get("apply_to_existing", False)
            if not isinstance(existing, bool):
                raise HubError("INVALID_INPUT", "Expected apply_to_existing to be true or false", 422)
            kinds = [kind for kind, name in ROLES.items() if name == role]
            before = {kind: self._new_session_settings(c, kind, backend) for kind in kinds}
            if model is None and effort is None:
                c.execute("DELETE FROM role_models WHERE role=? AND backend=?", (role, backend))
            else:
                c.execute("INSERT INTO role_models(role,backend,model,effort,updated_at) VALUES(?,?,?,?,?) "
                          "ON CONFLICT(role,backend) DO UPDATE SET model=excluded.model,effort=excluded.effort,"
                          "updated_at=excluded.updated_at", (role, backend, model, effort, self.clock()))
            if existing:
                # Existing workers' next conversations take the role's choice, over any they kept
                # or were given one by one.
                for table in ("worker_kept_models", "worker_model_choices"):
                    c.execute(f"DELETE FROM {table} WHERE backend=? AND worker_id IN "
                              f"(SELECT id FROM workers WHERE kind IN ({','.join('?' * len(kinds))}))", (backend, *kinds))
            else:
                # Workers on this backend now keep what their new conversations started with until
                # now; one that already keeps earlier choices, or has its own, keeps those. A worker
                # that moves here later starts with the current choice.
                for kind in kinds:
                    if self._new_session_settings(c, kind, backend) != before[kind]:
                        c.execute("INSERT OR IGNORE INTO worker_kept_models(worker_id,backend,model,effort,kept_at) "
                                  "SELECT id,?,?,?,? FROM workers w WHERE kind=? AND backend=? "
                                  "AND work_intention<>'retired' AND state<>'retired' AND NOT EXISTS("
                                  "SELECT 1 FROM worker_model_choices o WHERE o.worker_id=w.id AND o.backend=w.backend)",
                                  (backend, before[kind]["model"], before[kind]["effort"], self.clock(), kind, backend))
            if backend == "codex" and any(self._new_session_settings(c, kind, backend)["model"] != before[kind]["model"]
                                          for kind in kinds):
                # A profile set aside for refusing a model may offer the one chosen now
                # (account_profiles.MODEL_LIMIT): its next use is tried again.
                c.execute("DELETE FROM codex_profile_limits WHERE limit_type=?", (MODEL_LIMIT,))
                c.execute("DELETE FROM codex_profile_walk")
            self._event(c, "runtime.role_model_selected", "runtime",
                        {"role": role, "backend": backend, "model": model, "effort": effort,
                         "apply_to_existing": existing})
            return self._role_models(c)
        if name == "runtime.set_concurrency":
            backend, sessions = p.get("backend"), p.get("sessions")
            if backend not in BACKENDS:
                raise HubError("INVALID_INPUT", "Expected the codex or claude backend", 422)
            if sessions is not None and (not isinstance(sessions, int) or isinstance(sessions, bool)
                                         or not -1 <= sessions <= 1024):
                raise HubError("INVALID_INPUT", "Expected 0 to 1024 sessions, -1 for no limit, "
                               "or null for the project's", 422)
            if sessions is None:
                c.execute("DELETE FROM session_limits WHERE backend=?", (backend,))
            else:
                c.execute("INSERT INTO session_limits(backend,sessions,updated_at) VALUES(?,?,?) "
                          "ON CONFLICT(backend) DO UPDATE SET sessions=excluded.sessions,updated_at=excluded.updated_at",
                          (backend, sessions, self.clock()))
            self._event(c, "runtime.concurrency_selected", "runtime", {"backend": backend, "sessions": sessions})
            self._session_limits = None
            view = self._session_limits_view(c)
            self._session_limits = None  # Read again once this change is committed.
            return view
        if name == "worker.select_model":
            self._normalize_worker_fields(c, p, "worker_id")
            worker = self._get(c, "workers", p["worker_id"])
            model, effort, backend = p.get("model"), p.get("effort"), worker["backend"]
            if worker["kind"] != "ordinary":
                raise HubError("INVALID_INPUT", "Only workers have their own model; reviewers and the Integrator "
                               "follow their role's choice", 422)
            if worker["work_intention"] == "retired" or worker["state"] == "retired":
                raise HubError("WORKER_RETIRED", "A retired worker starts no new conversation", 409)
            if (model is None) != (effort is None):
                raise HubError("INVALID_INPUT", "Choose both a model and an effort, or neither to use the role's", 422)
            if model is not None and not _model_name(model):
                raise HubError("INVALID_INPUT", "Expected a model name", 422)
            if effort is not None and not _effort_level(backend, effort):
                raise HubError("INVALID_INPUT", "Expected an effort level", 422)
            if model is None:
                c.execute("DELETE FROM worker_model_choices WHERE worker_id=? AND backend=?", (worker["id"], backend))
            else:
                c.execute("INSERT INTO worker_model_choices(worker_id,backend,model,effort,chosen_at) VALUES(?,?,?,?,?) "
                          "ON CONFLICT(worker_id,backend) DO UPDATE SET model=excluded.model,effort=excluded.effort,"
                          "chosen_at=excluded.chosen_at", (worker["id"], backend, model, effort, self.clock()))
            # Its own choice replaces what it kept; without one it takes the role's current choice.
            c.execute("DELETE FROM worker_kept_models WHERE worker_id=? AND backend=?", (worker["id"], backend))
            self._event(c, "worker.model_selected", worker["id"],
                        {"backend": backend, "model": model, "effort": effort}, worker_id=worker["id"])
            return {"worker_id": worker["id"], "backend": backend, "own": model is not None,
                    "next_conversation": self._new_session_settings(c, worker["kind"], backend, worker["id"]),
                    "current_conversation": bound_settings(worker)}
        if name == "worker.select_backend":
            self._normalize_worker_fields(c, p, "worker_id")
            worker = self._get(c, "workers", p["worker_id"])
            backend = p.get("backend")
            if backend not in BACKENDS:
                raise HubError("INVALID_INPUT", "Expected the codex or claude backend", 422)
            if worker["kind"] != "ordinary":
                raise HubError("INVALID_INPUT", "Only workers switch backends; reviewers, the Integrator "
                               "and the Dispatcher run on Codex", 422)
            if worker["work_intention"] == "retired" or worker["state"] == "retired":
                raise HubError("WORKER_RETIRED", "A retired worker starts no new conversation", 409)
            if backend == "claude" and backend != worker["backend"]:
                from .runtime.claude import claude_unavailable
                problem = claude_unavailable(self.config.claude)
                if problem:
                    raise HubError("BACKEND_UNAVAILABLE", problem, 409)
            c.execute("DELETE FROM worker_backend_requests WHERE worker_id=?", (worker["id"],))
            if backend != worker["backend"]:
                c.execute("INSERT INTO worker_backend_requests(worker_id,backend,requested_at) VALUES(?,?,?)",
                          (worker["id"], backend, self.clock()))
            self._event(c, "worker.backend_requested", worker["id"], {"backend": backend, "current": worker["backend"]},
                        worker_id=worker["id"])
            if worker["active_attempt"] is None:
                # A worker between conversations moves at once; a running one when it next begins one.
                self._adopt_requested_backend(c, worker["id"])
            current = self._get(c, "workers", worker["id"])
            pending = c.execute("SELECT backend FROM worker_backend_requests WHERE worker_id=?",
                                (worker["id"],)).fetchone()
            return {"worker_id": worker["id"], "backend": current["backend"],
                    "requested_backend": pending["backend"] if pending else None}
        return None
