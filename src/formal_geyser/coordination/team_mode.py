"""How many workers an ordinary task may have: the single-worker or the two-worker mode.

- `single-worker` (the default): a task keeps the one worker that takes it. When its first
  executor's first turn ends, no decision asks whether it needs a second worker; its one-time
  recruitment is closed then (`closed_reason` `single_worker`), so no collaborator place is ever
  offered or assigned. The workers' standing instructions do not list the invitation operations,
  and their operations guide does not describe recruitment (runtime.instructions, actions).
- `two-worker`: after the first executor's first turn, one decision of the
  Dispatcher's model says whether the task gets a collaborator; a yes opens one collaborator place
  with a standard invitation, which the executor may edit or withdraw and which an idle or a new
  worker takes like a task's first place.

The project's mode is `team_mode` in project.toml; the operator's recorded choice overrides it
(`runtime.set_team_mode`, `taskctl backend team-mode`, Project settings in the dashboard). It can
change while a run goes on. A change to single-worker closes, in the same transaction, what the
two-worker mode left open on unfinished tasks: a recruitment decision that is due, prepared,
running or uncertain (a running one is stopped by its runner, which sees its place cancelled),
and a collaborator place not yet taken; a task that already has two executors keeps them. So does
a start whose mode in force is single-worker (project.toml may have changed). A change to
two-worker reopens nothing: tasks whose first turn ends from then on get their decision. Either
change reaches each ordinary worker's conversation at its next activation, which continues in a
new conversation (rotation reason `instructions`), since the operations it is offered change.
"""
from __future__ import annotations

from typing import TYPE_CHECKING, Any

from .errors import HubError
from .models import SINGLE_WORKER, TEAM_MODES, TWO_WORKER, Actor, Role

TEAM_MODE_SCHEMA = """
-- mode: the operator's choice, NULL for project.toml's.
CREATE TABLE IF NOT EXISTS team_mode_preferences(
 id INTEGER PRIMARY KEY CHECK(id=1),mode TEXT CHECK(mode IS NULL OR mode IN ('single-worker','two-worker')),
 updated_at INTEGER NOT NULL);
"""

# Why a task's one-time recruitment was closed in the single-worker mode (task_lifecycle.closed_reason).
SINGLE_WORKER_REASON = "single_worker"
# The most task ids an event about closed recruitment lists; it always gives their number.
CLOSED_LISTED = 100


class TeamMode:
    if TYPE_CHECKING:
        config: Any
        db: Any
        clock: Any
        _event: Any
        _role: Any
        _cancel_recruitment: Any

    def _team_mode(self, c) -> dict:
        """The mode in force, and where it comes from: the operator's choice, else project.toml."""
        row = c.execute("SELECT mode FROM team_mode_preferences WHERE id=1").fetchone()
        configured = self.config.team_mode
        chosen = row["mode"] if row else None
        return {"mode": chosen or configured, "source": "operator" if chosen else "config", "configured": configured}

    async def team_mode(self) -> dict:
        return await self.db.read(self._team_mode)

    def _two_workers(self, c) -> bool:
        return self._team_mode(c)["mode"] == TWO_WORKER

    def _close_open_recruitment(self, c) -> list[str]:
        """In the single-worker mode: close, on every unfinished task, the recruitment decision
        that is due or under way and the collaborator place not yet taken. Each task's
        recruitment ends as a pause ends it (Lifecycle._cancel_recruitment): prepared decisions
        are cancelled, a running one is stopped by its runner. A task whose first turn has not
        ended keeps its pending recruitment, which its first turn settles under the mode then in
        force; one with two executors keeps both. Returns the tasks it closed."""
        rows = c.execute(
            "SELECT l.task_id FROM task_lifecycle l JOIN tasks t ON t.id=l.task_id "
            "WHERE t.state NOT IN ('done','retired') AND l.recruitment_decision<>'not_applicable' "
            "AND (l.opportunity_state='open' OR (l.recruitment_decision='pending' AND l.first_turn_id IS NOT NULL)) "
            "ORDER BY t.created_at,t.id").fetchall()
        closed = [row["task_id"] for row in rows]
        for task_id in closed:
            self._cancel_recruitment(c, task_id, SINGLE_WORKER_REASON)
        return closed

    def _note_team_mode(self, c, *, source: str = "startup") -> list[str]:
        """At startup, where a changed project.toml takes effect, and after each choice of the
        operator: in the single-worker mode, close what the two-worker mode left open."""
        if self._two_workers(c):
            return []
        closed = self._close_open_recruitment(c)
        if closed and source == "startup":
            self._event(c, "runtime.team_mode_applied", "runtime",
                        {"mode": SINGLE_WORKER, "closed": len(closed), "task_ids": closed[:CLOSED_LISTED]})
        return closed

    def _team_mode_command(self, c, name: str, p: dict, actor: Actor) -> dict:
        self._role(actor, Role.OPERATOR)
        mode = p.get("mode")
        if mode is not None and mode not in TEAM_MODES:
            raise HubError("INVALID_INPUT", "Expected single-worker or two-worker, or null for the project's", 422)
        c.execute("INSERT INTO team_mode_preferences(id,mode,updated_at) VALUES(1,?,?) ON CONFLICT(id) "
                  "DO UPDATE SET mode=excluded.mode,updated_at=excluded.updated_at", (mode, self.clock()))
        closed = self._note_team_mode(c, source="operator")
        current = self._team_mode(c)
        self._event(c, "runtime.team_mode_selected", "runtime",
                    {"mode": mode, "in_force": current["mode"], "closed": len(closed),
                     "task_ids": closed[:CLOSED_LISTED]})
        return {**current, "closed": len(closed), "closed_task_ids": closed[:CLOSED_LISTED]}
