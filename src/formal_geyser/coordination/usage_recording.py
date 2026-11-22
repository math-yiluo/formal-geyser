"""How much of the runtimes' token usage TaskHub records.

Every model request of a worker's turn ends in a usage sample, and recording one is a write and a
synchronous COMMIT of the ledger. Three modes:

- `live`: a sample is recorded as it comes (grouped with the other workers' that wait).
- `turn`: a turn's samples are recorded together when it ends, each as if it had come alone, so
  every number is as in `live` once the turn is over. A turn whose process dies loses its own.
- `off`: none is recorded. Run totals, each turn's token counts and what is derived from them
  stand still. The account usage windows (account_profiles) are another record and go on.

The context size that asks an aggressive conversation to rotate is judged from the samples as
they come in every mode (Activation._check_context).

The project's mode is `[coordination] usage_recording`; the operator's recorded choice overrides
it (`runtime.set_usage_recording`) and holds from each agent's next sample, once an activation
has begun after the change. A running turn's samples that were kept for its end are dropped when
recording goes off. When recording goes on again after `off`, a conversation's count continues
from its first sample recorded after that with that sample's own request alone (`_usage_gap`):
what it used unrecorded is not charged to the request that happens to come next.
"""
from __future__ import annotations

from typing import TYPE_CHECKING, Any

from .errors import HubError
from .models import USAGE_RECORDING_MODES, Actor, Role

USAGE_RECORDING_SCHEMA = """
-- mode: the operator's choice, NULL for project.toml's. off_seen: recording has been off since
-- it last resumed. resumed_at: when it last went on again after being off.
CREATE TABLE IF NOT EXISTS usage_recording_preferences(
 id INTEGER PRIMARY KEY CHECK(id=1),mode TEXT CHECK(mode IS NULL OR mode IN ('live','turn','off')),
 off_seen INTEGER NOT NULL DEFAULT 0,resumed_at INTEGER,updated_at INTEGER NOT NULL);
"""


class UsageRecording:
    if TYPE_CHECKING:
        config: Any
        db: Any
        clock: Any
        _event: Any
        _role: Any

    def _usage_recording(self, c) -> dict:
        row = c.execute("SELECT mode,resumed_at FROM usage_recording_preferences WHERE id=1").fetchone()
        configured = self.config.coordination.usage_recording
        chosen = row["mode"] if row else None
        return {"mode": chosen or configured, "source": "operator" if chosen else "config",
                "configured": configured, "resumed_at": row["resumed_at"] if row else None}

    async def usage_recording(self) -> dict:
        return await self.db.read(self._usage_recording)

    def _note_usage_recording(self, c) -> None:
        """Keep `off_seen` and `resumed_at` with the mode in force: at startup, where a changed
        project.toml takes effect, and after each choice of the operator."""
        mode = self._usage_recording(c)["mode"]
        row = c.execute("SELECT off_seen FROM usage_recording_preferences WHERE id=1").fetchone()
        seen = bool(row and row["off_seen"])
        if mode == "off" and not seen:
            c.execute("INSERT INTO usage_recording_preferences(id,mode,off_seen,updated_at) VALUES(1,NULL,1,?) "
                      "ON CONFLICT(id) DO UPDATE SET off_seen=1", (self.clock(),))
        elif mode != "off" and seen:
            c.execute("UPDATE usage_recording_preferences SET off_seen=0,resumed_at=? WHERE id=1", (self.clock(),))

    def _usage_recording_command(self, c, name: str, p: dict, actor: Actor) -> dict:
        self._role(actor, Role.OPERATOR)
        mode = p.get("mode")
        if mode is not None and mode not in USAGE_RECORDING_MODES:
            raise HubError("INVALID_INPUT", "Expected live, turn or off, or null for the project's", 422)
        c.execute("INSERT INTO usage_recording_preferences(id,mode,updated_at) VALUES(1,?,?) ON CONFLICT(id) "
                  "DO UPDATE SET mode=excluded.mode,updated_at=excluded.updated_at", (mode, self.clock()))
        self._note_usage_recording(c)
        self._event(c, "runtime.usage_recording_selected", "runtime", {"mode": mode})
        return self._usage_recording(c)

    def _usage_always_live(self, c) -> bool:
        """Whether the project has recorded every sample as it came all its life: the mode is
        project.toml's `live` and the operator never chose one."""
        return (self.config.coordination.usage_recording == "live" and c.execute(
            "SELECT 1 FROM usage_recording_preferences WHERE id=1").fetchone() is None)

    def _usage_gap(self, c, worker, epoch, prior) -> bool:
        """Whether recording was off during this conversation's life since its last recorded
        sample (`prior`, None when none was recorded): then some of what it used is not in the
        ledger, and its next sample continues the count instead of being charged with all of it.
        """
        row = c.execute("SELECT resumed_at FROM usage_recording_preferences WHERE id=1").fetchone()
        resumed = row["resumed_at"] if row else None
        if resumed is None:
            return False
        if prior is not None:
            return bool(prior["created_at"] <= resumed)
        # No sample of the conversation was recorded: it began with the first turn reserved in
        # its usage epoch (a turn is reserved after its conversation is bound).
        began = c.execute("SELECT MIN(t.created_at) FROM turn_intents t JOIN turn_usage_totals u ON u.intent_id=t.id "
                          "WHERE t.worker_id=? AND u.epoch=?", (worker["id"], epoch)).fetchone()[0]
        return began is not None and began <= resumed
