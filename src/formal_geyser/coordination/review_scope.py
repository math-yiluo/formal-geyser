"""Which staged candidates get an independent reviewer: the review scope.

- `all` (the default): every staged candidate gets a temporary reviewer once its machine
  validation has accepted it, and enters the Integrator's batch on that reviewer's acceptance.
- `definitions`: a candidate gets its reviewer only if it adds, changes or removes a definition or
  a statement. The domain says so in the candidate's validation report (`details.review_scope`,
  with `definitions` false when it found none; for Lean, definition_changes compares the
  candidate's Lean files with its Library base). A report without that finding, or with any other
  value, keeps the reviewer. A candidate that changes only Markdown, a public note for one, has
  no definition to review; a changed file that is neither Lean nor Markdown keeps the reviewer.
- `none`: no candidate gets a reviewer.

A candidate without a reviewer is waived, not accepted by anyone: its review request goes from
`pending` to `integrating` when its machine validation accepts it, with a row in `review_waivers`
where a reviewed candidate has one in `review_acceptances`. From there it is treated as an
accepted candidate is: it needs its exact machine validation, enters the Integrator's batch, is
built and checked with the batch, can be deferred and retried, and is published with it. No
reviewer worker is created for it, the Integrator has no review report and no reviewer to ask,
and the receipt of its publication names the Integrator that published it and says that the
review was waived (`review_phase` `waived`).

The scope that decides is the one in force when the candidate is staged; it is recorded with
the candidate then. A later change of the scope therefore reaches the candidates staged after
it: one staged under `all` keeps its reviewer, and one staged under `none` stays waived.

The project's scope is `review_scope` in project.toml; the operator's recorded choice overrides
it (`runtime.set_review_scope`, `taskctl backend review-scope`, Project settings in the
dashboard).
"""
from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from .errors import HubError
from .models import REVIEW_ALL, REVIEW_DEFINITIONS, REVIEW_NONE, REVIEW_SCOPES, Actor, Role
from .storage import canonical

REVIEW_SCOPE_SCHEMA = """
-- scope: the operator's choice, NULL for project.toml's.
CREATE TABLE IF NOT EXISTS review_scope_preferences(
 id INTEGER PRIMARY KEY CHECK(id=1),scope TEXT CHECK(scope IS NULL OR scope IN ('all','definitions','none')),
 updated_at INTEGER NOT NULL);
-- One row for each candidate staged while the scope in force was not 'all', with that scope.
-- state: 'undecided' until its machine validation accepts it; then 'waived' (it has no reviewer:
-- its review request is 'integrating' with no acceptance) or 'reviewed' (it gets its reviewer as
-- under 'all'). finding_json: the validation report's finding that decided it, when it had one.
CREATE TABLE IF NOT EXISTS review_waivers(
 review_task_id TEXT PRIMARY KEY REFERENCES tasks(id),candidate_id TEXT NOT NULL UNIQUE REFERENCES artifacts(id),
 scope TEXT NOT NULL CHECK(scope IN ('definitions','none')),
 state TEXT NOT NULL CHECK(state IN ('undecided','waived','reviewed')),
 finding_json TEXT,created_at INTEGER NOT NULL,decided_at INTEGER);
CREATE INDEX IF NOT EXISTS review_waivers_state_idx ON review_waivers(state,decided_at);
"""

# The key of a validation report's details under which a domain says whether the candidate adds,
# changes or removes a definition or a statement: {"definitions": bool, ...}.
FINDING_KEY = "review_scope"
WAIVED_PHASE = "waived"


class ReviewScope:
    if TYPE_CHECKING:
        config: Any
        db: Any
        clock: Any
        _event: Any
        _role: Any
        _accepted_validation: Any
        _review_basis: Any

    def _review_scope(self, c) -> dict:
        """The scope in force, and where it comes from: the operator's choice, else project.toml."""
        row = c.execute("SELECT scope FROM review_scope_preferences WHERE id=1").fetchone()
        configured = self.config.review_scope
        chosen = row["scope"] if row else None
        return {"scope": chosen or configured, "source": "operator" if chosen else "config", "configured": configured}

    async def review_scope(self) -> dict:
        return await self.db.read(self._review_scope)

    def _review_scope_command(self, c, name: str, p: dict, actor: Actor) -> dict:
        """runtime.set_review_scope: `scope` all, definitions or none; null returns to
        project.toml's. It decides for the candidates staged from now on."""
        self._role(actor, Role.OPERATOR)
        scope = p.get("scope")
        if scope is not None and scope not in REVIEW_SCOPES:
            raise HubError("INVALID_INPUT", "Expected all, definitions or none, or null for the project's", 422)
        c.execute("INSERT INTO review_scope_preferences(id,scope,updated_at) VALUES(1,?,?) ON CONFLICT(id) "
                  "DO UPDATE SET scope=excluded.scope,updated_at=excluded.updated_at", (scope, self.clock()))
        current = self._review_scope(c)
        self._event(c, "runtime.review_scope_selected", "runtime", {"scope": scope, "in_force": current["scope"]})
        return current

    def _note_staged_scope(self, c, candidate_id: str, review_id: str) -> str:
        """Record, at staging, the scope that decides for this candidate. Under `all` nothing is
        recorded: a candidate without a row is reviewed."""
        scope = self._review_scope(c)["scope"]
        if scope != REVIEW_ALL:
            c.execute("INSERT INTO review_waivers(review_task_id,candidate_id,scope,state,created_at) "
                      "VALUES(?,?,?,'undecided',?)", (review_id, candidate_id, scope, self.clock()))
        return scope

    @staticmethod
    def _waiver_row(row) -> dict | None:
        if row is None:
            return None
        result = dict(row)
        finding = result.pop("finding_json")
        result["finding"] = json.loads(finding) if finding else None
        return result

    def _staged_scope(self, c, candidate_id: str) -> dict | None:
        """What was recorded for the candidate at staging and decided since; None under `all`."""
        return self._waiver_row(c.execute("SELECT * FROM review_waivers WHERE candidate_id=?",
                                          (candidate_id,)).fetchone())

    def _review_waiver(self, c, review_id: str) -> dict | None:
        """The waiver that stands where this review's acceptance would, if its candidate was
        waived."""
        return self._waiver_row(c.execute("SELECT * FROM review_waivers WHERE review_task_id=? AND state='waived'",
                                          (review_id,)).fetchone())

    async def review_finding_wanted(self, candidate_id: str) -> bool:
        """Whether the candidate's validation report should say if it touches a definition: it
        was staged under `definitions` and is not decided yet."""
        def read(c) -> bool:
            row = self._staged_scope(c, candidate_id)
            return row is not None and row["scope"] == REVIEW_DEFINITIONS and row["state"] == "undecided"
        return await self.db.read(read)

    def _settle_review_scope(self, c, binding: dict, details: dict) -> bool:
        """Decide an undecided candidate once its machine validation accepted exactly it: waive
        its review, or keep it. `details` are those of the validation report just recorded.
        Returns whether the review was waived.

        This is the moment a review opens (Lifecycle._opportunity asks for the accepted
        validation), so no reviewer can have been admitted before it, and a waived request is
        `integrating` from the transaction in which it could first have been taken."""
        row = self._staged_scope(c, binding["artifact_id"])
        if row is None or row["state"] != "undecided" or self._accepted_validation(c, binding) is None:
            return False
        request = c.execute("SELECT state FROM review_requests WHERE task_id=?", (row["review_task_id"],)).fetchone()
        if request is None or request["state"] != "pending":
            return False
        finding = details.get(FINDING_KEY) if isinstance(details, dict) else None
        if not isinstance(finding, dict):
            finding = None
        # Under `definitions` only the domain's explicit "none found" waives: a missing or
        # malformed finding keeps the reviewer.
        waived = row["scope"] == REVIEW_NONE or (finding is not None and finding.get("definitions") is False)
        now = self.clock()
        c.execute("UPDATE review_waivers SET state=?,finding_json=?,decided_at=? WHERE review_task_id=?",
                  ("waived" if waived else "reviewed", canonical(finding) if finding is not None else None, now,
                   row["review_task_id"]))
        if waived:
            c.execute("UPDATE review_requests SET state='integrating' WHERE task_id=?", (row["review_task_id"],))
        self._event(c, "review.waived" if waived else "review.kept", row["review_task_id"],
                    {"candidate_id": binding["artifact_id"], "scope": row["scope"], "finding": finding,
                     "reason": self._scope_reason(row["scope"], finding, waived)},
                    binding["task_id"])
        return waived

    @staticmethod
    def _scope_reason(scope: str, finding: dict | None, waived: bool) -> str:
        """One line for the author's notification of the decision."""
        if waived:
            return ("No reviewer: the project reviews no candidate." if scope == REVIEW_NONE else
                    "No reviewer: the project reviews only a candidate that adds, changes or removes a definition "
                    "or a statement, and this one does not.") + " It goes to the Integrator's batch."
        if finding is None or not isinstance(finding.get("path"), str):
            return "A reviewer is assigned: the validation did not find that the candidate leaves every definition and statement as it is."
        if finding.get("reason") == "other_file":
            return f"A reviewer is assigned: {finding['path']} is neither a Lean file nor Markdown, and only a reviewer reads such a file."
        where = finding["path"] + (f" line {finding['line']}" if isinstance(finding.get("line"), int) else "")
        what = ", ".join(str(finding[key]) for key in ("command", "reason") if isinstance(finding.get(key), str))
        return f"A reviewer is assigned: {where}" + (f" ({what})" if what else "") + " is not a plain theorem left alone."

    def _waiver_report(self, c, waiver: dict, binding: dict) -> dict:
        """What stands for the review report of a waived candidate in the records of its
        publication: bound to the exact candidate as a report is, and plain about what it is."""
        domain = self._accepted_validation(c, binding)
        scope = waiver["scope"]
        why = ("the review scope `none` reviews no candidate" if scope == REVIEW_NONE else
               "the review scope `definitions` reviews only candidates that add, change or remove a definition "
               "or a statement, and the candidate's validation found none")
        return {**self._review_basis(binding), "verdict": "approve",
                "rationale": "No independent review: " + why + ". Machine validation accepted the exact candidate, "
                             "and the Integrator's batch built and checked the final tree.",
                "evidence": ["Machine validation evidence " + domain["id"]] if domain is not None else [],
                "qualifications": [], "review_phase": WAIVED_PHASE,
                "review_waiver": {"scope": scope, "finding": waiver["finding"], "staged_at": waiver["created_at"],
                                  "decided_at": waiver["decided_at"]}}
