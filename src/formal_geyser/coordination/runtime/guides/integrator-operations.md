# Batch operations

1. `batch_status` shows the fixed membership and current round, with each
   contribution's reviewer `integration_notes` when given.
2. `batch_prepare` returns an isolated combined workspace. Edit it with native
   file tools. Conflict markers identify the contributing artifact; resolve them.
   Use `batch_resolve(paths)` to stage resolved or intentionally added files;
   untracked files are not automatically included.
   After deferral, prepare again before validating. The same workspace is kept: the
   deferred item's files are taken out of it (`checkout.rewritten` in the result) and
   your edits to other files stay (`checkout.kept_edits`; look whether each is still
   wanted without the deferred item). An edit of yours to a rewritten file is undone
   (`checkout.discarded_edits`). When the workspace cannot be kept (the Library's head
   moved, say), the result names a new workspace without your edits.
3. `batch_validate` freezes that complete tree and returns per-candidate machine
   reports, exact integration IDs, commit, and snapshot. If the actual diff is
   only unpaired public Markdown under `wiki/` or `notes/`, it checks readable nonempty pages,
   the README and the wording below without launching Lean. You check entries and local links. Other changes retain domain checks.
   A line the batch adds or changes in a Lean or Markdown file that names a worker, reviewer
   or task by number, an id or a worker as author rejects the round before any Lean job; the
   `reason` lists each line with what to write instead (`details.instance_wording`). A line
   that was in that file before, or in a file the batch removes, is not the batch's.
   A name that two modules of the Library would declare after the batch rejects the round:
   before any Lean job when the batch's files show it, else after the build. The report's
   `reason` lists each duplicate with its files and lines (`details.duplicate_names`). What the
   files show before Lean is reported in one round.
   An edit of a file the Library already has, with more modules of the Library behind it
   than the limit (the module and all that import it, which the build compiles again),
   rejects the round before any Lean job; the `reason` lists each such file with the number,
   the lines the edit adds and removes, and the contributions that change it, or says that
   the edit is your own (`details.rebuild`). Move what was added into a new module, defer the
   contribution, or call `batch_validate(rebuild=[paths])` naming the files whose edit stays.
   A build that meets an error is ended a few minutes after its first failed module, and the
   `reason` says so; what it compiled is kept for the next round's build.
   A failed or unavailable round grants no publication authority. You may correct
   meaning-preserving engineering issues or defer an item, then validate again.
4. Before publishing, make sure the validated tree keeps the whole Library
   semantically consistent (see the Integrator guide). The original independent
   reviews remain the per-item semantic acceptance; no confirmation file is needed.
   A contribution shown as `review_waived` has no review: the project gave it no
   reviewer (see the Integrator guide).
5. `batch_publish(round_id)` submits this exact validated round and drains.
   The coordinator publishes one commit, records each original review separately
   (for a contribution without a reviewer, that its review was waived),
   archives each artifact, and then notifies its task.

`batch_defer(candidate_id, reason)` retains the item outside this batch and keeps
its independent acceptance/history. Two optional fields make it return to the queue
by itself: `retry_after_fault: true`, for a sound item when a fault of the service
or the machine stopped the batch (queued again once a batch of mathematics has been
published, or after six hours), and `retry_after: [candidate IDs]`, for the accepted
contributions it needs in the Library first (queued again once all are published;
given up, and its author told, if one of them is rejected, withdrawn or superseded,
or after a week). `batch_status` shows such a deferral with its `retry`. Contact the author or reviewer using
`talk_send(recipient_id, text)` and name the artifact ID in the text.
`batch_retry` returns an item to a future batch only when new information resolves
its blocker. When no item remains included (defer each one, a withdrawn one too),
call `batch_finish_empty`; it publishes nothing.
In a correspondence-only turn, answer messages and use `batch_retry` if justified;
do not attempt integration without a current work assignment.
