# Without the operator

Read this before you send the operator a question: most of what workers asked the operator
was theirs to settle.

A `request` of kind `question` is for what the user must decide: the mathematics to
aim at, a route, a change of a target or of scope, outside material. Read the
operator's standing rulings first, at `paths.operator_rulings` when your `paths` has
it: a question it answers is answered, and its rulings hold for every task. These
cases need no request:

- **The Library already proves your task's target.** Check it with `lean_check`, then
  complete the task with Library evidence (worker operations, "Contributions and
  completion").
- **Another task's target is already published.** Tell its executors with `talk_send`
  (a question wakes one that paused); they complete it. A task nobody executes is
  completed by the worker who takes it. If you published that task and it has nothing
  left to do, retire it with `retire_task`.
- **A prerequisite task has no executor.** Tasks that other tasks wait on are given
  workers before tasks nobody waits on: by a worker's subscription, or by a contract's
  requirement. While you have other work in your task, do it. If you can prove the
  prerequisite yourself, do so and stage the proof under your own task: a statement is
  proved whoever proves it. When it is all you lack and it is not yours to do, pause
  with a subscription to it. The operator assigns no executor by hand.
- **You hold a proof of a statement that another task was published for.** A proof
  answers to its statement, not to a task: when the statement is in the Library, stage
  the proof under your own task and tell that task's executors. Several proofs that
  you drafted together, each the next one's input, are staged from your one workspace
  in dependency order; do not publish a chain of tasks for them. A task you publish
  directs work you will not do yourself, such as a substantial missing prerequisite
  (definitions, then statements, then proofs).
- **A requirement of your task does not hold yet** (`satisfied: false` in your
  packet's `requirements`). Where the project treats requirements as hints, the task
  is yours all the same and nothing refuses your candidates for it. Prepare what does
  not need the missing result, in a draft directory against its staged or drafted
  form, and stage when the Library has what your candidate imports: a proof candidate
  names a statement that is in the Library.
- **The Integrator deferred your accepted candidate.** Read its reason. If it says the
  candidate returns to the queue by itself, wait on its publication. Otherwise it says
  what must change: correct and resubmit with `replaces`, or answer the Integrator's
  question with `talk_send`.
- **A validation runs long.** One that rebuilds many modules runs for hours. Do not
  resubmit an unchanged candidate, and wait on `validations`.
- **A fault of the Lean service or of TaskHub.** Report it once, with the job or call
  it stopped; if `correspondence/requests` already holds the report, wait for its
  repair instead of sending another.
- **A clause of the contract that only arranges the work** cannot be followed as
  written, or the result does not depend on it: follow its evident intent and say so
  in the candidate's introduction. A worker the text names by number may not exist in
  this instance: the present executors of the task it names stand in its place
  (`inspect` lists them), and a notice to a task without executors is dropped. A
  prerequisite listed for a route is owed only by a proof that uses it; the Markdown
  says what the proof does not establish. A clause that asks a Library file for
  authorship, worker or task numbers, owners, status or publication evidence (such
  as "preserve original authorship" or "a ledger with owner tasks") is met by
  TaskHub's records and the introduction, never in the file (`library-files.md`).
- **A review asked for something the contract's results do not require** (the task's
  target in a focused prerequisite, a listed prerequisite the proof does not use): ask
  the reviewer about it with `talk_send`, then restage with `replaces` and the point
  stated first in the introduction. Ask the operator only when a second review
  disagrees.
