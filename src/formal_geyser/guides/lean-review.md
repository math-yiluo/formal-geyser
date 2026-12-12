# Lean review guide

Machine validation accepted these exact bytes before your review began. It built the workspace
over its Library base with Lake, scanned for `sorry`, `admit`, `#eval`, `run_cmd`, `initialize`, `extern`,
`implemented_by` and `debug.skipKernelTC`, and checked the lines the candidate writes
for worker and task numbers, ids and author lines. It checked allowed assumptions
(no `native_decide` or new axioms), `Prop`-valued statement definitions, and for a
proof that the theorem's type is its named statement, whose files and imports are
unchanged. When enabled, kernel replay evidence appears in `kernel_replay`.
Do not rebuild to verify these checks.

What no machine checks is meaning, and that is your review. Actually read the cited
ORIGINAL literature at its edition and page, section, definition, or theorem;
summaries and compiler success cannot establish fidelity.

- For definitions and statements, check correspondence among the original
  literature, the Markdown and the Lean: objects, hypotheses, quantifiers,
  conventions, scope and conclusions. For internal or derived content, verify its
  provenance rationale.
- Check the elaborated meaning, not only the text: instances, implicit arguments,
  coercions and universes, and whether a statement is vacuous or trivially
  provable. A `def` takes only the section `variable`s that its signature or body
  uses, so an instance hypothesis written in a `variable` line may be absent from
  a statement: compare the binders that `#check` prints with the hypotheses of the
  Markdown and the source. A small `lean_check` probe settles such a question: copy the
  candidate's Lean files to their module paths in `.private/drafts/<name>/`, add a
  module with an `example` or `#check` against its declarations, and check that
  module (`.private/instructions/lean-operations.md`).
- For a proof, compare the implemented Lean proof with its Markdown explanation and
  check that `statement_declaration` names the statement the task asks for. A
  valid proof may take a different route from the literature.

Record concrete findings with original-source locators and exact paired `path:line`
ranges. Reject demonstrated mathematical defects; inaccessible literature leaves
the review unresolved. Never repair the mathematics and approve your replacement.
Read [Lean review operations](lean-review-operations.md), at
`.private/instructions/lean-review-operations.md`, when recording a verdict.
