# Operator edits of the Library

The operator can change the Library without a task: add, replace and delete files, from a few
to several thousand at once. An edit is not a contribution. It has no task, author, review or
contract, and workers cannot stage, check or publish one. It goes through the same door as a
batch: the head moves only at a batch boundary, through `RepositoryStore.publish` and a frozen
receipt. The ledger records the publication, and everything that follows a batch's
publication and does not concern its candidates follows the edit too
(`coordination/library_edit.py`).

## Commands

Every command is the operator's (`FORBIDDEN` for any other role) and takes an idempotency key.
The CLI is `taskctl library edit ...`. With `--url` the command goes to the running service,
which does the work in the background, and `--wait N` polls for up to N seconds until the edit
settles. Without `--url` the CLI owns the project and does the work itself before it returns.
Its publication then never waits at the door, because no Integrator is running to finish a
batch bound to the head.

| Command | CLI | Effect |
| --- | --- | --- |
| `library.edit.stage` | `stage --base C --summary S [--source DIR] [--delete P]... [--deletions-file F]` | Records the edit. Its check starts at once. |
| `library.edit.check` | `check ID` | Checks a checked or refused edit again against the current head. |
| `library.edit.publish` | `publish ID [--hold-minutes M]` | Publishes a checked edit at the next batch boundary. |
| `library.edit.cancel` | `cancel ID [--reason R]` | Ends the edit. If it holds the door, it lets go. |
| `library.edit.status` | `status [ID]` | Shows one edit, or the door, the latest 20 edits and their publications. |

`status` reads through `GET /v1/library/edits[?edit_id=ID]` and writes no receipt. The
repository status (`/v1/repository`) lists the edits' publications and the door. The
Integrator's queue view (`integration_queue`) shows the door as `library_edit`.

| Error code | When |
| --- | --- |
| `INVALID_INPUT`, `INVALID_PATH` (422) | The input is malformed, or the Library does not take one of the listed deletions. |
| `NOT_FOUND` (404) | No edit has that id. |
| `LIBRARY_EDIT_STATE` (409) | `check` of an edit that is publishing, published or cancelled. |
| `LIBRARY_EDIT_NOT_CHECKED` (409) | `publish` of an edit whose last check did not pass. |
| `LIBRARY_DOOR_HELD` (409) | Another edit is being published. Only one may hold the door at a time. |
| `LIBRARY_EDIT_ENDED` (409) | `cancel` of an edit that is published or cancelled. |
| `LIBRARY_EDIT_COMMITTING` (409) | `cancel` of an edit that is already moving the head. It is published or refused within moments. |

## The change set

An edit is made against a named base: the full id of a commit of the Library, normally the head
when the edit was prepared.

- **Files to write.** `source_dir` is a directory on the hub's machine. Each of its files is
  written at the same Library-relative path. The directory is read like a workspace snapshot,
  so these are skipped:
  - `.git`, `.lake`, `.venv`, `__pycache__`, `.taskhub-integration` and `.private` at any depth;
  - `drafts/` and `graphs/` at the top.

  A linked file or directory refuses the edit.
- **Paths to delete.** `deletions` lists them, or `deletions_file` names a UTF-8 file with one
  path per line (blank lines and lines starting with `#` are ignored). Each path must exist in
  the base.

The change set is read once, on the first check, and stored as a manifest of paths and blob
hashes. Later changes to the directory do not change the edit; stage a new edit to change it.

Every path meets the rules every contribution meets:

- the repository's rules: no unsafe characters, no reserved names, no drafts or graphs, no case
  collisions, no path that is both a file and a directory, and the file and byte limits;
- the candidate publication-path rules;
- the top-level names Git sync writes beside the Library: `taskhub/` always, and `external/`
  while the repository keeps vendored packages.

In a Lean Library an edit also leaves alone the files at the top that name the environment:
`lean-toolchain`, `lean-environment.lock.json`, `lake-manifest.json`, `lakefile.lean` and
`lakefile.toml`. The edit's validation builds in the project's registered environment, not in
what these files say, so it cannot judge a change of them; changing the environment is a
migration of the project.

A path both written and deleted is refused.

## The check

A check runs at any time and takes no lock. It applies the change set to the current head by
the three-way rule of a batch's source tree. For each path:

| How the path stands | Result |
| --- | --- |
| The head already has the edit's version, or the edit leaves the path as it was in the base | Nothing to do. |
| The head still has the base's version | The edit's version is applied. |
| Anything else | A conflict. |

Conflicts refuse the edit and list its paths. No merge markers are written, and nothing is
handed to the Integrator. An edit that changes nothing on the head is refused. So is a base
that is not an ancestor of the head.

The final tree is then committed (no ref moves) and checked. The checks that apply are those a
batch's final tree gets that need no task contract:

- instance wording, in the Lean and Markdown files the edit writes;
- the public notes rule, if the edit changes only `wiki/` or `notes/` Markdown;
- the domain's validation of the exact final tree. For a Lean Library:
  - an edit that changes or deletes anything but Markdown gets the Integrator's final-round
    validation (`LeanPlugin.validate_final_tree`): the environment's limits, paired sources
    without holes or axioms, plain sources, wording against the head, an acyclic import order,
    duplicate names (when on), and the Lake build of every module. The check's build asks for
    the `official` lane of the Lean service, a validation's, under the owner `operator`: a
    check holds nothing and may build thousands of modules, and on the Integrator's lane it
    would have the machine before every worker's check (`integrator_first`) and take one of
    the Integrator's own places (`per_owner`) for as long. The publication's build asks for
    the Integrator's lane: the edit then holds the door, no batch validates, and after the
    check little is left to build;
  - an edit of Markdown only gets the same checks without Lean, because no module reads it.

The checks that need a contract are not applied:

- the candidate's schema and publication policy;
- the binding to a task revision and its pinned environment;
- note publication paths;
- each contribution's own machine validation;
- independent review.

The check's `checks.applied` and `checks.not_applied` list both sets. Its `overlaps` list the
unpublished contributions (staged, accepted, or in the open batch) whose paths the edit
changes. These are for information: such a contribution meets the edit's change as it would any
other publication. On integration, the three-way rule finds a conflict and the Integrator
resolves or defers it.

A check that cannot be completed, for example because the Lean service is unavailable, returns
the edit to `refused` with the reason. A later `check` runs it again.

## Publication: the door

`publish` makes the edit hold the door from the moment of the request:

- no new batch is admitted;
- an open batch that is not yet bound to the head is not handed to the Integrator.

A batch is bound to the head once a workspace is prepared on it, or a round of it is frozen,
validated or being published. The edit waits while a batch is bound, or while the Integrator
is in a turn on the open batch, since it may bind the batch at any moment. `status` shows
what the edit is waiting for.

When the door is free, the edit enters it and goes through these steps:

1. **Applying.** It applies its change set to the head of that moment, as a check does.
2. **Validating.** It validates that exact tree.
3. **Committing.** It records its intent (the head, the commit and the snapshot) and moves the
   branch through `RepositoryStore.publish` with the frozen receipt.
4. **Published.** It records the publication and lets go. A batch admitted afterwards starts
   from the new head.

The edit also lets go, and publishes nothing, in these cases:

- a conflict or a failed validation (the edit becomes `refused`);
- a cancel;
- a TaskHub restart;
- an unavailable validation, or the end of the hold's life (the edit returns to `checked` and
  may be published again).

The hold's life is `hold_minutes` (default 360, at most 2880), counted from the request. It
ends a hold only before the intent is recorded.

| State | Meaning |
| --- | --- |
| `checking` | Its check runs. |
| `checked` | The last check passed; it may be published. |
| `refused` | The last check or publication found it wrong for the head; `error` and `check` say why. |
| `publishing` | It holds the door. Its phase is `waiting`, `applying`, `validating` or `committing`. |
| `published`, `cancelled` | Ended. |

### Crash recovery

The intent is recorded before the ref moves. A restart lets go of every edit that has not
recorded one. An edit in `committing` keeps the door and is reconciled against the exact head:

| Head after the restart | Result |
| --- | --- |
| Still the intent's head | The branch is moved. |
| Already the edit's commit | The publication is recorded. |
| Any other head | The edit is refused. |

`verify_publication` runs before the transaction; `publish` inside it only reads the frozen
receipt again.

### After a publication

- The new head is recorded (`library_edit_publications`; `_repository_head_recorded`), so
  worker workspaces move to it on their next refresh.
- Git sync publishes the new head. The Library's views, its counts and `/v1/library` follow it.
- Waits are judged again (`_wake`, `_refresh_waits`) as after a batch.
- An edit that changed more than Markdown counts as published mathematics for a deferred
  contribution waiting out a fault.
- The event is `repository.edit_published`, with the commit as its object.

The other events are:

- `library.edit_staged`, `_check_requested`, `_checked`, `_publish_requested`;
- `library.edit_door_entered`, `_committing`, `_released` and `_cancelled`.

## Preparing an edit with Git

Any working tree can be the source. The base must be a commit of the instance's own repository
(`.task-based/repository.git`, the branch `repository status` names). The commits Git sync
pushes elsewhere are different commits, because they also carry `taskhub/`, `external/` and a
generated `lakefile.toml`, so they cannot be a base.

To turn work committed on a clone of that repository into an edit:

```sh
base=$(git merge-base origin/main HEAD)   # the commit the work started from
git diff --no-renames --name-only --diff-filter=D "$base" HEAD > deletions.txt
git diff --no-renames --name-only --diff-filter=AM "$base" HEAD | rsync -a --files-from=- ./ ../edit-source/
taskctl --url http://127.0.0.1:8765 library edit stage --base "$base" \
  --summary "Why the edit is made" --source ../edit-source --deletions-file deletions.txt --wait 600
```

`--no-renames` writes a rename as a deletion and an addition. A whole checkout can also be the
source: its unchanged files are left alone, but the whole tree is read and hashed.

## Cost

Nothing that grows with the Library or with the edit runs on the coordination thread. That
thread only does the edit's ledger writes and the final `publish`, which reads the frozen
receipt.

| Work | Where it runs |
| --- | --- |
| Reading the source, comparing tree listings, writing verified blobs to Git, the commit | `pools.INTEGRATION` |
| The wording check | `pools.SOURCES` |
| The head's file map | The cached snapshot that worker refreshes compute anyway |

The comparison reads only the edit's own files.
