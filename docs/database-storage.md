# Coordination storage

SQLite remains the transactional ledger, not the authority for authored content.
Tasks, notes, wiki, source pairs and conversations retain their native file paths.
This change neither changes mathematical acceptance nor starts a run.

## Read and write boundaries

- One writer connection serializes mutations, delivery receipt creation, native
  file reconciliation and recovery. WAL and `synchronous=FULL` remain enabled.
- Four thread-affine connections open the existing database with `mode=ro` and
  `query_only=ON`. Only explicitly audited getters use them: SQL-only ones (run/worker
  status and listings, restart admission metadata, pending-message signals, the list
  of files an Integrator batch view will check), and the file-backed views a worker
  reads most, a task (`inspect`) and an artifact or record (`fetch`), which open and
  check their files there instead of on the writer (`NativeWorkflow._native_view`).
  Each callback holds one read transaction and releases it on success or failure. A
  record the archive mover moved between that snapshot and its file read is read again
  on a newer snapshot.
- `Database.call(..., write=False)` does not imply read-only. For example, reading
  unread messages can create delivery receipts and must stay on the writer.
  Each thread's per-call verification cache of file-backed views is cleared before
  each writer call and each read, so it never outlives one operation. A check kept
  across calls (a task revision,
  a pinned archive, a blob) is keyed by the ledger identities it was checked against
  and reused only while the checked files keep their size, modification time and ID.
  An Integrator batch view makes those checks on a worker thread before its call.
- The writer page cache is 64 MiB; each reader's cache is 8 MiB. Temporary SQL
  storage is not forced into memory. Startup schema/recovery runs once on the
  writer, before any reader opens; readers never run recovery or clear native caches.

## Exact receipts and machine reports

`artifact.accept` returns the candidate ID, current status, decision and new
evidence identity, rather than the complete artifact and its previous evidence.
`integrator.prepare.reserve` stores only the source identities/hashes needed to
compose the batch. Full artifact history remains available through `fetch` and
the artifact API. Retrying a committed command returns its original result.

A native call's core response refers to its canonical command receipt instead of
copying that body again. The backend resolves and checks the reference before
recovery uses it. The exact final model-visible reply is still retained separately.
Command keys do not expire: a long pause must not turn a retry into a new mutation.

Machine report details larger than 4 KiB are canonicalized, hashed and compressed
once under `.task-based/reports/<prefix>/<sha256>.json.gz`. Installation is atomic
and finishes before SQLite commits a reference. Identical bodies share bytes but
never share verdict identities or skip validation. A failed transaction may leave
an unreferenced report; it cannot leave a committed reference to a partial file.

The ledger stores a small summary, exact snapshot/candidate identities, a
`report_file` reference and the aggregate process-quiescence result. Any nested
negative quiescence result remains negative. Original compiler stdout/stderr and
all other report fields remain available in the compressed JSON; they are not
truncated there. Small reports stay inline. Batch projections can repeat small
summaries, but large whole-tree output is stored only once.

Report paths are relative to the current instance's `.task-based/`, so backup
relocation does not change normalized command hashes. The local owner API
`GET /v1/reports/<sha256>` returns the full verified JSON.
Missing or corrupt bodies produce an explicit error. Backup and restore must
include `.task-based/reports/` as well as the database and other durable content.
Do not collect receipts, reports or blob snapshots merely because they are old.

## Workspace preparation

Workspace traversal, file hashing and immutable blob writes run outside SQLite's
executor. Candidate capture retains its bounds, link checks and two exact passes,
which read every file; so does the check before an integration checkout is removed.
File metadata is not substituted for that content evidence. Other snapshots
(checkpoints, a turn's end) also compare two captures, but a file keeps the hash
the previous snapshot of its directory read while its size, modification and
change times, inode and device are unchanged and it had not changed for 2 s
before that snapshot; a file written within the same timestamp tick could
otherwise keep its times. The kernel sets the change time on every write and no
unprivileged process can set it back. A Library refresh tells a worker's own
changes from Library files by the same hashes. The short commit rechecks
worker/attempt/session/epoch, task revision and recorded Library base before
using the prepared snapshot. Snapshots and Library refreshes for one worker share
the worker's workspace lock in TaskHub. A refresh's per-file work, the resting of a copy
and its restore also hold the workspace's file lock (`library_checkout.workspace_files`, an
exclusive `flock` on `workers/<id>`), and a restore passes it before any snapshot.

They run in TaskHub's workspaces thread pool, never in the default executor that light
calls use (`coordination/pools.py`). While TaskHub serves, a snapshot's listing, reading
and storing run in a bookkeeping worker process (`[coordination] bookkeeping_processes`,
default 4; `formal_geyser.offload`), outside TaskHub's interpreter lock; TaskHub passes the
remembered hashes in and keeps what comes back. Blobs are named by their content and written
by atomic rename, so any process may write them, and the blob store's lock guards only its
caches. A native tree of 512 files or more (a Library view) is verified in such a process
too. A verified view is reused while its manifest, folders and files keep their size,
modification time and file ID; for a view of 512 paths or more that walk also runs in such
a process (`content.watch_unchanged`), which is passed the paths and identities as two byte
strings and answers yes or no. A new Library view is written in such a process as well
(`content.stage_view_files`): it is passed the view's paths and the hashes of their blobs,
copies each file out of the blob store, writes the manifest, flushes once, reads every file
back against its hash and returns the folder, which TaskHub renames into place. Callers that
waited together for a view share the walk that shows it unchanged (`public_view`'s `asked`).

The per-file work of a checkout runs there as well (`library_checkout.refresh_files`,
`library_rest.rest_files`, `library_rest.restore_files`). For a refresh, TaskHub compares
the head's and the base's file maps, which it keeps for the two most recently read Library
snapshots, and passes the process the changed paths with their two hashes and what the last
snapshot remembers of those files.
The process looks at each path, writes or removes the files only the Library changed and
writes each conflict's incoming file, with the checks, refusals and errors of the same
function run in a thread. The pool thread that asked waits for it, so the caller's
cancellation still waits for a started change. If the process ends, the call is made again
in that thread from its first look: a file already written is equal to the head and is
left, and a file the process was writing when it ended can be reported as a conflict, as
after a crash of TaskHub at that point. The file lock keeps that second call, or a call of
a restarted TaskHub, from running beside a process that has not ended yet.

Claiming work reserves its existing attempt and fence, then prepares the Library
checkout outside the writer. `attempt_workspaces` records that boundary;
`turn.reserve` refuses inference before it. The run driver does not wait for the
checkout while it admits: each activation prepares its own, at most four at once,
before its first model turn (`next_assignment(prepare=False)`). Other callers get the
assignment only after the checkout and base record commit.

Admission reads only what it may admit. One query lists the reviews, then the other
tasks, that may have saved work, already in admission order (pinned, then priority and age); each
is checked exactly and read in full only when its turn comes. Resumption tickets of
busy workers and message wakes of workers with work in hand are not tried. Open tasks
nobody works on yet are not read at all while none can get a worker: no idle worker
on an account with a free session and no session for a new worker, or no session for a
new worker while an assignment decision runs. While a decision runs, an open task that
would wait for another decision is not read in full either. An exact claim replay cannot refresh
an already prepared workspace. Interrupted preparation remains recoverable under
the existing no-model-dispatched rules. Local preparation failures are isolated
to that worker; unrelated admission remains available.

This removes the large workspace operations from transactions. It does not
pretend that every filesystem operation is gone: small native-file installs and
publication/reconciliation still retain their existing transactional boundaries.
Git expected-head checks, publication recovery and process quiescence are unchanged.

## Usage

Each `(worker_id, epoch)` retains one current cumulative sample in both native
and normalized accounting. Equal totals do not charge twice; regressions still hold
uncertain accounting and never refund tokens. Runs retain their charged totals. `turn_usage_totals` keeps integer
start/end totals per turn; exact conversations and native transcripts remain files.
Helper accounting still deduplicates incremental samples by sample ID, because
those are deltas rather than ordinary cumulative worker totals.

The runtimes' `usage.record` commands share transactions (`storage.GroupedWrites`): those
waiting when a job of the coordination thread starts run in it, each in a savepoint of its
own, under one COMMIT, and each caller is answered after it. Account usage reports
(`{backend}_profile_usage`) are noted in memory and written by one job at a time, the latest
of each window; a limit writes those noted before it in its own transaction, and the views of
the windows count what is noted with what is written.

How much of the token usage is recorded is a setting (`coordination/usage_recording.py`):
`[coordination] usage_recording` in `project.toml`, or the operator's choice, which overrides it
(`runtime.set_usage_recording`, `taskctl backend usage-recording`, Project settings in the
dashboard; `GET /v1/runtime/backend` reports it as `usage_recording`).

| Mode | What is written | What it costs |
|---|---|---|
| `live` (default) | Each sample as it comes. | A writer job and a COMMIT for each drain of each running turn. |
| `turn` | A turn's samples together when it ends, each recorded as if it had come alone: the same numbers as `live` once the turn is over. Up to 1,000 are kept; a turn with more records them in parts. | Token counts stand still while a turn runs. A turn whose process dies loses its own samples; the conversation's next recorded sample still carries its cumulative total, so the run's total catches up. |
| `off` | Nothing. | Run totals, the turns' token counts and what is read from them (`/v1/runtime/rotation`, credits) stand still. A decision's usage (`helper.usage`) is not recorded either. |

The account usage windows are another record and are written in every mode: they decide
which profile a backend uses. The context size that asks an aggressive conversation to
rotate is judged from the samples as they come in every mode. In a project that has not
always recorded as `live`, the growth a rotation needs is counted from the conversation's first
request on record or the first its runner saw, whichever is smaller (after a restart of TaskHub
the runner's is a later one); in a project that always has, from the one on record, as before.

The runner reads the mode whenever an activation or a decision begins, and every running turn
follows it from its next sample; samples a running turn kept for its end are dropped when
recording goes off. When recording goes on again after `off`, a conversation's
count continues from its first sample recorded after that: of what its cumulative total grew
by meanwhile, only that sample's own request is charged and counted for its turn. A changed
`project.toml` is noticed when TaskHub starts.

Assignment decisions keep their small offer (the idle workers and their previous task
titles) inline.

## Tree manifests

A snapshot's manifest lists every file of its directory, so each snapshot of a workspace that
holds the Library is a blob of the whole Library's paths and hashes. For a large Library
these manifests come to be most of what `.task-based/objects/sha256` holds, while two manifests
made within the hour differ in a few entries.

The store can keep a manifest of at least 256 KiB packed, in the file `<sha256>.tree` beside
where the blob would be (`coordination/tree_blobs.py`): the entries in which it differs from a
base, another manifest stored whole and compressed, or itself whole and compressed when no
recent base is within 512 entries of it. The blob's name stays the SHA-256 of its bytes. Every
read rebuilds the bytes and checks them against the name, so a damaged packed file or a missing
base is a blob integrity failure and never another manifest. Blobs that are not manifests, and
smaller manifests, are stored as plain files.

- `taskctl store status` reports whether the store packs what it writes and how many manifests
  it holds in each form. It stats every blob of the store.
- `taskctl store packing on` makes the store pack the manifests written from then on; `off`
  returns to plain files. The switch is the file `pack-trees` in the store's directory and
  takes effect at once. Both forms are read whether it stands or not.
- `taskctl store pack` packs the manifests already stored, the oldest first, and may be stopped
  and run again (`--limit`, `--seconds`). A plain file is removed only after its packed file
  was read back and gave the same bytes.
- `taskctl store unpack` stores every packed manifest whole again. It is refused while packing
  is on and needs the manifests' full bytes of free space.

These commands work on the store's directory, take no project lock and may run beside the
service. One `store pack` or `store unpack` runs at a time (the lock file `tree-convert.lock` in
the store's directory); a second one is refused.

A difference is written only on a manifest that is packed whole at that moment, and a packed
file is never replaced by another, so no two manifests come to rest on each other. `store
unpack` unpacks the differences before the bases, and a read takes a base in the form it has
now. The store never removes a blob. Whoever removes manifests by hand must keep those that
packed differences name as their base: the `base` in the second line of a `.tree` file.

**Order at a deployment.** A process whose code is older than this reads no packed manifest: to
it the blob is missing. Deploy the code with the switch off, which changes nothing that is
stored. Turn packing on, and run `store pack`, only when TaskHub, its bookkeeping processes and
the Lean service all run the new code. Scripts that read manifests from the store's files must
read them through `BlobStore`. Before a return to older code, turn packing off and run
`store unpack` to its end.

## Maintenance and rollout

New databases enable `auto_vacuum=INCREMENTAL`. The service attempts a bounded
256-page incremental-vacuum/passive-checkpoint pass every 30 minutes, only when
the writer queue is idle. Busy readers do not force a blocking checkpoint.
There is no online full `VACUUM`, age-based command deletion or automatic blob GC.

Sanitized `runtime-events.jsonl` rotates at 16 MiB and retains four compressed
chunks. Rotation shares a lock across runners. This diagnostic retention does not
delete ledger events, requests, model inputs/responses or validation evidence.

Every project uses the aggregated accounting schema. Physical compaction is separate
offline work, with a backup and explicit verification of accounting and recovery
references. Do not assume an estimated final database size until a representative run is measured.
