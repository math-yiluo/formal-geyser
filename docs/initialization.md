# Pinned Lean instance initialization

Run these commands from the application checkout. Initialization is explicit;
installing/importing the Python package never downloads dependencies or starts a
model. Native Git, Elan, and a supported native Codex executable must be installed.

```bash
uv run taskctl init ~/my-instance --domain lean --from-library ~/existing-library
```

The first seed build runs before the dashboard is available. On `taskctl init --domain lean`,
`--seed-replay` enables replay and `--no-seed-replay` disables it. The flag sets the applicable
`[lean_service]` default in `project.toml` (`replay_initial` for a plain seed,
`replay_adopted` with `--adopt-build`).

Add `--lean-lock FILE` to name the instance's Lean environment (see
[Baselines and the lock](#baselines-and-the-lock)); without it the lock beside the supplied
sources is used, and else the default baseline.

Omit `--from-library` for an initially empty mathematical Library. The source
directory may also be the new instance directory. The importer copies Lean and
Markdown files, and the license, notice and copying files of ported code (`LICENSE`,
`NOTICE`, `COPYING`, `LICENCE-MIT`, `NOTICE.txt` and the like), while preserving
module paths and the original files. Other files are not imported. It excludes
Git/runtime/private directories and dependency/build caches. Lake project
configuration is not imported: this runtime compiles directly with its registered
environment. An existing `lean-toolchain` or Mathlib entry in `lake-manifest.json`
must agree with the instance's baseline. Every imported Lean source requires its
same-stem, nonempty Markdown. Missing translations, proof holes, unsupported
imports, and compilation failures leave the instance unready, with diagnostics.
No Markdown translations or mathematical acceptance receipts are fabricated.

## Baselines and the lock

A baseline is a Lean release with the Mathlib commit of the same release tag. The
application supports these, listed in `bootstrap_pins.py`:

| Lean | Lean commit | Mathlib tag | Mathlib commit |
| --- | --- | --- | --- |
| 4.34.0 (default) | `293d5d0c0c3f3dded4688b3ccd6a33939ac5102b` | v4.34.0 | `5ed2965256430c3649e86755f9576b54eca72435` |
| 4.35.0 | `eb6cafb7290e8bd5f2937522d8d804f58f02bafc` | v4.35.0 | `56a005855ea17e0b0958f73ec801ae140b0a1679` |

The Mathlib release's toolchain file selects the Lean release. Transitive package commits
come from that exact Mathlib `lake-manifest.json`; initialization never follows a moving
branch or runs a floating dependency update. It verifies the real compiler's Git identity
and the detached checkouts. Only a listed baseline can be chosen: there is no option to
name another commit.

An instance's environment is its lock, `lean-environment.lock.json`: the four pins of its
baseline and, optionally, pinned packages. `taskctl init` takes it from `--lean-lock FILE`,
else from the lock beside the sources of `--from-library`, else it is the default baseline
with no package. It is fixed together with the initial Library: the complete lock is written
into the Library, the initialization record keeps the pins, and every later check reads them
from there. A later `prepare` with another lock is refused. An instance never changes its
baseline or its packages; moving a Library to another baseline is a migration into a new
instance.

```json
{
  "lean_toolchain": "leanprover/lean4:v4.35.0",
  "lean_commit": "eb6cafb7290e8bd5f2937522d8d804f58f02bafc",
  "mathlib_repository": "https://github.com/leanprover-community/mathlib4.git",
  "mathlib_commit": "56a005855ea17e0b0958f73ec801ae140b0a1679",
  "packages": [
    {"name": "Example", "repository": "https://github.com/OWNER/NAME",
     "commit": "0123456789abcdef0123456789abcdef01234567",
     "roots": ["Example.Main.Theorem"]}
  ]
}
```

### Pinned packages

A package is another Lean library, at an exact commit of a GitHub repository, of which the
Library may import some modules. Its pin names:

- `name`, `repository`, `commit` (a full commit hash, never a branch or tag);
- `roots`: the modules the Library may import. Their import closure inside the package is
  what is compiled; no other module of the package is available;
- `source_directory`, optional: where the package's modules start in its repository;
- `lean_options`, optional: the Lean options the package is compiled with. Left out, they
  are read from the `[leanOptions]` table of the package's `lakefile.toml`; a package
  configured in Lean must have them named here;
- `source_sha256`, optional: the content hash of the closure's source files and of those
  options. Preparation computes it and refuses a lock that names another;
- `vendored`, optional: `true` for a package whose files are kept with the Library and not
  fetched ([below](#vendored-packages)).

Before the initial Library is frozen, preparation checks out each package and completes its
pin with the options and the hash, so the lock written into the Library records what was
read. After Mathlib imports, each package's closure is compiled once, in order, against
Mathlib and the packages before it, in a workspace of the instance's own: the closure's
files are copied in and compiled with the pinned compiler. The package's Lake configuration
is never loaded and nothing is written into its checkout, so the only code of a package
that runs is the elaboration of the compiled sources (the environment is
`trusted-code-only`, as for the Library's own sources). A module that Mathlib or an earlier
package already provides is refused. The compiled closure is registered with the
environment as one more prebuilt library, hashed file by file like Mathlib's. A final check
imports Mathlib by itself, and then the roots of each package by themselves: a package's
modules are each compiled against the Mathlib modules they import, and need not all import
beside the whole of Mathlib, where two libraries may declare one name (weil-conjectures
a25955c and Mathlib 56a0058 both declare `CategoryTheory.TwoSquare.GuitartExact.prod`). A
Library module that imports two modules declaring one name is refused by the compiler.

A package is not reviewed by being pinned. Its theorems reach the Library only through
Library statements that use them, which are reviewed as any other, and the declaration
check of a submitted proof covers the assumptions of everything it uses, the package's
declarations included: a `sorry` or an added axiom in the closure shows there.

### Vendored packages

A package marked `"vendored": true` is not fetched. The import closure of its roots is kept
with the Library, byte for byte as at `commit` of `repository`, which then only record where
the files were copied from: an instance whose packages are all vendored needs no repository
but Mathlib's. Its pin names `lean_options` and `source_sha256`, since there is no
`lakefile.toml` to read and the hash is what the files are held to. That hash is the one a
fetched pin of the same commit, roots and options computes, so a vendored package can be
compared with its origin at any time.

The files are one directory for each package, by its name:

- beside the sources of an initial Library, `external/<name>/`: the modules of the closure
  under their module paths and, at its top, the package's license and notice files. Nothing
  else may be there, and a Lean file outside the closure is refused. `taskctl init
  --from-library` takes the package from there; the Library itself never holds `external/`;
- in the instance's repository, a branch of its own, `external/<name>`: one commit without
  parents, with the pin as its message. Nothing moves that branch. The Library's branch and
  tree, worker checkouts, published views and validation hold none of these files: they
  cost one copy for the whole instance, and they are neither reviewed nor compiled as
  Library modules;
- in the public repository, when Git sync is configured, `external/<name>/` in the tree of
  every published commit, beside the Library and `taskhub/`; the `lakefile.toml` published
  with it declares the package as a library with the options of its pin, so that the tree
  builds with Lake;
- in the library of a core bundle, `external/<name>/` again, where an
  instance initialized from the bundle finds it.

To vendor a package, check the other library out at the commit to keep, and run

```bash
taskctl vendor-package CHECKOUT LIBRARY --name NAME \
  --repository https://github.com/OWNER/NAME --root Some.Module --root Another.Module
```

It copies the closure into `LIBRARY/external/NAME/` and prints the entry to put into the
`packages` of the Library's `lean-environment.lock.json`. It fetches nothing and changes
nothing in the checkout, and it reads the files of the checkout's HEAD commit from Git's
object store, not from the working tree, so nothing untracked, ignored or locally modified
can enter. Preparation then reads the files, holds them to that entry, and compiles them as
it compiles a fetched package. An instance with vendored packages keeps the name `external`
at the top of its Library free, in every letter case: initialization refuses sources that
use it, and the sync refuses to publish a Library that does.

The new instance records an existing supported Codex executable and its observed
version. Automatic discovery prefers this application's optional local 0.177.3
installation, then a supported executable on PATH. `--codex-executable PATH`
selects an explicit installed executable. No Codex installation, application
version change, global default change, or older-instance migration is performed.

## Taking the outputs of an earlier build

The check of the initial Library compiles every module of it. Where the same sources have just
been compiled with the same toolchain and libraries, as at the end of a migration to another
baseline, that is hours spent to learn nothing. Name the earlier build:

```bash
taskctl init ~/my-instance --domain lean --from-library ~/migrated-library --adopt-build ~/migrated-build
taskctl --project ~/my-instance prepare --adopt-build ~/migrated-build     # an instance left unready
```

`--adopt-build` names a Lake project that holds its sources and its `.lake/build`; it may be given
several times, and a module is taken from the first that qualifies. The instance's user must be
able to read it. The check then builds the initial Library as always, in the Lean service, with
one difference: for a module the earlier build compiled from the same source, the compiler is not
run and the earlier outputs are put in place (`lake_adopt.py`). A module is taken only if

- the earlier build's own record of it, the trace Lake keeps beside a module's outputs, is of a
  compile, says nothing of `sorry`, and every output it names is there;
- the source the earlier build has for the module equals the source to build byte for byte;
- every project module it imports is taken from the same build.

Any other module is compiled. Lake computes each module's input hash itself and records the
outputs under it, in the slot and in the artifact cache, so the validations that follow find the
Library built. After the build, the record Lake wrote for each module taken is compared with the
earlier build's record of it: the compiler, the options, the arguments, the source, the outputs
of the project modules it imports and its own outputs, each by Lake's hash on both sides. If one
differs, outputs were taken that this build would not have produced: the check fails, nothing of
the build is kept, and the instance stays unready.

What the earlier compile said is not repeated: a warning of a module that is taken is not seen
again. The earlier build must be one that Lake completed; `lake build --no-build` in it says so.

The initialization record names the supplied builds in `adopted_builds`.

## Kernel replay of the initial Library

An initial Library built from source uses `replay_initial` (on by default). Supplying
`--adopt-build` selects `replay_adopted` (off by default). In either case, a successful build
that skips replay records `"kernel_replay": "deferred"` and saves the frozen snapshot ID and
environment in `.task-based/initialization-replay.json`. Later checks with replay enabled
cover the project modules they reach. To replay the whole initial Library, run

```bash
taskctl --project ~/my-instance replay-initial
```

This requests one official check of the frozen initial Library and can run while the instance
works. If `replay_deferred` is off, the service explains the refusal before starting a job.
The record reports a pass only with replay evidence for every module. If the Lean service is
off, choose **Start Lean service to edit controls** in the Lean panel.

## One cache per instance

```text
my-instance/
  project.toml
  .dependencies/
    lm-<baseline-key>/      # Mathlib sources, exact packages, compiled artifacts
      packages/<name>/        # A pinned package's checkout at its commit, or a vendored package's files
      package-builds/<name>/  # Its compiled closure, a prebuilt library of the environment
  .task-based/
    initialization.json   # Preparing, failed, or ready; exact environment and seed
    repository.git/       # Managed public Library and wiki; each vendored package on its branch
    workers/              # Each worker's own source workspace, no Mathlib copies
```

All workers in this instance share the same prebuilt roots. Different instances
have their own cache. An already installed matching Lean toolchain is reused;
if absent, Elan installs the fixed toolchain under this instance's cache without
changing the user's global toolchain or default.

A process lock serializes cache preparation. The official Mathlib cache command
(`Cache/README.md` in Mathlib)
downloads and unpacks the fixed build cache once. A full `import Mathlib` check
must succeed. If the cache is incomplete, initialization builds missing outputs
in the same shared checkout. Healthy retries reuse compiled outputs without
repeating cache downloads/builds. Verbose subprocess logs are bounded; builds
have no elapsed-time deadline. Disk exhaustion or interruption cannot mark a
partial cache ready. Partial owned downloads remain available for retry.

The initializer registers exact library manifests and the pinned compiler, then
records operator authorization of that execution environment. Project validation
uses the bundled Lake build adapter. It compiles the initial project source and initializes
the managed repository. Imported source is an operator-supplied baseline; it does
not acquire invented artifact IDs, peer-review verdicts, or proof receipts.
New publications still require the normal independent review and verification.

## Readiness and recovery

```bash
uv run taskctl --project ~/my-instance prepare
```

Use `prepare` to finish an interrupted initialization or verify an existing
instance, with the service stopped and all previous execution reconciled.
Its original captured source is retained across retries; a retry cannot silently
replace it with edits made since capture. Use a new instance for a different
initial Library or another lock. Existing managed repositories are preserved.

Only a complete `.task-based/initialization.json` and matching cache/environment
receipts allow Lean run admission. The receipt stays small, since every admission reads
it: the seed check records how many modules it compiled and their digest, and writes its
full report, every module named, to `.task-based/initialization-check.json`, whether the
check passed or not. The backend gates run start/resume, worker
claims, and native worker/helper launches. Removing the cache, changing its pins,
or withdrawing its environment blocks new execution. Routine admission performs
small identity/presence checks; compilation and publication retain the existing
full content-integrity verification.

Workers receive the prepared environment ID and the source locations of Mathlib and of
the pinned packages (also `LEAN_SRC_PATH`), with each package's name, commit and roots.
They compile and check with `lean_check`, which the project's Lean
service runs; their shells have no Lean or Lake
command, and they must not clone/update/rebuild Mathlib in individual workspaces. Initialization
never starts workers, resumes a stopped project, or authenticates a Codex profile.
Start a run explicitly after initialization succeeds.
