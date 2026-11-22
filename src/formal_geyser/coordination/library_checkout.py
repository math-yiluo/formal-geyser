"""The file work of a worker's Library checkout, in whichever process runs it.

Refreshing a checkout, writing back a rested copy and resting one are loops over the Library's
files. They are module-level functions of plain values here and in `library_rest`, so that
`formal_geyser.offload` can run them in TaskHub's bookkeeping worker processes (`[coordination]
bookkeeping_processes`); without those processes the same functions run in the calling thread.
This module imports no ledger model, so a worker process stays small.
"""
from __future__ import annotations

import logging
import os
import stat
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from .. import offload
from .content import TreeView, _path
from .storage import BlobStore, KnownHashes, snapshot_identity, trust_directories

logger = logging.getLogger(__name__)
_UNLOCKABLE: set[str] = set()  # Folders whose file system refused a lock, each reported once.


@contextmanager
def workspace_files(work: Path) -> Iterator[None]:
    """Hold the file lock of a worker's workspace: an exclusive `flock` on the folder beside
    `work/`, which no sandbox writes. Every function that writes or removes the workspace's
    Library files holds it from its first look to its last change, in whichever process it
    runs, and a restore passes it before any snapshot is taken.

    TaskHub's own callers are already kept apart by the workspace lock (Hub._workspace_lock).
    This lock keeps apart what that one cannot see, since these functions may run in bookkeeping
    worker processes (offload): a process that a broken pool is still ending while its call is
    made again in a thread, and a process that a TaskHub which died left to finish its call.
    The kernel releases it when its holder ends. A folder that does not exist has no files to
    guard; where the file system cannot lock a folder, the functions run without the lock."""
    import fcntl

    try:
        descriptor = os.open(work.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    except (FileNotFoundError, NotADirectoryError):
        yield
        return
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX)
        except OSError as error:
            if str(work.parent) not in _UNLOCKABLE:
                _UNLOCKABLE.add(str(work.parent))
                logger.warning("The workspace file lock of %s is unavailable: %s", work.parent, error)
        yield
    finally:
        os.close(descriptor)


def blob_source(blobs) -> Any:
    """What an offloaded function is given as its blob store: the store's root and snapshot
    limits while calls run in bookkeeping worker processes, which make a store of their own
    without a cache, or the store itself (BlobStore.snapshot does the same)."""
    return (str(blobs.root), blobs.max_files, blobs.max_bytes) if offload.configured() else blobs


def blob_store(source) -> Any:
    """The store an offloaded function works with: the one it was given, or one for a root
    (with its limits, or the default ones)."""
    if isinstance(source, str):
        return BlobStore(Path(source))
    if isinstance(source, tuple):
        root, max_files, max_bytes = source
        return BlobStore(Path(root), max_files=max_files, max_bytes=max_bytes)
    return source


def _writable(path: Path) -> None:
    """Let the owner write a workspace file a refresh is about to update. A worker that copies a
    file out of the published Library, whose files are read-only, with `cp` keeps that mode; the
    refresh would then fail on it and refuse every admission of the worker."""
    try:
        mode = path.stat(follow_symlinks=False).st_mode
    except FileNotFoundError:
        return
    if stat.S_ISREG(mode) and not mode & stat.S_IWUSR:
        path.chmod(stat.S_IMODE(mode) | stat.S_IWUSR)


def stored_bytes(blobs, sha):
    """A stored file's verified bytes for a checkout, read outside the store's cache
    (BlobStore.read). Through `get`, writing a whole Library would take the cache's lock twice a
    file and push every other blob out of it. A hash that is malformed or not stored raises what
    `get` raises."""
    try:
        return blobs.read(sha)
    except ValueError:
        if blobs.has(sha):
            raise  # Stored, and its bytes are not its name's: "Blob integrity failure", as from get.
        return blobs.get(sha)


def refresh_files(blobs, root: Path, trusted: str | None, files: list[tuple[str, str | None, str | None]],
                  known: KnownHashes, pending: dict[str, dict], resolved: set[str]) -> list[dict]:
    """The per-file work of a Library refresh, under the workspace's file lock: look at each
    path of `files` (its name, its hash in the worker's base and its hash in the new head),
    write or remove those only the Library changed, and write each conflict's incoming file;
    the conflicts that remain.

    A module-level function of plain values, so that a bookkeeping worker process can run it
    (offload): `blobs` is the store or, there, its root; `trusted` is the folder above `root` that
    TaskHub has verified to be free of links, which that process then trusts as TaskHub does;
    `known` holds what the workspace's last snapshot remembers of these files. A first checkout
    looks at and writes every Library file. A process that ends has the call made again in a thread:
    it starts from the first look, so a file already written is found equal to the head and left."""
    blobs = blob_store(blobs)
    if trusted is not None:
        trust_directories(trusted)
    with workspace_files(root):
        changes = []
        # Preflight all paths before any write. File/directory collisions become
        # explicit conflicts; linked paths remain forbidden. One listing per directory, and a
        # file unchanged since the workspace's last snapshot keeps the hash that snapshot read.
        view = TreeView(root)
        for name, before, incoming in files:
            state, entry = view.state(name)
            target = root / name
            obstructed = state in {"directory", "other", "under_file"}
            local = None
            if state == "file":
                assert entry is not None
                cached = known.get(name)
                if cached is not None and cached[0] == snapshot_identity(entry.stat(follow_symlinks=False)):
                    local = cached[1]
                else:
                    local = blobs.put(target.read_bytes())
            if not obstructed and local == incoming:
                pending.pop(name, None)
                continue
            if name in resolved and before == incoming:
                continue
            if name not in pending and before == incoming:
                continue  # Public bytes did not change; this is private work.
            if not obstructed and name not in pending and local == before:
                changes.append((target, incoming))
                continue
            conflict = pending.get(name, {})
            conflict = {**conflict, "path": name, "base_sha256": conflict.get("base_sha256", before),
                        "local_sha256": local, "public_sha256": incoming,
                        "reason": "path_obstructed" if obstructed else "both_changed"}
            if incoming is not None:
                conflict["public_file"] = ".private/repository-incoming/" + incoming
            else:
                conflict.pop("public_file", None)
            pending[name] = conflict
        made: set[Path] = set()  # Folders made or found in this refresh: one mkdir each, not one a file.
        for target, incoming in changes:
            if incoming is None:
                target.unlink(missing_ok=True)
            else:
                if target.parent not in made:
                    target.parent.mkdir(parents=True, exist_ok=True)
                    made.add(target.parent)
                _writable(target)
                target.write_bytes(stored_bytes(blobs, incoming))
        for conflict in pending.values():
            if conflict.get("public_file"):
                destination = _path(root, conflict["public_file"], private=True)
                destination.parent.mkdir(parents=True, exist_ok=True)
                destination.write_bytes(stored_bytes(blobs, conflict["public_sha256"]))
        return list(pending.values())
