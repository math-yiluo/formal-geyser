"""Tree manifests stored as their difference from a recent one.

A snapshot's manifest is the blob `{"files":[{"path","sha256"},...]}`, one entry for every file of the
directory. Every snapshot of a workspace that holds the Library lists the whole Library, so
these manifests come to be most of what the store holds, while two manifests made within the hour
differ in a few entries.

A packed manifest is the file `<sha256>.tree` beside where the blob would be. It holds either the
blob's bytes compressed, or the entries in which the manifest differs from a base, another manifest
stored whole. The blob's name stays the SHA-256 of its bytes: a read rebuilds the bytes and checks
them against the name, as every read of a blob does, so a difference that no longer fits its base is
an integrity failure and never a wrong manifest. Only a blob of at least PACK_FROM_BYTES that begins
as a manifest is packed; a blob that is not exactly a canonical manifest is stored compressed whole.

The store packs the manifests it writes while the file `pack-trees` stands in its root (BlobStore
reads both forms whether it stands or not), and keeps the names of its most recent bases in
`tree-bases`. `BlobStore.pack_stored` and `BlobStore.unpack_stored` change what is already stored,
one way and the other (`taskctl store`).

A difference is written only on a manifest that is packed whole at that moment, and a packed file is
never replaced by another one, so no two manifests come to rest on each other. A base leaves its
packed form only through `unpack_stored`, which stores the plain file first and unpacks the
differences before the bases. A read takes a base in the form it has now (plain, packed whole, or,
after an interrupted unpacking and a new packing, a difference itself, followed CHAIN deep at most).
Nothing in the store removes a blob; whoever removes manifests by hand must keep those that packed
differences name as their base (the `base` of a packed file's header).

A process whose code is older than this module reads no packed manifest: to it the blob is missing.
So the switch is set, and `pack_stored` run, only when every process that reads the store runs code
with this module: the service, its bookkeeping processes and the Lean service. Before a return to
older code, turn the switch off and run `unpack_stored`.
"""
from __future__ import annotations

import json
import os
import sys
import threading
import zlib
from bisect import bisect_left
from collections import OrderedDict
from dataclasses import dataclass
from json.encoder import encode_basestring
from pathlib import Path
from typing import Any

SUFFIX = ".tree"
SWITCH = "pack-trees"
BASES = "tree-bases"
STORED_BASES = "tree-bases-stored"
# Held by the one conversion of stored manifests that runs (pack_stored, unpack_stored).
LOCK = "tree-convert.lock"
# How deep a read follows a base that is itself stored as a difference by now.
CHAIN = 8
MAGIC = b"FGTREE1\n"
PREFIX = b'{"files":['
# Smaller manifests stay as they are: blobs under this size are a small part of a store.
PACK_FROM_BYTES = 256 * 1024
# A manifest that differs from every kept base in more entries than this is stored whole and becomes
# the newest base. An entry of a difference takes about 50 bytes and a whole manifest of a large Library megabytes, so a new
# base pays for itself once a few hundred later manifests lie nearer to it than to the old ones.
DIFFERENCE_ENTRIES = 512
# The most recent bases a new manifest is compared with. Workspaces rest on different heads of the
# Library and are of different kinds, with file counts an order of magnitude apart: with one base
# each kind's manifests would take the base from the others'.
BASES_KEPT = 8
# A base this near is taken without a look at the bases after it.
NEAR_ENTRIES = 64
# Bases kept parsed in a process, most recently used last: about 6 MB each, their paths shared.
# As many as the recent bases, so that a writer compares a manifest with all of them from memory.
TREES_KEPT = 8
_DIGEST = 32


def packable(body: bytes) -> bool:
    """Whether the store may keep this blob packed, now or after a conversion."""
    return len(body) >= PACK_FROM_BYTES and body.startswith(PREFIX)


class PackedError(ValueError):
    """A packed manifest that cannot be read: a damaged file or a base that is gone or changed."""


@dataclass(frozen=True)
class Tree:
    """A manifest's entries in the order of their paths: the paths and, 32 bytes a file, their hashes."""
    paths: tuple[str, ...]
    digests: bytes


def tree_of(body: bytes, *, intern: bool = False) -> Tree | None:
    """The entries of a blob shaped as a manifest with its paths in strictly rising order; None for
    any other blob. `encode` gives the same bytes back only for a canonical manifest (`exact`)."""
    if not body.startswith(PREFIX):
        return None
    try:
        value = json.loads(body)
    except (ValueError, RecursionError):
        return None
    files = value.get("files") if isinstance(value, dict) and len(value) == 1 else None
    if not isinstance(files, list):
        return None
    paths: list[str] = []
    hashes: list[str] = []
    for item in files:
        if not isinstance(item, dict) or len(item) != 2:
            return None
        path, sha = item.get("path"), item.get("sha256")
        if not isinstance(path, str) or not isinstance(sha, str) or len(sha) != 2 * _DIGEST:
            return None
        paths.append(sys.intern(path) if intern else path)
        hashes.append(sha)
    try:
        digests = bytes.fromhex("".join(hashes))
    except ValueError:
        return None
    if len(digests) != _DIGEST * len(paths) or any(a >= b for a, b in zip(paths, paths[1:])):
        return None
    return Tree(tuple(paths), digests)


def encode(tree: Tree) -> bytes:
    """The canonical manifest of the entries (storage.canonical of `{"files": [...]}`)."""
    hashes = tree.digests.hex()
    return ('{"files":[' + ",".join(
        '{"path":' + encode_basestring(path) + ',"sha256":"' + hashes[start:start + 2 * _DIGEST] + '"}'
        for path, start in zip(tree.paths, range(0, len(hashes), 2 * _DIGEST))) + "]}").encode("utf-8")


def exact(tree: Tree, body: bytes) -> bool:
    """Whether the blob is the canonical manifest of its entries, so that they stand for it."""
    try:
        return encode(tree) == body
    except UnicodeError:
        return False


def difference(base: Tree, tree: Tree, limit: int) -> tuple[list[str], list[int]] | None:
    """How `tree` differs from `base`: the paths only the base has, and the positions in `tree` of
    the entries the base lacks or has with another hash. None when more than `limit` entries differ."""
    base_paths, base_digests, paths, digests = base.paths, base.digests, tree.paths, tree.digests
    removed: list[str] = []
    changed: list[int] = []
    if base_paths == paths:  # The same files, some with new content: compared a block at a time.
        step = 512
        for start in range(0, len(paths), step):
            if base_digests[_DIGEST * start:_DIGEST * (start + step)] != digests[_DIGEST * start:_DIGEST * (start + step)]:
                changed.extend(index for index in range(start, min(start + step, len(paths)))
                               if base_digests[_DIGEST * index:_DIGEST * index + _DIGEST]
                               != digests[_DIGEST * index:_DIGEST * index + _DIGEST])
                if len(changed) > limit:
                    return None
        return removed, changed
    i = j = 0
    count, total = len(base_paths), len(paths)
    while i < count and j < total:
        ours, theirs = base_paths[i], paths[j]
        if ours == theirs:
            i += 1
            j += 1
            if base_digests[_DIGEST * (i - 1):_DIGEST * i] == digests[_DIGEST * (j - 1):_DIGEST * j]:
                continue
            changed.append(j - 1)
        elif ours < theirs:
            removed.append(ours)
            i += 1
        else:
            changed.append(j)
            j += 1
        if len(removed) + len(changed) > limit:
            return None
    removed.extend(base_paths[i:])
    changed.extend(range(j, total))
    return (removed, changed) if len(removed) + len(changed) <= limit else None


def apply(base: Tree, removed: list[str], entries: list[tuple[str, bytes]]) -> Tree:
    """The base without the removed paths and with the entries set. A difference that names a path
    its base lacks gives entries that are not the manifest's, which the read's hash check refuses."""
    base_paths, base_digests = base.paths, base.digests
    count = len(base_paths)
    # (position in the base, 0 to insert before it or 1 to replace it, the path, its hash)
    steps: list[tuple[int, int, str, bytes | None]] = []
    for path in removed:
        position = bisect_left(base_paths, path)
        if position == count or base_paths[position] != path:
            raise PackedError("A packed manifest removes a path its base does not have")
        steps.append((position, 1, path, None))
    for path, digest in entries:
        position = bisect_left(base_paths, path)
        steps.append((position, int(position < count and base_paths[position] == path), path, digest))
    steps.sort(key=lambda step: step[:3])
    paths: list[str] = []
    pieces: list[bytes] = []
    at = 0
    for position, replaces, path, value in steps:
        paths.extend(base_paths[at:position])
        pieces.append(base_digests[_DIGEST * at:_DIGEST * position])
        at = max(at, position + replaces)
        if value is not None:
            paths.append(path)
            pieces.append(value)
    paths.extend(base_paths[at:])
    pieces.append(base_digests[_DIGEST * at:])
    return Tree(tuple(paths), b"".join(pieces))


def pack_whole(body: bytes, files: int) -> bytes:
    """The packed file of a blob stored whole; `files` is its number of entries, -1 when it is not
    a manifest."""
    return _packed({"base": None, "bytes": len(body), "files": files}, body)


def pack_difference(body_bytes: int, base: str, tree: Tree, removed: list[str], changed: list[int]) -> bytes:
    """The packed file of a manifest of `body_bytes` bytes as its difference from the base."""
    hashes = tree.digests.hex()
    entries = [[tree.paths[index], hashes[2 * _DIGEST * index:2 * _DIGEST * (index + 1)]] for index in changed]
    payload = json.dumps({"remove": removed, "set": entries}, separators=(",", ":"), ensure_ascii=False)
    return _packed({"base": base, "bytes": body_bytes, "files": len(tree.paths)}, payload.encode("utf-8"))


def _packed(header: dict[str, Any], payload: bytes) -> bytes:
    line = json.dumps(header, sort_keys=True, separators=(",", ":")).encode("ascii")
    return MAGIC + line + b"\n" + zlib.compress(payload, 6)


def header(path: Path) -> dict[str, Any]:
    """A packed file's header: its base (None when it is stored whole), the blob's bytes and files."""
    with open(path, "rb") as stream:
        return _header(stream.read(len(MAGIC) + 512))[0]


def _header(data: bytes) -> tuple[dict[str, Any], int]:
    end = data.find(b"\n", len(MAGIC))
    if not data.startswith(MAGIC) or end < 0:
        raise PackedError("Not a packed manifest")
    try:
        value = json.loads(data[len(MAGIC):end])
    except ValueError as error:
        raise PackedError("Not a packed manifest") from error
    base = value.get("base") if isinstance(value, dict) else 0
    if (not isinstance(value, dict) or not isinstance(value.get("bytes"), int) or value["bytes"] < 0
            or not (base is None or isinstance(base, str) and len(base) == 2 * _DIGEST)):
        raise PackedError("Not a packed manifest")
    return value, end + 1


def unpack(data: bytes) -> tuple[dict[str, Any], bytes]:
    """A packed file's header and what it holds: the blob's bytes, or the difference as JSON."""
    value, start = _header(data)
    try:
        return value, zlib.decompress(data[start:])
    except zlib.error as error:
        raise PackedError("A packed manifest is damaged") from error


def difference_of(payload: bytes) -> tuple[list[str], list[tuple[str, bytes]]]:
    """The removed paths and the set entries a difference holds."""
    try:
        value = json.loads(payload)
        removed, entries = value["remove"], [(path, bytes.fromhex(sha)) for path, sha in value["set"]]
    except (ValueError, KeyError, TypeError) as error:
        raise PackedError("A packed manifest is damaged") from error
    if (not isinstance(removed, list) or not all(isinstance(path, str) for path in removed)
            or not all(isinstance(path, str) and len(digest) == _DIGEST for path, digest in entries)):
        raise PackedError("A packed manifest is damaged")
    return removed, entries


class Trees:
    """Parsed bases a process keeps, by store and name, the least recently used going first."""

    def __init__(self, kept: int = TREES_KEPT):
        self.kept = kept
        self._lock = threading.Lock()
        self._trees: OrderedDict[tuple[str, str], Tree] = OrderedDict()

    def get(self, root: str, sha: str) -> Tree | None:
        with self._lock:
            tree = self._trees.get((root, sha))
            if tree is not None:
                self._trees.move_to_end((root, sha))
            return tree

    def keep(self, root: str, sha: str, tree: Tree) -> None:
        with self._lock:
            self._trees[(root, sha)] = tree
            self._trees.move_to_end((root, sha))
            while len(self._trees) > self.kept:
                self._trees.popitem(last=False)

    def clear(self) -> None:
        with self._lock:
            self._trees.clear()


TREES = Trees()


def packed_path(root: Path, sha: str) -> Path:
    return root / sha[:2] / (sha + SUFFIX)


def packing(root: Path) -> bool:
    """Whether the store at `root` packs the manifests it writes."""
    return os.path.exists(root / SWITCH)


def set_packing(root: Path, on: bool) -> None:
    switch = root / SWITCH
    if on:
        root.mkdir(parents=True, exist_ok=True)
        switch.touch()
    else:
        switch.unlink(missing_ok=True)


def bases(root: Path, name: str = BASES) -> list[str]:
    """The store's most recent bases, the newest first; with STORED_BASES, those of the conversion
    of what was stored before."""
    try:
        text = (root / name).read_text(encoding="ascii")
    except (OSError, UnicodeError):
        return []
    return [name for name in text.split() if len(name) == 2 * _DIGEST][:BASES_KEPT]
