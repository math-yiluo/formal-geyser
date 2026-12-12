"""Bookkeeping for one locked shared Lake slot. Only the coordinator owns this inventory.

One inventory enumerates source and .lake, compares the projected source bytes and stats
the relevant outputs. The coordinator verifies the old receipt and its external
seal, hashes changed identities, prepares expected output directories, and installs one Linux
watch per directory. Lake gets a separate .lake mount. Subsequent helpers get a read-only
slot. Both must attest from inside the sandbox, and a hard link cannot cross the build mount.

After quiescence, touched names are restatted and touched compiled files hashed. The full
receipt is serialized and sealed before replay. Replay still examines the requested import
closure. Unconfined runners, incomplete attestations, hard links, unexpected directory churn,
ambiguous transient links and lost/overflowed watches require a new inventory and frozen
source byte comparison at each remaining boundary. Multiply linked outputs are rehashed.
"""
from __future__ import annotations

import ctypes
import errno
import os
import stat
import struct
import sys
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path

from .lake_cache import SETUP_SUFFIX
from .registry import RegistryError

LIB = ".lake/build/lib/lean/"
IR = ".lake/build/ir/"
SOURCE = "source/"


@dataclass
class SlotAccess:
    root: Path
    confined: bool = False
    quiet: bool = True
    attested: bool = False
    packages: tuple[Path, ...] = ()


_current: ContextVar[SlotAccess | None] = ContextVar("shared_lake_slot", default=None)


@contextmanager
def bind_slot(root: Path, confined: bool):
    access = SlotAccess(root, confined)
    token = _current.set(access)
    try:
        yield access
    finally:
        _current.reset(token)


def current_slot() -> SlotAccess | None:
    return _current.get()


def file_identity(info: os.stat_result) -> list[int]:
    return [info.st_size, info.st_mtime_ns, info.st_ctime_ns, info.st_dev, info.st_ino]


def compiled(name: str) -> bool:
    return ".olean" in name or name.endswith(".ilean")


class InvalidBuildEntry(RegistryError):
    """A derived tree that cannot be inventoried and must be discarded on recovery."""


def derived(relative: str) -> bool:
    """Whether the path lies in the slot's .lake: all of it is derived, and a build may write
    all of it."""
    return relative == ".lake" or relative.startswith(".lake/")


def invalid_entry(relative: str, message: str) -> RegistryError:
    """What an inventory cannot take. Below .lake it is the build's own doing and the recovery
    removes it (lake_build._prepare_slot): the whole of .lake counts so, since a
    link a build leaves beside .lake/build, or a directory it makes unreadable, would otherwise
    fail that slot's every later job as a finding about the candidate."""
    error = InvalidBuildEntry if derived(relative) else RegistryError
    return error(f"{message}: {relative}")


@dataclass
class Inventory:
    directories: set[str] = field(default_factory=set)
    sources: set[str] = field(default_factory=set)
    differing_sources: set[str] = field(default_factory=set)
    outputs: dict[str, list[int]] = field(default_factory=dict)
    linked_outputs: set[str] = field(default_factory=set)
    build_sources: set[str] = field(default_factory=set)
    setup: set[str] = field(default_factory=set)
    retired_facets: list[str] = field(default_factory=list)
    linked: bool = False

    @classmethod
    def scan(cls, root: Path, desired_sources: dict[str, bytes] | None = None) -> Inventory:
        found = cls()
        retired: dict[str, set[str]] = {}
        pending = [""]
        while pending:
            directory = pending.pop()
            found.directories.add(directory)
            if directory == ".lake" and desired_sources is not None:
                for source in found.sources - desired_sources.keys():
                    parent, _, stem = source[:-5].rpartition("/")
                    for base in (LIB, IR):
                        retired.setdefault((base + parent).rstrip("/"), set()).add(stem)
            stems = retired.get(directory)
            try:
                listing = os.scandir(root / directory)
            except OSError as error:
                if derived(directory):
                    raise InvalidBuildEntry(f"A directory of the slot's build cannot be read: {directory}") from error
                raise
            with listing as children:
                for item in children:
                    relative = f"{directory}/{item.name}" if directory else item.name
                    if not directory and item.name not in ("source", ".lake"):
                        continue
                    if item.is_symlink():
                        raise invalid_entry(relative, "Linked artifact paths are not allowed")
                    if item.is_dir(follow_symlinks=False):
                        pending.append(relative)
                    else:
                        if relative == ".lake/build":
                            raise InvalidBuildEntry("The slot's .lake/build is not a directory")
                        found.observe(relative, item)
                        if desired_sources is not None and relative.startswith(SOURCE) and item.name.endswith(".lean"):
                            name = relative[len(SOURCE):]
                            expected = desired_sources.get(name)
                            if expected is not None:
                                with open(item.path, "rb") as stream:
                                    if stream.read() != expected:
                                        found.differing_sources.add(name)
                        if stems and item.is_file(follow_symlinks=False):
                            stem = item.name
                            while "." in stem:
                                stem = stem.rsplit(".", 1)[0]
                                if stem in stems:
                                    found.retired_facets.append(relative)
                                    break
            if not directory:
                pending.sort(key=lambda path: path == "source")  # Visit source before .lake.
        return found

    def observe(self, relative: str, item: os.DirEntry | os.stat_result | None) -> None:
        """Replace the observation of a single file, or forget a removed name."""
        name = relative.rsplit("/", 1)[-1]
        source = relative.startswith(SOURCE) and name.endswith(".lean")
        output = relative.startswith(LIB) and compiled(name)
        lean = relative.startswith(LIB) and name.endswith(".lean")
        setup = relative.startswith(IR) and name.endswith(SETUP_SUFFIX)
        if not (source or output or lean or setup):
            return
        info = item.stat(follow_symlinks=False) if isinstance(item, os.DirEntry) else item
        if info is not None:
            if not stat.S_ISREG(info.st_mode):
                raise invalid_entry(relative, "Expected a regular slot file")
            self.linked |= info.st_nlink != 1
        if output:
            key = relative[len(LIB):]
            if info is None:
                self.outputs.pop(key, None)
            else:
                self.outputs[key] = file_identity(info)
            if info is not None and info.st_nlink != 1:
                self.linked_outputs.add(key)
            else:
                self.linked_outputs.discard(key)
        if source:
            (self.sources.add if info else self.sources.discard)(relative[len(SOURCE):])
        if lean:
            (self.build_sources.add if info else self.build_sources.discard)(relative)
        if setup:
            (self.setup.add if info else self.setup.discard)(relative)


# linux/inotify.h. CLOSE_WRITE also covers the writable fd of a shared mapping once the
# process tree has exited. MODIFY and ATTRIB cover truncate and timestamp changes by name.
_MODIFY, _ATTRIB, _CLOSE_WRITE = 0x2, 0x4, 0x8
_FROM, _TO, _CREATE, _DELETE = 0x40, 0x80, 0x100, 0x200
_OVERFLOW = 0x4000
_LOST = 0x400 | 0x800 | 0x2000 | _OVERFLOW | 0x8000  # self delete/move, unmount, overflow, ignored
_ISDIR, _ONLYDIR, _DONT_FOLLOW = 0x40000000, 0x01000000, 0x02000000
_MASK = _MODIFY | _ATTRIB | _CLOSE_WRITE | _FROM | _TO | _CREATE | _DELETE | 0x400 | 0x800
_EVENT = struct.Struct("iIII")


def kernel_limit(error: OSError) -> str | None:
    """The limit that refused a watch, by the name of its sysctl, so that the fallback's reason
    tells the operator what to raise. The Lean service opens one inotify instance for each build
    slot in use, under the user that also runs every worker session, and
    those sessions can hold every instance that the default limit allows."""
    if error.errno in (errno.EMFILE, errno.ENFILE):
        return "no inotify instance could be opened (fs.inotify.max_user_instances, or the open files of the service)"
    if error.errno == errno.ENOSPC:
        return "no inotify watch is left for this user (fs.inotify.max_user_watches)"
    return None


class Changes:
    """A nonblocking inotify queue, drained at quiescent boundaries in its owning process.

    The kernel queues at most fs.inotify.max_queued_events events for an instance, and the queue
    is read only when the build has ended: a Lake build queues about 37 events for each module it
    compiles (Lake 4.35.0), so the default of 16,384 overflows after about 440
    modules and that build is verified in full (`reason` says so)."""

    def __init__(self):
        self.fd = -1
        self.names: dict[int, str] = {}
        self.reason = ""

    def close(self):
        if self.fd >= 0:
            os.close(self.fd)
            self.fd = -1

    def disable(self, reason: str):
        self.close()
        self.reason = reason

    def start(self, root: Path, inventory: Inventory, access: SlotAccess):
        if not access.confined:
            self.disable("the runner is not confined")
            return
        if sys.platform != "linux":
            self.disable("no directory watch on this platform")
            return
        if inventory.linked:
            self.disable("the slot holds files with more than one link")
            return
        libc = ctypes.CDLL(None, use_errno=True)
        try:
            self.fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
            if self.fd < 0:
                raise OSError(ctypes.get_errno(), "inotify_init1")
            device = (root / ".lake").stat().st_dev
            for relative in inventory.directories:
                directory = root / relative
                if directory.stat(follow_symlinks=False).st_dev != device:
                    self.disable("the slot spans multiple filesystems")
                    return
                wd = libc.inotify_add_watch(self.fd, os.fsencode(directory), _MASK | _ONLYDIR | _DONT_FOLLOW)
                if wd < 0 or wd in self.names:
                    raise OSError(ctypes.get_errno(), "incomplete or aliased directory watches")
                self.names[wd] = relative
        except OSError as error:
            self.disable(kernel_limit(error) or str(error))
        except AttributeError as error:
            self.disable(str(error))

    def drain(self, root: Path) -> set[str] | None:
        """Changed names, or None if directory events cannot account for every possible write.

        A new hard link could be used to write an old output under another name. Follow each
        creation through renames. A surviving single-link file has no other name. If a creation
        disappears, is overwritten, or still has siblings, recheck the original inventory.
        The two halves of a rename may arrive in different reads of the same queue.
        """
        if self.fd < 0:
            return None
        changed: set[str] = set()
        created: set[str] = set()
        arrived: set[str] = set()
        moves: dict[int, bool] = {}
        try:
            while True:
                try:
                    data = os.read(self.fd, 65536)
                except BlockingIOError:
                    break
                if not data:
                    raise ValueError("incomplete inotify queue")
                offset = 0
                while offset < len(data):
                    wd, mask, cookie, size = _EVENT.unpack_from(data, offset)
                    offset += _EVENT.size
                    if size > len(data) - offset:
                        raise ValueError("truncated inotify event")
                    name = os.fsdecode(data[offset:offset + size].rstrip(b"\0"))
                    offset += size
                    if mask & _OVERFLOW:
                        raise ValueError("the inotify queue overflowed (fs.inotify.max_queued_events)")
                    if mask & _LOST or wd not in self.names or not name or mask & _ISDIR:
                        raise ValueError(f"directory event {mask:#x} at {self.names.get(wd, '?')}/{name}")
                    parent = self.names[wd]
                    path = f"{parent}/{name}" if parent else name
                    changed.add(path)
                    if mask & _FROM:
                        if path in arrived:
                            # renameat2(RENAME_EXCHANGE) reports two renames, and the second
                            # reads as the new file moving back while it stays where the first
                            # put it: link an output to A, write through A, exchange A with any
                            # B, unlink B, and A is taken for the single-link creation. A name
                            # that is moved away after something was moved onto it is not followed.
                            raise ValueError("a name was moved onto and moved away again")
                        moves[cookie] = path in created
                        created.discard(path)
                    elif mask & _TO:
                        if cookie not in moves or path in created:
                            raise ValueError("unobserved rename or overwritten new link")
                        arrived.add(path)
                        if moves.pop(cookie):
                            created.add(path)
                    elif mask & _CREATE:
                        created.add(path)
                    elif mask & _DELETE and path in created:
                        raise ValueError("a temporary link disappeared")
            if moves or any((root / name).lstat().st_nlink != 1 for name in created):
                raise ValueError("unresolved rename or hard link")
        except (OSError, ValueError, struct.error) as error:
            self.disable(str(error))
            return None
        return changed
