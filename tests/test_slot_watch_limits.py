"""A build slot's directory watch depends on three kernel limits of inotify. When one of them
refuses the watch, the build is verified in full, and the reason names the limit by its sysctl, so
that the operator can raise it; the Lean service counts such builds in its status."""
from __future__ import annotations

import ctypes
import errno
import os
import struct
import sys

import pytest

from formal_geyser import lake_slot
from formal_geyser.lake_slot import Changes, Inventory, SlotAccess, kernel_limit
from tests.test_lean_service import started


def test_a_refused_watch_names_the_sysctl_to_raise():
    assert "fs.inotify.max_user_instances" in kernel_limit(OSError(errno.EMFILE, "inotify_init1"))
    assert "fs.inotify.max_user_instances" in kernel_limit(OSError(errno.ENFILE, "inotify_init1"))
    assert "fs.inotify.max_user_watches" in kernel_limit(OSError(errno.ENOSPC, "inotify_add_watch"))
    assert kernel_limit(OSError(errno.EACCES, "inotify_add_watch")) is None


@pytest.mark.skipif(sys.platform != "linux", reason="The watch is Linux's inotify")
@pytest.mark.parametrize("refused, limit", [("instance", "fs.inotify.max_user_instances"),
                                            ("watch", "fs.inotify.max_user_watches")])
def test_a_watch_that_cannot_start_says_which_limit_refused_it(tmp_path, monkeypatch, refused, limit):
    # The worker sessions of the service's user can hold every inotify instance its limit allows;
    # the bare reason would read "[Errno 24] inotify_init1".
    (tmp_path / ".lake").mkdir()

    class Kernel:
        """A C library whose inotify calls are refused as a kernel at its limit refuses them."""

        def inotify_init1(self, flags):
            if refused == "instance":
                ctypes.set_errno(errno.EMFILE)
                return -1
            return os.open(os.devnull, os.O_RDONLY)

        def inotify_add_watch(self, fd, path, mask):
            ctypes.set_errno(errno.ENOSPC)
            return -1

    monkeypatch.setattr(lake_slot.ctypes, "CDLL", lambda *arguments, **options: Kernel())
    changes = Changes()
    changes.start(tmp_path, Inventory(directories={"", ".lake"}), SlotAccess(tmp_path, confined=True))
    assert changes.fd < 0 and limit in changes.reason


@pytest.mark.skipif(os.name == "nt", reason="A nonblocking pipe stands for the queue")
def test_an_overflowed_queue_says_which_limit_it_passed(tmp_path):
    # A Lake build queues about 37 events a module and the queue is read when the build has
    # ended: past fs.inotify.max_queued_events the kernel queues one overflow event instead.
    reader, writer = os.pipe()
    os.set_blocking(reader, False)
    os.write(writer, struct.pack("iIII", -1, 0x4000, 0, 0))
    os.close(writer)
    changes = Changes()
    changes.fd = reader
    assert changes.drain(tmp_path) is None
    assert changes.fd < 0 and "fs.inotify.max_queued_events" in changes.reason


async def test_the_service_counts_the_builds_it_verified_in_full(proof_case, caplog):
    hub, _, _ = proof_case
    service = await started(hub)
    try:
        assert service.status()["slot_io"] == {"builds": 0, "verified_in_full": 0, "reasons": {}}
        service._note_slot_io(None)  # A check that built in no shared slot.
        service._note_slot_io({"full_inventories": 1, "fallback": None})
        limit = "no inotify instance could be opened (fs.inotify.max_user_instances, or the open files of the service)"
        with caplog.at_level("WARNING"):
            for _ in range(3):
                service._note_slot_io({"full_inventories": 3, "fallback": limit})
            # What follows " at " is a path, different in every build: one reason, not many.
            service._note_slot_io({"full_inventories": 3, "fallback": "directory event 0x40000100 at .lake/build/ir/A"})
            service._note_slot_io({"full_inventories": 3, "fallback": "directory event 0x40000100 at .lake/build/ir/B"})
        report = service.status()["slot_io"]
        assert (report["builds"], report["verified_in_full"]) == (6, 5)
        assert report["reasons"] == {" ".join(limit.split()[:14]): 3, "directory event 0x40000100": 2}
        # Logged when a reason first occurs, not for every build that gives it.
        assert sum("verified in full" in record.getMessage() for record in caplog.records) == 2
    finally:
        await service.close()


def queued(events) -> bytes:
    """A queue of inotify events: (watch, mask, cookie, name)."""
    data = b""
    for watch, mask, cookie, name in events:
        body = name.encode() + b"\0"
        data += struct.pack("iIII", watch, mask, cookie, len(body)) + body
    return data


def drained(tmp_path, events):
    reader, writer = os.pipe()
    os.set_blocking(reader, False)
    os.write(writer, queued(events))
    changes = Changes()
    changes.fd, changes.names = reader, {1: "out"}
    try:
        return changes, changes.drain(tmp_path)  # The queue stays open, as the kernel's does.
    finally:
        os.close(writer)


CREATE, MODIFY, CLOSE_WRITE, FROM, TO, DELETE = 0x100, 0x2, 0x8, 0x40, 0x80, 0x200


@pytest.mark.skipif(os.name == "nt", reason="A nonblocking pipe stands for the queue")
def test_a_file_written_under_a_temporary_name_and_renamed_is_two_changed_names(tmp_path):
    # As Lean writes an .olean.
    (tmp_path / "out").mkdir()
    (tmp_path / "out/A.olean").write_bytes(b"compiled")
    changes, changed = drained(tmp_path, [(1, CREATE, 0, "A.olean.tmp"), (1, MODIFY, 0, "A.olean.tmp"),
                                          (1, CLOSE_WRITE, 0, "A.olean.tmp"), (1, FROM, 7, "A.olean.tmp"),
                                          (1, TO, 7, "A.olean")])
    assert changed == {"out/A.olean.tmp", "out/A.olean"} and changes.fd >= 0
    changes.close()


@pytest.mark.skipif(os.name == "nt", reason="A nonblocking pipe stands for the queue")
def test_two_names_exchanged_are_not_followed(tmp_path):
    # renameat2(RENAME_EXCHANGE) reports A to B and B to A. Read as two renames, a new link A to
    # an old output, written through and exchanged with any B, ends as the single-link creation
    # at A when B is unlinked, and the output's change is never named.
    (tmp_path / "out").mkdir()
    (tmp_path / "out/A").write_bytes(b"what was B")
    changes, changed = drained(tmp_path, [(1, CREATE, 0, "A"), (1, MODIFY, 0, "A"), (1, CLOSE_WRITE, 0, "A"),
                                          (1, FROM, 5, "A"), (1, TO, 5, "B"), (1, FROM, 6, "B"), (1, TO, 6, "A"),
                                          (1, DELETE, 0, "B")])
    assert changed is None and changes.fd < 0 and "moved onto and moved away" in changes.reason


@pytest.mark.parametrize("fails, quiet", [("before a process starts", True), ("in the process runner", False)])
async def test_an_error_before_any_process_started_leaves_the_slots_receipt(tmp_path, fails, quiet):
    # Nothing ran in the slot: its outputs are not to be rebuilt for a failed preparation.
    import asyncio
    from types import SimpleNamespace

    from formal_geyser.lake_slot import bind_slot
    from formal_geyser.lean_service.scheduler import Job
    from formal_geyser.lean_service.service import JobRunner

    class Sandbox:
        def wrap(self, argv, **options):
            if fails == "before a process starts":
                raise ValueError("the stand-in toolchain could not be made")
            return list(argv), dict(options["env"])

    class Processes:
        async def run(self, *arguments, **options):
            raise OSError("the process could not be followed")

    runnable = asyncio.Event()
    runnable.set()
    lake = tmp_path / "objects/lake"
    slot_root = lake / "workspaces/n/0"
    slot_root.mkdir(parents=True)
    job = SimpleNamespace(runnable=runnable, scratch=tmp_path / "scratch", group=None, id="job",
                          sched=Job(id="job", lane="official", owner="w", state="running"),
                          spec=SimpleNamespace(request=SimpleNamespace(blobs=str(tmp_path / "objects/blobs"),
                                                                       kernel_replay=True)),
                          idle_total=lambda now: 0.0)
    service = SimpleNamespace(sandbox=Sandbox(), process_runner=Processes(), permits=None, clock=lambda: 0.0,
                              wake=lambda: None)
    with bind_slot(slot_root, confined=False) as access:
        with pytest.raises((ValueError, OSError)):
            await JobRunner(service, job).run(["lean", "--version"], cwd=slot_root, env={})
        assert access.quiet is quiet and not access.confined
