"""A checkout's refresh and a rested copy's restore give the same files, reports and refusals in
a bookkeeping worker process as in a thread, and never run beside another process's change to
the same workspace. Exact synthetic bytes; no models or Lean."""
from __future__ import annotations

import asyncio
import fcntl
import json
import multiprocessing
import os
import signal
import stat
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from formal_geyser import offload
from formal_geyser.coordination import library_checkout, library_rest, pools, storage
from formal_geyser.coordination.content import ContentError
from formal_geyser.coordination.integration import LIBRARY_FILES
from formal_geyser.coordination.library_checkout import workspace_files
from formal_geyser.coordination.library_rest import (
    at_rest,
    read_record,
    record_path,
    rest_files,
    rest_workspace,
    restore_workspace,
)
from formal_geyser.coordination.storage import BlobStore, KnownHashes
from tests.coordination.test_publication_repairs import FixtureRepository, seed_files

BASE = {"Library/A.lean": b"def a := 1\n", "Library/A.md": b"One.\n", "Library/Deep/B.md": b"Two.\n",
        "Library/Deep/C.md": b"Three.\n", "Library/Old.md": b"Old.\n", "notes/n.md": b"A note.\n",
        "notes/plan.md": b"A plan.\n", "page.md": b"A page.\n", "copied.md": b"Copied.\n", "kept.md": b"Kept.\n"}
HEAD = {**BASE, "Library/A.md": b"One, explained.\n", "Library/Deep/B.md": b"Two, revised.\n",
        "Library/New/D.md": b"Four.\n", "notes/n.md": b"A revised note.\n", "notes/plan.md": b"A new plan.\n",
        "page.md": b"A new page.\n", "copied.md": b"Copied again.\n", "Library/Deep/C.md": b"Three, revised.\n"}
del HEAD["Library/Old.md"]
LATER = {**HEAD, "Library/A.lean": b"def a := 2\n", "Library/Deep/B.md": b"Two, revised twice.\n"}


@pytest.fixture
def processes():
    offload.configure(2)
    yield
    offload.shutdown()


def only_in_a_worker_process(monkeypatch):
    """This process's own loop would fail: only a worker process can do the work."""
    monkeypatch.setattr(library_checkout, "TreeView", lambda root: pytest.fail("refreshed in this process"))
    monkeypatch.setattr(library_rest, "restorable", lambda blobs, record: pytest.fail("restored in this process"))
    monkeypatch.setattr(library_rest, "atomic_json", lambda path, value: pytest.fail("rested in this process"))


def tree(root: Path) -> dict[str, tuple[bytes, int]]:
    """Every file under `root` with its bytes and permission bits."""
    return {path.relative_to(root).as_posix(): (path.read_bytes(), stat.S_IMODE(path.lstat().st_mode))
            for path in sorted(root.rglob("*")) if path.is_file() and not path.is_symlink()}


def folders(root: Path) -> list[str]:
    return sorted(path.relative_to(root).as_posix() for path in root.rglob("*") if path.is_dir())


def scenario(root: Path, monkeypatch) -> list:
    """A first checkout, a publication met by the worker's own changes, the worker's resolution
    and a second publication; every report and the workspace after each step."""
    monkeypatch.setattr(storage, "SNAPSHOT_SETTLED_NANOSECONDS", 0)
    LIBRARY_FILES.clear()
    store = FixtureRepository(root)
    seen: list = []
    try:
        store.snapshots[store.head] = store.snapshot(BASE)
        work = store.workspace("worker")
        seen.append(seed_files(store, store.connection, "worker"))
        seen.append((tree(work), folders(work)))
        store.blobs.snapshot(work.resolve())  # A turn's end: the unchanged files' hashes are remembered.
        time.sleep(0.05)
        (work / "Library/A.md").write_bytes(b"The worker's own explanation.\n")  # Both changed.
        (work / "kept.md").write_bytes(b"A private edit of a file the Library left alone.\n")
        (work / "Library/Deep/C.md").unlink()  # Removed here, changed there.
        (work / "notes/plan.md").unlink()
        (work / "notes/n.md").unlink()
        (work / "notes").rmdir()
        (work / "notes").write_bytes(b"A file where the Library has a folder.\n")
        (work / "page.md").unlink()
        (work / "page.md").mkdir()
        (work / "copied.md").chmod(stat.S_IREAD)
        (work / ".private/notes.md").write_bytes(b"Private notes.\n")
        store.head = "2" * 40
        store.snapshots[store.head] = store.snapshot(HEAD)
        report = seed_files(store, store.connection, "worker")
        seen.append(report)
        seen.append((tree(work), folders(work)))
        seen.append(seed_files(store, store.connection, "worker"))  # Nothing new: the conflicts stay.
        (work / "Library/A.md").write_bytes(b"Merged by the worker.\n")
        report["resolved_paths"] = ["Library/A.md", "Library/Deep/C.md"]
        (work / ".private/repository-refresh.json").write_text(json.dumps(report), encoding="utf-8")
        seen.append(seed_files(store, store.connection, "worker"))
        seen.append((tree(work), folders(work)))
        store.head = "3" * 40
        store.snapshots[store.head] = store.snapshot(LATER)
        seen.append(seed_files(store, store.connection, "worker"))
        seen.append((tree(work), folders(work)))
        seen.append(seed_files(store, store.connection, "another"))  # A first checkout of the newest head.
        seen.append((tree(store.workspace("another")), folders(store.workspace("another"))))
    finally:
        store.connection.close()
    return seen


def test_a_refresh_is_the_same_in_a_worker_process_as_in_a_thread(tmp_path, monkeypatch):
    in_threads = scenario(tmp_path / "threads", monkeypatch)
    offload.configure(2)
    try:
        only_in_a_worker_process(monkeypatch)
        in_processes = scenario(tmp_path / "processes", monkeypatch)
    finally:
        offload.shutdown()
    assert in_processes == in_threads
    # The scenario did meet each kind of path.
    conflicts = {item["path"]: item["reason"] for item in in_threads[2]["conflicts"]}
    assert conflicts == {"Library/A.md": "both_changed", "Library/Deep/C.md": "both_changed",
                         "notes/n.md": "path_obstructed", "notes/plan.md": "path_obstructed",
                         "page.md": "path_obstructed"}
    files = in_threads[3][0]
    assert files["Library/Deep/B.md"][0] == HEAD["Library/Deep/B.md"] and "Library/Old.md" not in files
    assert files["copied.md"] == (HEAD["copied.md"], stat.S_IREAD | stat.S_IWUSR)
    assert files["kept.md"][0].startswith(b"A private edit") and files[".private/notes.md"][0] == b"Private notes.\n"
    assert {item["path"] for item in in_threads[5]["conflicts"]} == {"notes/n.md", "notes/plan.md", "page.md"}
    assert {name: body for name, (body, _) in in_threads[-1][0].items() if not name.startswith(".private/")} == LATER


@pytest.mark.parametrize("workers", [0, 2])
def test_a_refresh_refuses_and_fails_the_same_way_in_a_worker_process(tmp_path, monkeypatch, workers):
    offload.configure(workers)
    try:
        if workers:
            only_in_a_worker_process(monkeypatch)
        store = FixtureRepository(tmp_path)
        store.snapshots[store.head] = store.snapshot({"Lib/a.md": b"base", "Lib/b.md": b"base"})
        seed_files(store, store.connection, "worker")
        root = store.workspace("worker")
        store.head = "2" * 40
        store.snapshots[store.head] = store.snapshot({"Lib/a.md": b"new", "Lib/b.md": b"new"})
        (root / "lib").mkdir()  # Differs from Lib only in case.
        with pytest.raises(ContentError) as refused:
            seed_files(store, store.connection, "worker")
        assert type(refused.value) is ContentError and str(refused.value) == "Portable names forbid case aliases"
        (root / "lib").rmdir()
        (root / "Lib/a.md").unlink()
        (root / "Lib/a.md").symlink_to(root / ".private")
        with pytest.raises(ContentError) as refused:
            seed_files(store, store.connection, "worker")
        assert str(refused.value) == f"Linked native content paths are forbidden: {root.resolve() / 'Lib' / 'a.md'}"
        (root / "Lib/a.md").unlink()
        (root / "Lib/a.md").write_bytes(b"base")
        assert (root / "Lib/b.md").read_bytes() == b"base"  # Refused before any write.
        new = store.blobs.put(b"new")
        (store.blobs.root / new[:2] / new).unlink()
        with pytest.raises(FileNotFoundError) as missing:
            seed_files(store, store.connection, "worker")
        assert str(missing.value.filename) == str(store.blobs.root / new[:2] / new)
        store.connection.close()
    finally:
        offload.shutdown()


def test_a_worker_process_trusts_the_folder_taskhub_verified(tmp_path, processes):
    """TaskHub checks a project root and the folders above it for links once, then trusts them;
    a worker process is told which folder that is."""
    (tmp_path / "real").mkdir()
    (tmp_path / "link").symlink_to(tmp_path / "real")
    project = tmp_path / "link" / "project"  # A link above the project root, as TaskHub accepted it.
    work = project / "workers" / "w1" / "work"
    work.mkdir(parents=True)
    blobs = BlobStore(tmp_path / "blobs")
    files = [(name, None, blobs.put(body)) for name, body in sorted(BASE.items())]
    arguments = (files, KnownHashes({}), {}, set())
    with pytest.raises(ContentError, match="Linked native content paths are forbidden"):
        offload.run(library_checkout.refresh_files, str(blobs.root), work, None, *arguments)
    assert not list(work.iterdir())
    assert offload.run(library_checkout.refresh_files, str(blobs.root), work, str(project), *arguments) == []
    assert {name: body for name, (body, _) in tree(work).items()} == BASE
    assert not storage.trusted_directory(project)  # This process was told nothing.


def test_a_refresh_names_the_trusted_folder_above_its_workspace(tmp_path, monkeypatch):
    store = FixtureRepository(tmp_path)
    store.snapshots[store.head] = store.snapshot(BASE)
    calls = []
    run = offload.run
    monkeypatch.setattr(offload, "run", lambda function, *args: (calls.append((function, args)), run(function, *args))[1])
    # Whatever this process trusts above the test's own folder (other tests' project roots share
    # its ancestors), it does not trust the folder itself yet.
    above = next((str(folder) for folder in tmp_path.resolve().parents if storage.trusted_directory(folder)), None)
    assert not storage.trusted_directory(tmp_path)
    seed_files(store, store.connection, "first")
    storage.trust_directories(tmp_path)
    seed_files(store, store.connection, "second")
    refreshes = [args for function, args in calls if function is library_checkout.refresh_files]
    assert [args[2] for args in refreshes] == [above, str(tmp_path)]  # The nearest trusted folder each time.
    assert refreshes[1][0] is store.blobs and refreshes[1][1] == (tmp_path / "second").resolve()
    assert [name for name, before, _ in refreshes[1][3]] == sorted(BASE) and refreshes[1][3][0][1] is None
    store.connection.close()


def rested(tmp_path, files=BASE, own=None):
    blobs = BlobStore(tmp_path / "blobs")
    work = tmp_path / "workers" / "w1" / "work"
    for path, body in {**files, **(own or {})}.items():
        (work / path).parent.mkdir(parents=True, exist_ok=True)
        (work / path).write_bytes(body)
    base = blobs.put_json({"files": [{"path": path, "sha256": blobs.put(body)} for path, body in sorted(files.items())]})
    before = tree(work)
    assert rest_workspace(blobs, work.resolve(), "1" * 40, base, [], 7)[0] == len(files)
    return blobs, work.resolve(), before


def test_a_rested_copy_is_restored_the_same_in_a_worker_process(tmp_path, monkeypatch):
    own = {"own/new.lean": b"new", ".private/notes/journal.md": b"notes"}
    blobs, work, before = rested(tmp_path / "threads", own=own)
    assert restore_workspace(blobs, work) == len(BASE) and not at_rest(work)
    in_threads = (tree(work), folders(work))
    assert in_threads[0] == before
    blobs, work, before = rested(tmp_path / "processes", own=own)
    offload.configure(2)
    try:
        only_in_a_worker_process(monkeypatch)
        assert restore_workspace(blobs, work) == len(BASE) and not at_rest(work)
        assert (tree(work), folders(work)) == in_threads
        assert restore_workspace(blobs, work) is None  # Not at rest: answered here, without a process.
    finally:
        offload.shutdown()


@pytest.mark.parametrize("workers", [0, 2])
def test_a_restore_fails_the_same_way_in_a_worker_process(tmp_path, monkeypatch, workers):
    blobs, work, _ = rested(tmp_path)
    offload.configure(workers)
    try:
        if workers:
            only_in_a_worker_process(monkeypatch)
        lost = blobs.put(BASE["Library/Deep/B.md"])
        (blobs.root / lost[:2] / lost).unlink()
        with pytest.raises(ValueError) as missing:
            restore_workspace(blobs, work)
        assert type(missing.value) is ValueError and str(missing.value) == "Missing or invalid content hash"
        assert at_rest(work) and (work / "Library/A.md").read_bytes() == BASE["Library/A.md"]  # Written before it.
        blobs.put(BASE["Library/Deep/B.md"])
        outside = tmp_path / "outside"
        outside.mkdir()
        (work / "notes").symlink_to(outside, target_is_directory=True)
        with pytest.raises(ValueError) as escaped:
            restore_workspace(blobs, work)
        assert str(escaped.value) == "A restored path escapes the workspace" and not list(outside.iterdir())
        (work / "notes").unlink()
        library_rest.record_path(work).write_text("{}", encoding="utf-8")
        with pytest.raises(ValueError, match="Unreadable Library rest record"):
            restore_workspace(blobs, work)
    finally:
        offload.shutdown()


def end_new_children(others: set, ended: list) -> None:
    """End the bookkeeping worker processes started since `others` were listed."""
    for child in multiprocessing.active_children():
        if child.pid is not None and child.pid not in others:
            try:
                os.kill(child.pid, signal.SIGKILL)
                ended.append(child.pid)
            except ProcessLookupError:
                pass


def test_a_restore_made_again_after_its_process_ended_finishes_the_same_tree(tmp_path, monkeypatch):
    files = {f"Library/M{index:04}.md": b"module %d\n" % index for index in range(3000)}
    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", lambda descriptor: None)  # Three thousand blobs, stored quickly.
        blobs, work, before = rested(tmp_path, files)
    others = {child.pid for child in multiprocessing.active_children()}
    offload.configure(1)
    try:
        ended = []

        def end_the_process():
            # Once the restore has written some files, end the process that is writing them.
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline and not (work / "Library/M0100.md").exists():
                time.sleep(0.001)
            end_new_children(others, ended)
        killer = threading.Thread(target=end_the_process)
        killer.start()
        written = restore_workspace(blobs, work)  # The call is made again in this thread.
        killer.join()
        assert ended and written is not None and written <= len(files)
        assert tree(work) == before and not at_rest(work)
        assert not list(work.rglob(library_rest.RESTORING))
        offload.run(os.getpid)
        assert offload.run(os.getpid) != os.getpid()  # Later calls use a new pool.
    finally:
        offload.shutdown()


def test_a_refresh_made_again_after_some_files_were_written_ends_the_same(tmp_path, monkeypatch):
    """What a call made again after its process ended finds: some of the head's files in place."""
    plain = FixtureRepository(tmp_path / "plain")
    partly = FixtureRepository(tmp_path / "partly")
    reports = []
    for store in (plain, partly):
        store.snapshots[store.head] = store.snapshot(BASE)
        seed_files(store, store.connection, "worker")
        store.head = "2" * 40
        store.snapshots[store.head] = store.snapshot(HEAD)
        if store is partly:  # As far as an ended process got: three of the changes.
            work = store.workspace("worker")
            (work / "Library/A.md").write_bytes(HEAD["Library/A.md"])
            (work / "Library/New").mkdir()
            (work / "Library/New/D.md").write_bytes(HEAD["Library/New/D.md"])
            (work / "Library/Old.md").unlink()
        reports.append(seed_files(store, store.connection, "worker"))
        store.connection.close()
    assert reports[0] == reports[1] and reports[0]["conflicts"] == []
    assert tree(plain.workspace("worker")) == tree(partly.workspace("worker"))


def holder(folder: Path) -> subprocess.Popen:
    """Another process that holds the file lock of `folder`'s workspace until its input closes."""
    program = ("import fcntl, os, sys\n"
               "descriptor = os.open(sys.argv[1], os.O_RDONLY | os.O_DIRECTORY)\n"
               "fcntl.flock(descriptor, fcntl.LOCK_EX)\n"
               "print('held', flush=True)\n"
               "sys.stdin.read()\n")
    process = subprocess.Popen([sys.executable, "-c", program, str(folder)], stdin=subprocess.PIPE,
                               stdout=subprocess.PIPE, text=True)
    assert process.stdout is not None and process.stdout.readline().strip() == "held"
    return process


@pytest.mark.parametrize("workers", [0, 2])
def test_a_restore_and_a_refresh_wait_for_another_process_changing_the_workspace(tmp_path, monkeypatch, workers):
    blobs, work, before = rested(tmp_path)
    store = FixtureRepository(tmp_path / "project")
    store.snapshots[store.head] = store.snapshot(BASE)
    offload.configure(workers)
    other = holder(work.parent)
    second = holder(store.workspace("worker").resolve().parent)
    try:
        results: dict = {}
        restoring = threading.Thread(target=lambda: results.update(restored=restore_workspace(blobs, work)))
        refreshing = threading.Thread(
            target=lambda: results.update(report=store._refresh_repository_files("worker", None, store.head)))
        restoring.start()
        refreshing.start()
        time.sleep(0.5)
        assert restoring.is_alive() and refreshing.is_alive() and at_rest(work)
        assert not (work / "Library/A.md").exists() and not (store.workspace("worker") / "Library").exists()
        assert other.stdin is not None and second.stdin is not None
        other.stdin.close()
        second.stdin.close()
        restoring.join(30)
        refreshing.join(30)
        assert results["restored"] == len(BASE) and tree(work) == before
        assert results["report"]["conflicts"] == [] and (store.workspace("worker") / "Library/A.md").exists()
        # The lock is free again once each call has ended.
        descriptor = os.open(work.parent, os.O_RDONLY | os.O_DIRECTORY)
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        os.close(descriptor)
    finally:
        for process in (other, second):
            process.kill()
            process.wait()
        offload.shutdown()
        store.connection.close()


def test_the_workspace_file_lock_keeps_two_holders_apart_and_needs_no_folder(tmp_path):
    work = tmp_path / "workers" / "w1" / "work"
    work.mkdir(parents=True)
    order = []

    def hold(name, entered, release):
        with workspace_files(work):
            order.append(name)
            entered.set()
            release.wait(10)
            order.append(name + " done")
    first_in, second_in, release_first, release_second = (threading.Event() for _ in range(4))
    first = threading.Thread(target=hold, args=("first", first_in, release_first))
    first.start()
    assert first_in.wait(10)
    second = threading.Thread(target=hold, args=("second", second_in, release_second))
    second.start()
    assert not second_in.wait(0.3)  # Even two threads of one process wait for each other.
    release_first.set()
    assert second_in.wait(10)
    release_second.set()
    first.join(10)
    second.join(10)
    assert order == ["first", "first done", "second", "second done"]
    with workspace_files(tmp_path / "no-such-folder" / "work"):
        pass
    with pytest.raises(RuntimeError, match="inside"):
        with workspace_files(work):
            raise RuntimeError("inside")
    descriptor = os.open(work.parent, os.O_RDONLY | os.O_DIRECTORY)
    fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)  # Released after the failure too.
    os.close(descriptor)


async def test_a_cancelled_refresh_ends_its_file_changes_before_its_caller(tmp_path, monkeypatch, processes):
    files = {f"Library/M{index:04}.md": b"module %d\n" % index for index in range(1500)}
    store = FixtureRepository(tmp_path)
    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", lambda descriptor: None)  # Fifteen hundred blobs, stored quickly.
        store.snapshots[store.head] = store.snapshot(files)
    work = store.workspace("worker")
    caller = asyncio.create_task(
        pools.collected(pools.WORKSPACES, store._refresh_repository_files, "worker", None, store.head))
    await asyncio.sleep(0.01)
    caller.cancel()
    with pytest.raises(asyncio.CancelledError):
        await caller
    # The cancellation arrived only after the last file and the report were written.
    assert {name: body for name, (body, _) in tree(work).items() if not name.startswith(".private/")} == files
    assert json.loads((work / ".private/repository-refresh.json").read_text(encoding="utf-8"))["conflicts"] == []
    store.connection.close()


def test_the_remembered_files_passed_to_a_process_are_those_asked_for():
    packed = {"a.md": b"\x01" * 77, "b.md": b"\x02" * 77, "c.md": b"\x03" * 77}
    known = KnownHashes(packed)
    subset = known.subset(["c.md", "a.md", "absent.md"])
    assert isinstance(subset, KnownHashes) and sorted(subset) == ["a.md", "c.md"]
    assert subset["a.md"] == known["a.md"] and subset.get("b.md") is None and len(known) == 3


async def test_a_hub_checks_out_and_restores_in_worker_processes(tmp_path, monkeypatch, processes):
    """The hub's own paths, with a project root it trusts: a first checkout at a claim, then a
    rested copy written back before a snapshot, at an admission and before a check."""
    from tests.coordination import test_library_rest as rest_tests

    only_in_a_worker_process(monkeypatch)
    await rest_tests.test_a_worker_at_rest_has_its_library_back_before_any_snapshot(tmp_path / "snapshot")
    await rest_tests.test_a_worker_at_rest_has_its_library_back_when_admitted_and_when_it_checks(tmp_path / "claim")


def checkout(root: Path):
    """A worker's checkout of a base with its own work, and files resting must leave: an
    executable, a read-only and a linked one, and registered literature."""
    blobs = BlobStore(root / "blobs")
    base = {"a.lean": b"a", "dir/b.lean": b"b", "dir/sub/c.md": b"c", "changed.lean": b"base",
            "deleted.lean": b"gone", "tool.sh": b"#!/bin/sh\n", "readonly.md": b"r", "linked.md": b"l",
            "literature/paper.md": b"p"}
    work = root / "workers" / "w1" / "work"
    for name, body in {**base, "own/new.lean": b"new", ".private/notes/journal.md": b"notes",
                       ".lake/build/x.olean": b"o"}.items():
        (work / name).parent.mkdir(parents=True, exist_ok=True)
        (work / name).write_bytes(body)
    (work / "changed.lean").write_bytes(b"worker's change")
    (work / "deleted.lean").unlink()
    (work / "own/empty").mkdir()
    (work / "tool.sh").chmod(0o755)
    (work / "readonly.md").chmod(stat.S_IREAD)
    os.link(work / "linked.md", root / "elsewhere.md")
    snapshot = blobs.put_json({"files": [{"path": name, "sha256": blobs.put(body)} for name, body in sorted(base.items())]})
    return blobs, work.resolve(), snapshot


def test_a_copy_is_rested_the_same_in_a_worker_process(tmp_path, monkeypatch):
    monkeypatch.setattr(storage, "SNAPSHOT_SETTLED_NANOSECONDS", 0)
    outcomes = []
    for workers in (0, 2):
        blobs, work, base = checkout(tmp_path / str(workers))
        before = tree(work)
        blobs.snapshot(work)  # A turn's end: the store remembers the workspace's files.
        assert len(blobs.known_hashes(work)) == len([name for name in before if not name.startswith((".private", ".lake"))])
        offload.configure(workers)
        try:
            with monkeypatch.context() as patch:
                if workers:
                    only_in_a_worker_process(patch)
                result = rest_workspace(blobs, work, "1" * 40, base, [work / "literature/paper.md"], 7)
            assert len(blobs.known_hashes(work)) == 0  # Forgotten either way: the files have gone.
            record = read_record(work)
            assert rest_workspace(blobs, work, "1" * 40, base, [], 8) == (0, 0)  # At rest: answered here.
            outcomes.append((result, {key: value for key, value in record.items() if key != "manifest"},
                             tree(work), folders(work)))
            assert record["manifest"] == blobs.put_json({"files": [
                {"path": name, "sha256": blobs.put(body)} for name, (body, _) in sorted(before.items())
                if not name.startswith((".private", ".lake"))]})
            assert restore_workspace(blobs, work) == 3 and tree(work) == before
        finally:
            offload.shutdown()
    assert outcomes[0] == outcomes[1]
    (removed, freed), record, files, kept_folders = outcomes[0]
    assert removed == 3 and freed > 0 and record == {
        "schema_version": 1, "base_commit": "1" * 40, "base_snapshot": base, "rested_at": 7}
    assert sorted(files) == [".lake/build/x.olean", ".private/notes/journal.md", "changed.lean", "linked.md",
                             "literature/paper.md", "own/new.lean", "readonly.md", "tool.sh"]
    assert "dir" not in kept_folders and "own/empty" in kept_folders


@pytest.mark.parametrize("workers", [0, 2])
def test_a_rest_fails_the_same_way_in_a_worker_process(tmp_path, monkeypatch, workers):
    blobs, work, base = checkout(tmp_path)
    (work / "linked-out.md").symlink_to(tmp_path / "elsewhere.md")
    offload.configure(workers)
    try:
        if workers:
            only_in_a_worker_process(monkeypatch)
        with pytest.raises(ValueError) as refused:
            rest_workspace(blobs, work, "1" * 40, base, [], 1)
        assert type(refused.value) is ValueError and str(refused.value) == "Snapshot path escapes workspace"
        assert not at_rest(work) and (work / "a.lean").exists()
        (work / "linked-out.md").unlink()
        with pytest.raises(ValueError) as missing:
            rest_workspace(blobs, work, "1" * 40, "5" * 64, [], 1)  # A base that was never stored.
        assert str(missing.value) == "Missing or invalid content hash" and not at_rest(work)
        assert rest_workspace(blobs, work, "1" * 40, blobs.put_json({"files": []}), [], 1) == (0, 0)
        assert not at_rest(work)  # Nothing of that base to remove: no record is left.
    finally:
        offload.shutdown()


def test_a_rest_made_again_after_its_process_wrote_the_record_leaves_the_rest_to_a_restore(tmp_path):
    """What a call made again finds once the first one has written the record and removed some
    files: a workspace at rest. It removes nothing more, and a restore brings every file back."""
    blobs, work, base = checkout(tmp_path)
    before = tree(work)
    assert rest_workspace(blobs, work, "1" * 40, base, [], 1)[0] == 4
    (work / "a.lean").write_bytes(b"a")  # As if the process had ended before removing this one.
    record = record_path(work).read_bytes()
    assert rest_files(blobs, work, "1" * 40, base, [], 2) == (0, 0)
    assert rest_workspace(blobs, work, "1" * 40, base, [], 2) == (0, 0)
    assert (work / "a.lean").read_bytes() == b"a" and record_path(work).read_bytes() == record
    assert restore_workspace(blobs, work) == 3 and tree(work) == before


def test_a_rest_whose_process_ends_leaves_a_workspace_a_restore_completes(tmp_path, monkeypatch):
    files = {f"Library/M{index:04}.md": b"module %d\n" % index for index in range(1500)}
    blobs = BlobStore(tmp_path / "blobs")
    work = tmp_path / "workers" / "w1" / "work"
    (work / "Library").mkdir(parents=True)
    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", lambda descriptor: None)  # Fifteen hundred blobs, stored quickly.
        for name, body in files.items():
            (work / name).write_bytes(body)
        base = blobs.put_json({"files": [{"path": name, "sha256": blobs.put(body)} for name, body in sorted(files.items())]})
    before = tree(work)
    others = {child.pid for child in multiprocessing.active_children()}
    offload.configure(1)
    try:
        ended = []

        def end_the_process():
            # Once the record is written and the removal has begun, end the process doing it.
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline and (work / "Library/M0000.md").exists():
                time.sleep(0.0005)
            end_new_children(others, ended)
        killer = threading.Thread(target=end_the_process)
        killer.start()
        removed, _ = rest_workspace(blobs, work.resolve(), "1" * 40, base, [], 3)
        killer.join()
        assert ended and at_rest(work) and removed in (0, len(files))  # Made again here, or just finished there.
        assert restore_workspace(blobs, work.resolve()) is not None
        assert tree(work) == before and not at_rest(work)
    finally:
        offload.shutdown()


@pytest.mark.parametrize("workers", [0, 2])
def test_a_rest_waits_for_another_process_changing_the_workspace(tmp_path, workers):
    blobs, work, base = checkout(tmp_path)
    offload.configure(workers)
    other = holder(work.parent)
    try:
        results: dict = {}
        resting = threading.Thread(target=lambda: results.update(
            rested=rest_workspace(blobs, work, "1" * 40, base, [work / "literature/paper.md"], 1)))
        resting.start()
        time.sleep(0.5)
        assert resting.is_alive() and not at_rest(work) and (work / "a.lean").exists()
        assert other.stdin is not None
        other.stdin.close()
        resting.join(30)
        assert results["rested"][0] == 3 and at_rest(work) and not (work / "a.lean").exists()
    finally:
        other.kill()
        other.wait()
        offload.shutdown()
