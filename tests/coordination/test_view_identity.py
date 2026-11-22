"""A verified Library view is reused while its files keep their identity; for a large view that
walk runs in a bookkeeping worker process, with the same answer. Synthetic files; no Git, Lean
or model."""
from __future__ import annotations

import os
import stat
import time
from types import SimpleNamespace

import pytest

from formal_geyser import offload
from formal_geyser.coordination import content as content_module
from formal_geyser.coordination.content import (
    OFFLOAD_VERIFY_FILES,
    ContentError,
    NativeContentStore,
    _file_identity,
    watch_marks,
    watch_unchanged,
)
from formal_geyser.coordination.storage import BlobStore
from tests.coordination.test_native_content import snapshot

COMMIT = "1" * 40


def library(tmp_path, count, monkeypatch):
    """A content store and what `public_view` asks of a repository: one commit of `count` files."""
    content = NativeContentStore(tmp_path / ".task-based")
    blobs = BlobStore(content.state_dir / "objects")
    files = {f"Math/Part{index % 7}/F{index:04}.lean": f"def f{index} : Nat := {index}\n".encode()
             for index in range(count)}
    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", lambda descriptor: None)  # Many blobs, stored quickly.
        stored = snapshot(blobs, files)
    return content, SimpleNamespace(snapshot=lambda commit, blobs: stored), blobs, files


def walked_elsewhere(monkeypatch):
    """A walk in this process would find every file changed too recently, and the view would
    be made again: only a worker process, with its own settling time, can answer."""
    monkeypatch.setattr(content_module, "SETTLED_NANOSECONDS", 3_600_000_000_000)
    monkeypatch.setattr(content_module, "_file_identity", lambda paths: pytest.fail("walked in this process"))


@pytest.mark.parametrize("workers", [0, 2])
def test_a_large_view_is_reused_and_a_changed_one_refused_with_and_without_worker_processes(
        tmp_path, monkeypatch, workers):
    content, repository, blobs, files = library(tmp_path, OFFLOAD_VERIFY_FILES + 40, monkeypatch)
    offload.configure(workers)
    try:
        view = content.public_view(repository, blobs, COMMIT)  # Written, then waited for until settled.
        assert [item.path for item in view.files] == sorted(files)
        assert len(content._views[COMMIT][0]) >= OFFLOAD_VERIFY_FILES and content._views[COMMIT][3] is not None
        with monkeypatch.context() as patch:
            if workers:
                walked_elsewhere(patch)
            patch.setattr(repository, "snapshot", lambda commit, blobs: pytest.fail("the view was made again"))
            assert content.public_view(repository, blobs, COMMIT) is view
            assert content.public_view(repository, blobs, COMMIT) is view
        target = view.root / view.files[3].path
        target.chmod(stat.S_IREAD | stat.S_IWRITE)
        target.write_bytes(b"tampered")
        with pytest.raises(ContentError, match="Native file integrity failure: " + view.files[3].path):
            content.public_view(repository, blobs, COMMIT)
    finally:
        offload.shutdown()


def test_views_are_the_same_with_and_without_worker_processes(tmp_path, monkeypatch):
    described = []
    for workers in (0, 2):
        content, repository, blobs, _ = library(tmp_path / str(workers), OFFLOAD_VERIFY_FILES + 3, monkeypatch)
        offload.configure(workers)
        try:
            content.public_view(repository, blobs, COMMIT)
            view = content.public_view(repository, blobs, COMMIT).as_dict()
        finally:
            offload.shutdown()
        root = view.pop("root")
        assert root == str(tmp_path / str(workers) / "library" / COMMIT / "files")
        described.append(view)
    assert described[0] == described[1] and len(described[0]["files"]) == OFFLOAD_VERIFY_FILES + 3


def test_a_small_view_is_walked_in_this_process(tmp_path, monkeypatch):
    monkeypatch.setattr(content_module, "SETTLED_NANOSECONDS", 0)
    content, repository, blobs, _ = library(tmp_path, 9, monkeypatch)
    offload.configure(2)
    try:
        view = content.public_view(repository, blobs, COMMIT)
        monkeypatch.setattr(offload, "run", lambda *args: pytest.fail("a small view was sent to a process"))
        assert content.public_view(repository, blobs, COMMIT) is view
    finally:
        offload.shutdown()


def changes(root):
    """Named changes to a small tree, each applied to a fresh copy."""
    return {
        "nothing": lambda: None,
        "permissions only": lambda: (root / "a.md").chmod(0o600),
        "new bytes of the same length": lambda: (root / "a.md").write_bytes(b"A changed.\n"),
        "more bytes": lambda: (root / "a.md").write_bytes(b"A, with more.\n"),
        "another file under the name": lambda: ((root / "new").write_bytes(b"An original.\n"),
                                                os.replace(root / "new", root / "a.md")),
        "a file removed": lambda: (root / "sub" / "b.md").unlink(),
        "a file added to a folder": lambda: (root / "sub" / "c.md").write_bytes(b"C.\n"),
        "a folder in place of a file": lambda: ((root / "a.md").unlink(), (root / "a.md").mkdir()),
        "a link in place of a file": lambda: ((root / "a.md").unlink(), (root / "a.md").symlink_to(root / "sub" / "b.md")),
    }


@pytest.mark.parametrize("change", list(changes(None)))  # type: ignore[arg-type]
def test_the_packed_walk_answers_as_the_identity_comparison_does(tmp_path, monkeypatch, change):
    monkeypatch.setattr(content_module, "SETTLED_NANOSECONDS", 0)
    root = tmp_path / "tree"
    (root / "sub").mkdir(parents=True)
    (root / "a.md").write_bytes(b"An original.\n")
    (root / "sub" / "b.md").write_bytes(b"B.\n")
    paths = [root, root / "sub", root / "a.md", root / "sub" / "b.md"]
    identity = _file_identity(paths)
    marks = watch_marks(paths, identity)
    assert marks is not None and watch_unchanged(*marks) is True
    time.sleep(0.02)  # A later change gets a later time.
    changes(root)[change]()
    unchanged = _file_identity(paths) == identity
    assert watch_unchanged(*marks) is unchanged
    assert unchanged is (change in {"nothing", "permissions only"})
    # Changed too recently for metadata to identify content: neither comparison holds.
    monkeypatch.setattr(content_module, "SETTLED_NANOSECONDS", 3_600_000_000_000)
    assert _file_identity(paths) is None and watch_unchanged(*marks) is False


def test_marks_that_do_not_match_their_paths_or_cannot_be_packed(tmp_path, monkeypatch):
    monkeypatch.setattr(content_module, "SETTLED_NANOSECONDS", 0)
    (tmp_path / "a.md").write_bytes(b"A.\n")
    paths = [tmp_path, tmp_path / "a.md"]
    identity = _file_identity(paths)
    assert identity is not None
    names, packed = watch_marks(paths, identity)  # type: ignore[misc]
    assert watch_unchanged(names, packed) and watch_unchanged(b"", b"")
    assert not watch_unchanged(names, packed[:-1]) and not watch_unchanged(names, packed + packed)
    assert not watch_unchanged(names + b"\0" + names.split(b"\0")[1], packed)
    assert not watch_unchanged(b"", packed) and not watch_unchanged(names, b"")
    assert _file_identity([]) == () and watch_marks([], ()) == (b"", b"")
    # A number no file system reports here: the comparison then stays in this process.
    assert watch_marks(paths, ((1, 2, -1), identity[1])) is None
    assert watch_marks(paths, ((1, 2, 2**64), identity[1])) is None
    view = SimpleNamespace(commit=COMMIT)
    content = NativeContentStore(tmp_path / ".task-based")
    content._views[COMMIT] = (paths, identity, view, None)  # type: ignore[assignment]
    assert content._view_unchanged(content._views[COMMIT])
    (tmp_path / "a.md").write_bytes(b"A, changed.\n")
    assert not content._view_unchanged(content._views[COMMIT])
