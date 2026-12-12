"""A new Library view is written by a bookkeeping worker process when TaskHub has them, a view
found in place is described by its own manifest, and callers that waited for a view share the
walk that shows it unchanged. Synthetic files; no Git, Lean or model."""
from __future__ import annotations

import json
import stat
import time

import pytest

from formal_geyser import offload
from formal_geyser.coordination import content as content_module
from formal_geyser.coordination.content import (
    OFFLOAD_VERIFY_FILES,
    ContentConflict,
    ContentError,
    NativeContentStore,
)
from formal_geyser.coordination.storage import BlobStore
from tests.coordination.test_native_content import snapshot
from tests.coordination.test_view_identity import COMMIT, library, walked_elsewhere


def folders(content):
    return sorted(path.name for path in content.library_root.iterdir())


def tamper(view, index):
    target = view.root / view.files[index].path
    target.chmod(stat.S_IREAD | stat.S_IWRITE)
    target.write_bytes(b"tampered")
    return view.files[index].path


def test_a_new_view_written_by_a_worker_process_is_the_one_written_here(tmp_path, monkeypatch):
    manifests = []
    for workers in (0, 2):
        content, repository, blobs, files = library(tmp_path / str(workers), 60, monkeypatch)
        offload.configure(workers)
        try:
            with monkeypatch.context() as patch:
                if workers:  # Only a worker process can have read the blobs and written the files.
                    patch.setattr(BlobStore, "read", lambda *arguments: pytest.fail("a blob was read in this process"))
                    patch.setattr(content_module.FreshTree, "write",
                                  lambda *arguments, **options: pytest.fail("a file was written in this process"))
                view = content.public_view(repository, blobs, COMMIT)
        finally:
            offload.shutdown()
        assert {item.path: (view.root / item.path).read_bytes() for item in view.files} == files
        assert folders(content) == [COMMIT]
        manifest = (view.root.parent / "manifest.json").read_bytes()
        # The manifest and references of a tree staged from the files' bytes, byte for byte.
        staged = content._stage_tree(content.library_root / COMMIT, files,
                                     {"kind": "public", "commit": COMMIT, "snapshot": repository.snapshot(COMMIT, blobs)},
                                     commit=COMMIT, bulk=True)
        assert staged.temporary is None and staged.manifest_body == manifest and staged.refs == view.files
        manifests.append(manifest)
    assert manifests[0] == manifests[1]


def test_a_view_in_place_is_described_by_its_manifest_and_no_blob_of_a_file_is_read(tmp_path, monkeypatch):
    content, repository, blobs, _ = library(tmp_path, 40, monkeypatch)
    view = content.public_view(repository, blobs, COMMIT)
    restarted = NativeContentStore(tmp_path / ".task-based")  # Nothing remembered, as after a restart.
    hashes = {item.sha256 for item in view.files}
    get = blobs.get
    with monkeypatch.context() as patch:
        patch.setattr(BlobStore, "read", lambda *arguments: pytest.fail("a blob was read"))
        patch.setattr(blobs, "get", lambda sha: pytest.fail("a file's blob was read") if sha in hashes else get(sha))
        assert restarted.public_view(repository, blobs, COMMIT) == view
    changed = tamper(view, 5)  # Its files are still read against the manifest's hashes.
    with pytest.raises(ContentError, match="Native file integrity failure: " + changed):
        NativeContentStore(tmp_path / ".task-based").public_view(repository, blobs, COMMIT)


@pytest.mark.parametrize("difference", ["a file more", "other bytes under a path", "not a manifest"])
def test_a_view_in_place_with_another_manifest_is_refused(tmp_path, monkeypatch, difference):
    content, repository, blobs, files = library(tmp_path, 12, monkeypatch)
    view = content.public_view(repository, blobs, COMMIT)
    if difference == "a file more":
        other = snapshot(blobs, {**files, "Math/Part0/Extra.lean": b"def extra : Nat := 0\n"})
        repository.snapshot = lambda commit, blobs: other
    elif difference == "other bytes under a path":
        other = snapshot(blobs, {**files, view.files[4].path: b"def other : Nat := 4\n"})
        repository.snapshot = lambda commit, blobs: other
    else:
        manifest = view.root.parent / "manifest.json"
        manifest.chmod(stat.S_IREAD | stat.S_IWRITE)
        manifest.write_bytes(b"{}")
    with pytest.raises(ContentConflict, match="already differs"):
        NativeContentStore(tmp_path / ".task-based").public_view(repository, blobs, COMMIT)


@pytest.mark.parametrize("workers", [0, 2])
def test_a_view_that_cannot_be_staged_leaves_no_folder(tmp_path, monkeypatch, workers):
    content, repository, blobs, files = library(tmp_path, 30, monkeypatch)
    name = sorted(files)[17]
    missing = blobs.put(files[name])
    (blobs.root / missing[:2] / missing).unlink()
    offload.configure(workers)
    try:
        with pytest.raises(ValueError, match="Missing or invalid content hash"):
            content.public_view(repository, blobs, COMMIT)
        assert folders(content) == []
        assert blobs.put(files[name]) == missing  # Stored again: the next call makes the view.
        view = content.public_view(repository, blobs, COMMIT)
    finally:
        offload.shutdown()
    assert folders(content) == [COMMIT] and (view.root / name).read_bytes() == files[name]


def test_a_view_over_the_byte_limit_is_refused_and_leaves_no_folder(tmp_path, monkeypatch):
    content, repository, blobs, _ = library(tmp_path, 10, monkeypatch)
    monkeypatch.setattr(content_module, "_MAX_BYTES", 100)
    with pytest.raises(ContentError, match="exceeds the supported byte limit"):
        content.public_view(repository, blobs, COMMIT)
    assert folders(content) == []


def test_a_staging_made_again_after_its_process_died_installs_one_tree(tmp_path, monkeypatch):
    content, repository, blobs, files = library(tmp_path, 20, monkeypatch)
    calls = []

    def twice(function, *arguments):
        if function is content_module.stage_view_files:
            calls.append(function(*arguments)[0])  # Its process died after writing: the answer is lost.
        return function(*arguments)
    monkeypatch.setattr(offload, "run", twice)
    view = content.public_view(repository, blobs, COMMIT)
    assert len(calls) == 1 and folders(content) == [COMMIT]  # The lost call's folder is removed.
    assert {item.path: (view.root / item.path).read_bytes() for item in view.files} == files


def test_callers_that_asked_before_a_walk_began_share_it(tmp_path, monkeypatch):
    monkeypatch.setattr(content_module, "SETTLED_NANOSECONDS", 0)
    content, repository, blobs, _ = library(tmp_path, 9, monkeypatch)
    walks = []
    unchanged = NativeContentStore._view_unchanged
    monkeypatch.setattr(NativeContentStore, "_view_unchanged",
                        staticmethod(lambda cached: (walks.append(cached[2].commit), unchanged(cached))[1]))
    waiting = time.monotonic_ns()  # Asked while there was no view yet.
    view = content.public_view(repository, blobs, COMMIT, waiting)
    assert content.public_view(repository, blobs, COMMIT, waiting) is view and walks == []
    later = time.monotonic_ns()
    assert content.public_view(repository, blobs, COMMIT, later) is view and len(walks) == 1
    assert content.public_view(repository, blobs, COMMIT, later) is view and len(walks) == 1  # Begun since `later`.
    assert content.public_view(repository, blobs, COMMIT) is view and len(walks) == 2  # No time given: its own walk.
    changed = tamper(view, 2)
    assert content.public_view(repository, blobs, COMMIT, later) is view  # Answered by the walk before the change.
    with pytest.raises(ContentError, match="Native file integrity failure: " + changed):
        content.public_view(repository, blobs, COMMIT, time.monotonic_ns())
    with pytest.raises(ContentError, match="Native file integrity failure: " + changed):
        content.public_view(repository, blobs, COMMIT, later)  # The walk that found the change answers nobody.


@pytest.mark.parametrize("changed_first", [False, True])
def test_the_pointer_move_has_a_large_view_walked_in_a_worker_process(tmp_path, monkeypatch, changed_first):
    content, repository, blobs, _ = library(tmp_path, OFFLOAD_VERIFY_FILES + 12, monkeypatch)
    offload.configure(2)
    try:
        view = content.public_view(repository, blobs, COMMIT)  # Written, then waited for until settled.
        if changed_first:  # Changed since it was verified: read again, and refused.
            changed = tamper(view, 7)
            with pytest.raises(ContentError, match="Native file integrity failure: " + changed):
                content.publish_current_view(view)
            assert not (content.library_root / "current.json").exists()
            return
        with monkeypatch.context() as patch:
            walked_elsewhere(patch)
            patch.setattr(NativeContentStore, "_verify_view",
                          staticmethod(lambda view: pytest.fail("the view was read again")))
            pointer = content.publish_current_view(view)
        assert json.loads(pointer.read_bytes())["commit"] == COMMIT
    finally:
        offload.shutdown()
