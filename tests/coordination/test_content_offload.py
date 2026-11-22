"""A large native tree (a Library view) is verified in a bookkeeping worker process."""
from __future__ import annotations

import hashlib

import pytest

from formal_geyser import offload
from formal_geyser.coordination import content
from formal_geyser.coordination.content import ContentError, FileReference, NativeContentStore


def tree(root, count):
    refs = []
    for index in range(count):
        body = f"module {index}\n".encode()
        path = f"Library/M{index:04}.lean"
        (root / "Library").mkdir(parents=True, exist_ok=True)
        (root / path).write_bytes(body)
        refs.append(FileReference(path, hashlib.sha256(body).hexdigest(), len(body)))
    return tuple(sorted(refs, key=lambda item: item.path))


def test_a_large_tree_is_verified_in_a_worker_process(tmp_path, monkeypatch):
    refs = tree(tmp_path / "files", content.OFFLOAD_VERIFY_FILES + 88)
    offload.configure(2)
    try:
        # This process's own check would fail: only a worker process can pass it.
        monkeypatch.setattr(content, "verify_references", lambda root, references: pytest.fail("verified here"))
        NativeContentStore._verify_tree(tmp_path / "files", refs)
        (tmp_path / "files" / refs[3].path).write_bytes(b"changed")
        with pytest.raises(ContentError, match="integrity"):
            NativeContentStore._verify_tree(tmp_path / "files", refs)  # The refusal is the caller's.
    finally:
        offload.shutdown()


def test_a_small_tree_is_verified_here(tmp_path, monkeypatch):
    refs = tree(tmp_path / "files", 3)
    checked = []
    verify = content.verify_references
    monkeypatch.setattr(content, "verify_references",
                        lambda root, references: (checked.append(len(references)), verify(root, references)))
    offload.configure(2)
    try:
        NativeContentStore._verify_tree(tmp_path / "files", refs)
    finally:
        offload.shutdown()
    assert checked == [3]
