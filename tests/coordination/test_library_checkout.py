"""A worker's Library checkout and refresh: what TaskHub keeps between refreshes and how it
copies files. Exact synthetic bytes; no models or Lean."""
from __future__ import annotations

from collections import Counter

import pytest

from formal_geyser.coordination import integration, library_checkout
from formal_geyser.coordination.integration import LIBRARY_FILES
from formal_geyser.coordination.storage import BlobStore
from tests.coordination.test_publication_repairs import FixtureRepository, seed_files

BASE = {"Library/A.lean": b"def a := 1\n", "Library/A.md": b"One.\n", "Library/Deep/B.md": b"Two.\n",
        "notes/n.md": b"A note.\n", "wiki/README.md": b"# Library\n"}
HEAD = {**BASE, "Library/A.md": b"One, explained.\n", "Library/New/C.md": b"Three.\n"}
del HEAD["notes/n.md"]


@pytest.fixture
def store(tmp_path):
    store = FixtureRepository(tmp_path)
    LIBRARY_FILES.clear()
    yield store
    store.connection.close()


def tree(root):
    return {path.relative_to(root).as_posix(): path.read_bytes() for path in sorted(root.rglob("*")) if path.is_file()}


def parses(store, monkeypatch):
    """The snapshots whose manifests are read and parsed, in order."""
    read, get_json = [], store.blobs.get_json
    monkeypatch.setattr(store.blobs, "get_json", lambda sha: (read.append(sha), get_json(sha))[1])
    return read


def test_each_library_snapshot_is_parsed_once_for_every_workers_refresh(store, monkeypatch):
    base = store.snapshots[store.head] = store.snapshot(BASE)
    read = parses(store, monkeypatch)
    for worker in ("first", "second", "third"):
        seed_files(store, store.connection, worker)
    assert read == [base]  # Three checkouts of the same commit.
    store.head = "2" * 40
    head = store.snapshots[store.head] = store.snapshot(HEAD)
    read.clear()
    (store.workspace("second") / "Library/A.md").write_bytes(b"The second worker's edit.\n")
    reports = [seed_files(store, store.connection, worker) for worker in ("first", "second", "third")]
    assert read == [head]  # The base's map was kept; the head's is read once for all three.
    assert [len(report["conflicts"]) for report in reports] == [0, 1, 0]
    for worker in ("first", "third"):
        assert {name: body for name, body in tree(store.workspace(worker)).items()
                if not name.startswith(".private/")} == HEAD
    assert (store.workspace("second") / "Library/A.md").read_bytes() == b"The second worker's edit.\n"


def test_two_library_maps_are_kept_the_most_recently_read(tmp_path):
    blobs = BlobStore(tmp_path / "blobs")
    kept = integration._LibraryFiles()
    snapshots = [blobs.put_json({"files": [{"path": f"Library/M{number}.md", "sha256": blobs.put(b"%d" % number)}]})
                 for number in range(3)]
    first, second = kept.files(blobs, snapshots[0]), kept.files(blobs, snapshots[1])
    assert dict(first) == {"Library/M0.md": blobs.put(b"0")}
    assert kept.files(blobs, snapshots[0]) is first  # Read again: the base stays the newer of the two.
    third = kept.files(blobs, snapshots[2])
    assert kept.files(blobs, snapshots[0]) is first and kept.files(blobs, snapshots[2]) is third
    assert kept.files(blobs, snapshots[1]) is not second and len(kept._maps) == 2
    # Another store is another key, even for the same snapshot.
    other = BlobStore(tmp_path / "other")
    other.put_json({"files": [{"path": "Library/M0.md", "sha256": other.put(b"0")}]})
    assert kept.files(other, snapshots[0]) is not first and dict(kept.files(other, snapshots[0])) == dict(first)


def test_a_kept_library_map_cannot_be_changed(store):
    snapshot = store.snapshot(BASE)
    files = LIBRARY_FILES.files(store.blobs, snapshot)
    with pytest.raises(TypeError):
        files["Library/A.md"] = "0" * 64  # type: ignore[index]
    with pytest.raises(TypeError):
        del files["Library/A.md"]  # type: ignore[attr-defined]
    assert not hasattr(files, "pop") and not hasattr(files, "update")
    assert dict(LIBRARY_FILES.files(store.blobs, snapshot)) == {
        path: entry["sha256"] for path, entry in
        ((item["path"], item) for item in store.blobs.get_json(snapshot)["files"])}


def test_a_snapshot_that_cannot_be_read_is_reported_as_before_and_not_kept(store):
    store.snapshots[store.head] = "3" * 64  # Never stored.
    with pytest.raises(FileNotFoundError):
        seed_files(store, store.connection, "worker")
    not_a_manifest = store.blobs.put(b"[]")
    store.snapshots[store.head] = not_a_manifest
    with pytest.raises(TypeError):
        seed_files(store, store.connection, "worker")
    assert not LIBRARY_FILES._maps


def stored(blobs, body):
    return blobs.root / blobs.put(body)[:2] / blobs.put(body)


def test_a_checkout_copies_files_without_filling_the_stores_cache(store):
    store.snapshots[store.head] = store.snapshot(BASE)
    seed_files(store, store.connection, "worker")
    assert {name: body for name, body in tree(store.workspace("worker")).items()
            if not name.startswith(".private/")} == BASE
    cached = set(store.blobs._cache)
    assert not cached & {store.blobs.put(body) for body in BASE.values()}  # Before: every file's blob.


def test_a_checkout_makes_each_folder_once(store, monkeypatch):
    from pathlib import Path as PathType

    files = {**BASE, **{f"Library/Deep/M{index}.md": b"%d" % index for index in range(20)}}
    store.snapshots[store.head] = store.snapshot(files)
    root = store.workspace("worker").resolve()
    made = []
    mkdir = PathType.mkdir

    def counted(path, *args, **kwargs):
        if path == root or root in path.parents:
            made.append(path.relative_to(root).as_posix())
        return mkdir(path, *args, **kwargs)
    monkeypatch.setattr(PathType, "mkdir", counted)
    seed_files(store, store.connection, "worker")
    counts = Counter(name for name in made if name != "." and not name.startswith(".private"))
    assert set(counts) == {name.rpartition("/")[0] for name in files}
    # One request for each folder that holds a file; pathlib asks again after making a parent.
    # Before, one for each file: 21 for Library/Deep.
    assert max(counts.values()) <= 2 and counts["Library/Deep"] <= 2
    assert {name: body for name, body in tree(root).items() if not name.startswith(".private/")} == files


def test_a_missing_changed_or_misnamed_blob_fails_a_checkout_as_before(store):
    store.snapshots[store.head] = store.snapshot(BASE)
    stored(store.blobs, BASE["Library/A.md"]).unlink()
    with pytest.raises(FileNotFoundError):  # BlobStore.get's own error, not BlobStore.read's.
        seed_files(store, store.connection, "missing")
    assert not (store.workspace("missing") / "Library/A.md").exists()
    assert (store.workspace("missing") / "Library/A.lean").read_bytes() == BASE["Library/A.lean"]
    store.blobs.put(BASE["Library/A.md"])
    target = stored(store.blobs, BASE["Library/Deep/B.md"])
    target.chmod(0o600)
    target.write_bytes(b"other bytes")
    with pytest.raises(ValueError, match="Blob integrity failure"):
        seed_files(store, store.connection, "changed")
    store.head = "4" * 40
    store.snapshots[store.head] = store.blobs.put_json({"files": [{"path": "Library/A.md", "sha256": "not-a-hash"}]})
    with pytest.raises(ValueError, match="^Invalid content hash$"):
        seed_files(store, store.connection, "misnamed")


def test_stored_bytes_are_those_get_returns_and_fail_as_get_fails(tmp_path):
    blobs = BlobStore(tmp_path / "blobs")
    sha = blobs.put(b"content")
    assert library_checkout.stored_bytes(blobs, sha) == blobs.get(sha) == b"content"
    for unusable in ("0" * 64, "short", "A" * 64, sha[:63] + "/"):
        with pytest.raises(Exception) as from_get:
            blobs.get(unusable)
        with pytest.raises(Exception) as from_copy:
            library_checkout.stored_bytes(blobs, unusable)
        assert type(from_copy.value) is type(from_get.value) and str(from_copy.value) == str(from_get.value)
    (blobs.root / sha[:2] / sha).chmod(0o600)
    (blobs.root / sha[:2] / sha).write_bytes(b"changed")
    fresh = BlobStore(tmp_path / "blobs")  # Without the first store's remembered bytes.
    with pytest.raises(ValueError) as from_get:
        fresh.get(sha)
    with pytest.raises(ValueError) as from_copy:
        library_checkout.stored_bytes(fresh, sha)
    assert str(from_copy.value) == str(from_get.value) == "Blob integrity failure"
