"""read_snapshot keeps the entry list it accepted, and a submission's snapshot is read off the
event loop. Synthetic files; no Lean or model runs."""
from __future__ import annotations

import hashlib
import shutil
import threading

import pytest

from formal_geyser import registry, submission_records
from formal_geyser.coordination.storage import BlobStore
from formal_geyser.registry import RegistryError, read_snapshot
from formal_geyser.submission_records import normalize_submission_record

FILES = {"Library/A.lean": b"def a : Nat := 1\n", "Library/A.md": b"The number one.\n", "notes/n.md": b"A note.\n"}


def stored(blobs, files=FILES):
    return blobs.put_json({"files": [{"path": path, "sha256": blobs.put(body)} for path, body in sorted(files.items())]})


def expected(files=FILES):
    return [{"path": path, "sha256": hashlib.sha256(body).hexdigest()} for path, body in sorted(files.items())]


def minimal_proof(task, artifact):
    return {"task_id": task["id"], "task_revision": task["revision"], "kind": "lean.proof",
            "data": {key: artifact["data"][key] for key in ("name", "entry_module", "declaration", "statement_declaration")},
            "repository_paths": [], "input_refs": []}


def refuse_reads(blobs, monkeypatch):
    monkeypatch.setattr(blobs, "get", lambda sha: pytest.fail("the store was read again"))
    monkeypatch.setattr(registry, "_blob_size", lambda *args: pytest.fail("a blob was looked at again"))


def test_an_accepted_snapshot_is_not_read_again(tmp_path, monkeypatch):
    blobs = BlobStore(tmp_path / "blobs")
    snapshot = stored(blobs)
    first = read_snapshot(blobs, snapshot)
    assert first == expected()
    refuse_reads(blobs, monkeypatch)
    again = read_snapshot(blobs, snapshot)
    assert again == first and [list(item) for item in again] == [list(item) for item in first]
    assert all(type(item["path"]) is str and type(item["sha256"]) is str for item in again)
    # Another store object at the same path is the same store.
    assert read_snapshot(BlobStore(tmp_path / "blobs"), snapshot) == first


def test_a_caller_cannot_change_what_a_later_read_returns(tmp_path):
    blobs = BlobStore(tmp_path / "blobs")
    snapshot = stored(blobs)
    for _ in range(3):  # The first read's own list, then two built from what is kept.
        entries = read_snapshot(blobs, snapshot)
        assert entries == expected()
        entries[0]["sha256"] = "0" * 64
        entries[1]["path"] = "elsewhere"
        entries[2]["extra"] = "field"
        del entries[1:]
    assert read_snapshot(blobs, snapshot) == expected()


def test_kept_entries_answer_only_the_limits_that_accept_them(tmp_path, monkeypatch):
    blobs = BlobStore(tmp_path / "blobs")
    snapshot = stored(blobs)
    total = sum(len(body) for body in FILES.values())
    assert read_snapshot(blobs, snapshot, max_files=3, max_bytes=total) == expected()
    # Narrower limits are refused as a first read refuses them, by the same rule.
    with pytest.raises(RegistryError, match="Snapshot byte limit exceeded before reading blob"):
        read_snapshot(blobs, snapshot, max_bytes=total - 1)
    with pytest.raises(RegistryError, match="Snapshot file limit exceeded"):
        read_snapshot(blobs, snapshot, max_files=2)
    # Any limits that fit are answered from what is kept.
    refuse_reads(blobs, monkeypatch)
    assert read_snapshot(blobs, snapshot) == expected()
    assert read_snapshot(blobs, snapshot, max_files=3, max_bytes=total) == expected()
    assert read_snapshot(blobs, snapshot, max_files=50, max_bytes=total + 1) == expected()


def test_a_refused_snapshot_is_not_kept(tmp_path):
    blobs = BlobStore(tmp_path / "blobs")
    missing = blobs.put_json({"files": [{"path": "A.md", "sha256": "1" * 64}]})
    for _ in range(2):
        with pytest.raises(FileNotFoundError):
            read_snapshot(blobs, missing)
    private = stored(blobs, {".private/notes/n.md": b"mine"})
    for _ in range(2):
        with pytest.raises(RegistryError, match="Private notes"):
            read_snapshot(blobs, private)
    with pytest.raises(ValueError, match="lowercase SHA-256"):
        read_snapshot(blobs, "not a hash")


def test_another_store_at_the_same_path_is_read(tmp_path):
    blobs = BlobStore(tmp_path / "blobs")
    snapshot = stored(blobs)
    assert read_snapshot(blobs, snapshot) == expected()
    shutil.rmtree(tmp_path / "blobs")
    with pytest.raises(FileNotFoundError):
        read_snapshot(BlobStore(tmp_path / "blobs"), snapshot)


def test_a_manifest_written_another_way_is_read_each_time(tmp_path):
    blobs = BlobStore(tmp_path / "blobs")
    sha = blobs.put(b"body")
    snapshot = blobs.put(('{"files":[{"sha256":"%s","path":"A.md"}]}' % sha).encode())
    for _ in range(2):
        entries = read_snapshot(blobs, snapshot)
        assert entries == [{"path": "A.md", "sha256": sha}] and list(entries[0]) == ["sha256", "path"]
    assert (str(blobs.root), snapshot) not in registry.ACCEPTED_SNAPSHOTS._kept


def test_the_least_recently_read_snapshots_are_dropped(tmp_path):
    blobs = BlobStore(tmp_path / "blobs")
    kept = registry._AcceptedSnapshots(files=5, snapshots=3)
    snapshots = [stored(blobs, {f"notes/{number}-{index}.md": b"x" for index in range(2)}) for number in range(4)]

    def keep(snapshot):
        kept.accept(blobs, snapshot, read_snapshot(blobs, snapshot), 2, 200)

    keep(snapshots[0])
    keep(snapshots[1])
    assert kept.entries(blobs, snapshots[0], 9, 9) is not None  # Read again: now the newest.
    keep(snapshots[2])  # Six files: the least recently read goes.
    assert kept.entries(blobs, snapshots[1], 9, 9) is None
    assert kept.entries(blobs, snapshots[0], 9, 9) == read_snapshot(blobs, snapshots[0])
    assert kept._kept_files == 4
    large = stored(blobs, {f"notes/large-{index}.md": b"x" for index in range(9)})
    kept.accept(blobs, large, read_snapshot(blobs, large), 9, 900)
    assert list(kept._kept) == [(str(blobs.root), large)] and kept._kept_files == 9  # The newest always stays.
    few = registry._AcceptedSnapshots(files=100, snapshots=2)
    for snapshot in snapshots:
        few.accept(blobs, snapshot, read_snapshot(blobs, snapshot), 2, 200)
    assert [key[1] for key in few._kept] == snapshots[2:]


def test_a_verified_size_is_answered_without_looking_at_the_file(tmp_path, monkeypatch):
    blobs = BlobStore(tmp_path / "blobs")
    snapshot = stored(blobs)
    assert read_snapshot(blobs, snapshot) == expected()
    larger = {**FILES, "notes/new.md": b"A new note.\n"}
    second = stored(blobs, larger)
    registry.ACCEPTED_SNAPSHOTS.clear()  # Both lists are read from their manifests again.
    reads, sizes = [], []
    get, size = blobs.get, blobs.size

    def observed_get(sha):
        reads.append(sha)
        return get(sha)

    def observed_size(sha):
        sizes.append(sha)
        return size(sha)

    monkeypatch.setattr(blobs, "get", observed_get)
    monkeypatch.setattr(blobs, "size", observed_size)
    assert read_snapshot(blobs, snapshot) == expected()
    assert reads == sizes == [snapshot]
    reads.clear()
    sizes.clear()
    assert read_snapshot(blobs, second) == expected(larger)
    new = hashlib.sha256(larger["notes/new.md"]).hexdigest()
    assert reads == sizes == [second, new]
    # A size that is known still refuses the limits it exceeds.
    registry.ACCEPTED_SNAPSHOTS.clear()
    with pytest.raises(RegistryError, match="Snapshot byte limit exceeded before reading blob"):
        read_snapshot(blobs, snapshot, max_bytes=sum(len(body) for body in FILES.values()) - 1)


def test_a_verified_size_is_local_to_its_store(tmp_path):
    first = BlobStore(tmp_path / "first")
    second = BlobStore(tmp_path / "second")
    snapshot = stored(first)
    assert read_snapshot(first, snapshot) == expected()
    # Same manifest, but none of its file blobs are present in the second store.
    assert second.put(first.get(snapshot)) == snapshot
    with pytest.raises(FileNotFoundError):
        read_snapshot(second, snapshot)


def test_verified_sizes_are_dropped_a_generation_at_a_time():
    sizes = registry._VerifiedSizes(limit=4)
    first, second, third, fourth = [("store", f"{number:064x}") for number in range(4)]
    sizes.add(first, 10)
    sizes.add(second, 11)
    sizes.add(third, 12)  # The recent generation was full: it became the earlier one.
    assert sizes.get(first) == 10  # Asked for: kept again with the recent ones.
    sizes.add(fourth, 13)  # The next turn drops what was not asked for since the last.
    assert sizes.get(second) is None
    assert (sizes.get(first), sizes.get(third), sizes.get(fourth)) == (10, 12, 13) and len(sizes) <= 4
    # What is asked for at every turn stays, however many sizes pass through.
    for number in range(4, 40):
        assert sizes.get(first) == 10 and len(sizes) <= 4
        sizes.add(("store", f"{number:064x}"), number)
    sizes.clear()
    assert sizes.get(first) is None and len(sizes) == 0


def test_concurrent_first_reads_agree(tmp_path):
    blobs = BlobStore(tmp_path / "blobs")
    files = {f"Library/M{index:03}.md": f"module {index}".encode() for index in range(200)}
    snapshot = stored(blobs, files)
    results: list = []
    threads = [threading.Thread(target=lambda: results.append(read_snapshot(blobs, snapshot))) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert len(results) == 8 and all(result == expected(files) for result in results)


async def test_a_submission_reads_its_snapshot_off_the_event_loop(proof_case, monkeypatch):
    hub, task, artifact = proof_case
    threads = []
    read = submission_records.read_snapshot

    def observed(*args, **kwargs):
        threads.append(threading.current_thread() is threading.main_thread())
        return read(*args, **kwargs)
    monkeypatch.setattr(submission_records, "read_snapshot", observed)
    result = await normalize_submission_record(hub, task, minimal_proof(task, artifact), artifact["snapshot"])
    assert result["data"] == artifact["data"]
    assert threads == [False]


async def test_a_submission_snapshot_with_control_files_is_refused_as_before(proof_case):
    hub, task, artifact = proof_case
    entries = read_snapshot(hub.blobs, artifact["snapshot"])
    control = hub.blobs.put_json({"files": sorted(
        [*entries, {"path": ".taskhub-contributions/x.json", "sha256": hub.blobs.put(b"{}")}],
        key=lambda item: item["path"])})
    with pytest.raises(RegistryError, match="contribution control files"):
        await normalize_submission_record(hub, task, minimal_proof(task, artifact), control)
