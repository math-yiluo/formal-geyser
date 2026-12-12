"""Tree manifests packed as differences from a recent one (tree_blobs), and the store that reads
both forms."""
from __future__ import annotations

import hashlib
import json
import os
import random

import pytest
from typer.testing import CliRunner

from formal_geyser.coordination import tree_blobs
from formal_geyser.coordination.cli import app
from formal_geyser.coordination.config import initialize
from formal_geyser.coordination.models import ProjectConfig
from formal_geyser.coordination.repository import RepositoryStore
from formal_geyser.coordination.storage import BlobStore, canonical
from formal_geyser.registry import read_snapshot

runner = CliRunner()


def digest(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def library(count: int = 4000, seed: int = 0) -> dict[str, str]:
    """A tree of `count` files; with the default count its manifest is about 420 KiB."""
    return {f"Library/Area{index % 37}/Module{index}.lean": digest(f"{seed}:{index}") for index in range(count)}


def manifest(entries: dict[str, str]) -> bytes:
    return canonical({"files": [{"path": path, "sha256": sha} for path, sha in sorted(entries.items())]}).encode("utf-8")


def changed(entries: dict[str, str], count: int, seed: int) -> dict[str, str]:
    """The tree with `count` files changed, two removed and two added, one before and one after all."""
    chooser = random.Random(seed)
    result = dict(entries)
    paths = sorted(entries)
    for path in chooser.sample(paths, count):
        result[path] = digest(f"changed:{seed}:{path}")
    for path in chooser.sample(paths, 2):
        del result[path]
    result[f"A/First{seed}.lean"] = digest(f"first:{seed}")
    result[f"Z/Last{seed}.lean"] = digest(f"last:{seed}")
    return result


@pytest.fixture(autouse=True)
def no_kept_trees():
    tree_blobs.TREES.clear()
    yield
    tree_blobs.TREES.clear()


@pytest.fixture
def store(tmp_path):
    return BlobStore(tmp_path / "objects")


@pytest.fixture
def packing(store):
    tree_blobs.set_packing(store.root, True)
    return store


def plain_file(store, sha):
    return store.root / sha[:2] / sha


def packed_file(store, sha):
    return tree_blobs.packed_path(store.root, sha)


def test_a_canonical_manifest_is_its_entries():
    entries = library(200)
    entries['Notes/"quoted" \\ back\tslash/naïve Δ.md'] = digest("odd")
    body = manifest(entries)
    tree = tree_blobs.tree_of(body)
    assert tree is not None and len(tree.paths) == 201 and len(tree.digests) == 32 * 201
    assert tree_blobs.encode(tree) == body and tree_blobs.exact(tree, body)
    assert tree_blobs.tree_of(body, intern=True) == tree


@pytest.mark.parametrize("body", [
    b'{"files":[1]}',
    b'{"files":[{"path":"a","sha256":"zz"}]}',
    b'{"files":[{"path":"a","sha256":"' + b"0" * 64 + b'","mode":1}]}',
    b'{"files":[{"path":"b","sha256":"' + b"0" * 64 + b'"},{"path":"a","sha256":"' + b"0" * 64 + b'"}]}',
    b'{"files":[{"path":"a","sha256":"' + b"0" * 64 + b'"},{"path":"a","sha256":"' + b"1" * 64 + b'"}]}',
    b'{"files":[],"more":1}',
    b'{"files":[{"path":"a","sha256":"' + b"0" * 64 + b'"}',
    b'["files"]',
])
def test_what_is_not_a_manifest_of_rising_paths_has_no_entries(body):
    assert tree_blobs.tree_of(body) is None


def test_a_manifest_written_another_way_is_not_exact():
    entries = library(3)
    spaced = json.dumps({"files": [{"path": path, "sha256": sha} for path, sha in sorted(entries.items())]}).encode()
    upper = manifest(entries).replace(digest("0:0").encode(), digest("0:0").upper().encode())
    for body in (spaced, upper):
        tree = tree_blobs.tree_of(body) if body.startswith(tree_blobs.PREFIX) else None
        assert tree is None or not tree_blobs.exact(tree, body)


@pytest.mark.parametrize("same_paths", [True, False])
def test_a_difference_applied_to_its_base_gives_the_manifest(same_paths):
    base_entries = library(3000)
    if same_paths:
        entries = dict(base_entries)
        for path in random.Random(3).sample(sorted(entries), 700):
            entries[path] = digest("new:" + path)
        differing = 700
    else:
        entries = changed(base_entries, 40, seed=5)
        differing = 40 + 2 + 2
    base, tree = tree_blobs.tree_of(manifest(base_entries)), tree_blobs.tree_of(manifest(entries))
    found = tree_blobs.difference(base, tree, 5000)
    assert found is not None
    removed, positions = found
    assert len(removed) + len(positions) <= differing  # A removed path may be one of the changed ones.
    assert len(removed) == (0 if same_paths else 2)
    pairs = [(tree.paths[index], tree.digests[32 * index:32 * index + 32]) for index in positions]
    assert tree_blobs.apply(base, removed, pairs) == tree
    assert tree_blobs.difference(base, tree, len(removed) + len(positions) - 1) is None
    assert tree_blobs.difference(base, base, 0) == ([], [])


def test_a_difference_from_or_to_an_empty_tree():
    empty, tree = tree_blobs.tree_of(manifest({})), tree_blobs.tree_of(manifest(library(5)))
    removed, positions = tree_blobs.difference(empty, tree, 10)
    assert removed == [] and positions == [0, 1, 2, 3, 4]
    pairs = [(tree.paths[index], tree.digests[32 * index:32 * index + 32]) for index in positions]
    assert tree_blobs.apply(empty, removed, pairs) == tree
    removed, positions = tree_blobs.difference(tree, empty, 10)
    assert sorted(removed) == sorted(tree.paths) and positions == []
    assert tree_blobs.apply(tree, removed, []) == empty
    with pytest.raises(tree_blobs.PackedError):
        tree_blobs.apply(empty, ["absent"], [])


def test_without_the_switch_a_manifest_is_stored_as_before(store):
    body = manifest(library())
    sha = store.put(body)
    assert plain_file(store, sha).read_bytes() == body and not packed_file(store, sha).exists()
    assert store.has(sha) and store.size(sha) == len(body) and store.get(sha) == body and store.read(sha) == body


def test_the_store_packs_the_manifests_it_writes_while_the_switch_stands(packing):
    store = packing
    first, second = library(), changed(library(), 9, seed=1)
    one, two = store.put(manifest(first)), store.put(manifest(second))
    assert not plain_file(store, one).exists() and not plain_file(store, two).exists()
    assert tree_blobs.header(packed_file(store, one)) == {"base": None, "bytes": len(manifest(first)), "files": 4000}
    assert tree_blobs.header(packed_file(store, two)) == {
        "base": one, "bytes": len(manifest(second)), "files": 4000}
    assert packed_file(store, one).stat().st_size < len(manifest(first)) / 2
    assert packed_file(store, two).stat().st_size < 2000
    assert tree_blobs.bases(store.root) == [one]
    for sha, entries in ((one, first), (two, second)):
        body = manifest(entries)
        assert store.has(sha) and store.size(sha) == len(body)
        assert store.get(sha) == body and store.read(sha) == body
        assert store.get_json(sha) == json.loads(body)
    assert store.put(manifest(second)) == two  # Stored already: nothing is written again.
    assert not plain_file(store, two).exists()
    # Another process has parsed no base yet.
    tree_blobs.TREES.clear()
    assert BlobStore(store.root).get(two) == manifest(second)


def test_small_manifests_and_other_blobs_stay_plain(packing):
    store = packing
    small, other = manifest(library(20)), b"x" * (2 * tree_blobs.PACK_FROM_BYTES)
    for body in (small, other):
        sha = store.put(body)
        assert plain_file(store, sha).read_bytes() == body and not packed_file(store, sha).exists()


def test_a_large_blob_that_only_begins_as_a_manifest_is_stored_compressed_whole(packing):
    store = packing
    entries = library()
    spaced = b'{"files":[' + b" " * 10 + manifest(entries)[len(tree_blobs.PREFIX):]
    upper = manifest(entries).replace(digest("0:7").encode(), digest("0:7").upper().encode())
    broken = manifest(entries)[:-40]
    for body in (spaced, upper, broken):
        sha = store.put(body)
        assert not plain_file(store, sha).exists()
        assert tree_blobs.header(packed_file(store, sha)) == {"base": None, "bytes": len(body), "files": -1}
        assert store.get(sha) == body and store.size(sha) == len(body)
    assert tree_blobs.bases(store.root) == []  # None of them serves as a base.


def test_a_manifest_far_from_every_base_is_stored_whole_and_becomes_the_newest_base(packing, monkeypatch):
    store = packing
    monkeypatch.setattr(tree_blobs, "DIFFERENCE_ENTRIES", 30)
    monkeypatch.setattr(tree_blobs, "BASES_KEPT", 2)
    first = store.put(manifest(library(seed=0)))
    second = store.put(manifest(library(seed=1)))  # Every hash differs.
    assert tree_blobs.header(packed_file(store, second))["base"] is None
    assert tree_blobs.bases(store.root) == [second, first]
    near_first = store.put(manifest(changed(library(seed=0), 5, seed=2)))
    assert tree_blobs.header(packed_file(store, near_first))["base"] == first  # Not only the newest is tried.
    third = store.put(manifest(library(seed=2)))
    assert tree_blobs.bases(store.root) == [third, second]
    # A base that left the list still serves the differences that rest on it.
    tree_blobs.TREES.clear()
    assert store.get(near_first) == manifest(changed(library(seed=0), 5, seed=2))


def test_the_nearest_recent_base_is_taken(packing, monkeypatch):
    store = packing
    entries = library()
    monkeypatch.setattr(tree_blobs, "DIFFERENCE_ENTRIES", 10)
    old = store.put(manifest(entries))
    newer_entries = changed(entries, 60, seed=4)
    newer = store.put(manifest(newer_entries))  # 64 entries from the first: whole, the newest base.
    assert tree_blobs.bases(store.root) == [newer, old]
    monkeypatch.setattr(tree_blobs, "DIFFERENCE_ENTRIES", 500)
    near_old = manifest(changed(entries, 3, seed=9))
    monkeypatch.setattr(tree_blobs, "NEAR_ENTRIES", 0)
    assert tree_blobs.header(packed_file(store, store.put(near_old)))["base"] == old
    # A base near enough ends the search.
    monkeypatch.setattr(tree_blobs, "NEAR_ENTRIES", 500)
    other = manifest(changed(entries, 4, seed=11))
    assert tree_blobs.header(packed_file(store, store.put(other)))["base"] == newer
    assert store.get(store.put(other)) == other


def test_a_packed_manifest_that_no_longer_gives_its_bytes_is_an_integrity_failure(packing):
    store = packing
    first, second = manifest(library()), manifest(changed(library(), 4, seed=1))
    one, two = store.put(first), store.put(second)
    kept = packed_file(store, one).read_bytes()
    # The base holds another manifest.
    packed_file(store, one).write_bytes(tree_blobs.pack_whole(manifest(library(seed=3)), 4000))
    tree_blobs.TREES.clear()
    with pytest.raises(ValueError):
        store.get(two)
    with pytest.raises(ValueError, match="Blob integrity failure"):
        store.get(one)
    # The base is gone.
    packed_file(store, one).unlink()
    with pytest.raises(ValueError, match="Blob integrity failure"):
        store.get(two)
    # The base is back, the difference is cut short.
    packed_file(store, one).write_bytes(kept)
    assert store.get(two) == second
    packed_file(store, two).write_bytes(packed_file(store, two).read_bytes()[:-5])
    with pytest.raises(ValueError):
        store.read(two)
    packed_file(store, two).write_bytes(b"not a packed manifest")
    with pytest.raises(ValueError):
        store.get(two)
    with pytest.raises(FileNotFoundError):
        store.get(digest("never stored"))


def test_stored_manifests_are_packed_and_unpacked_again(store):
    bodies = [manifest(library())]
    for step in range(1, 5):
        bodies.append(manifest(changed(library(), 3 * step, seed=step)))
    small, other = store.put(manifest(library(10))), store.put(b"y" * (2 * tree_blobs.PACK_FROM_BYTES))
    names = [store.put(body) for body in bodies]
    for age, sha in enumerate(reversed(names)):
        stamp = 1_700_000_000 - 100 * age
        os.utime(plain_file(store, sha), (stamp, stamp))
    times = {sha: plain_file(store, sha).stat().st_mtime_ns for sha in names}
    before = store.packing_status()
    assert before == {"packing": False, "bases": [], "plain": {"manifests": 5, "bytes": sum(map(len, bodies))},
                      "packed": {"manifests": 0, "whole": 0, "differences": 0, "unreadable": 0,
                                 "stored_bytes": 0, "bytes": 0}}
    progress = []
    counts = store.pack_stored(limit=2, report=progress.append)
    assert (counts["found"], counts["packed"], counts["whole"], counts["left"]) == (5, 2, 1, 3)
    counts = store.pack_stored()  # The second run rests on the first run's base.
    assert (counts["found"], counts["packed"], counts["whole"], counts["left"]) == (3, 3, 0, 0)
    assert counts["damaged"] == counts["refused"] == 0 and counts["bytes_after"] < counts["bytes_before"] / 50
    assert tree_blobs.bases(store.root) == []  # The store's own recent bases are not the conversion's.
    assert tree_blobs.bases(store.root, tree_blobs.STORED_BASES) == [names[0]]
    for sha, body in zip(names, bodies):
        assert not plain_file(store, sha).exists() and packed_file(store, sha).stat().st_mtime_ns == times[sha]
        assert store.get(sha) == body and store.size(sha) == len(body)
    assert plain_file(store, small).exists() and plain_file(store, other).exists()
    status = store.packing_status()
    assert status["plain"] == {"manifests": 0, "bytes": 0}
    assert (status["packed"]["manifests"], status["packed"]["whole"], status["packed"]["differences"]) == (5, 1, 4)
    assert status["packed"]["bytes"] == sum(map(len, bodies)) and status["packed"]["stored_bytes"] < len(bodies[0])
    assert store.pack_stored()["found"] == 0

    tree_blobs.set_packing(store.root, True)
    with pytest.raises(ValueError, match="turn that off"):
        store.unpack_stored()
    tree_blobs.set_packing(store.root, False)
    tree_blobs.TREES.clear()
    counts = store.unpack_stored(limit=1)
    assert (counts["found"], counts["unpacked"], counts["left"]) == (5, 1, 4)
    # The differences go first: the manifest they rest on stays packed until they are all plain.
    assert plain_file(store, names[1]).read_bytes() == bodies[1] and not packed_file(store, names[1]).exists()
    assert tree_blobs.header(packed_file(store, names[0]))["base"] is None and not plain_file(store, names[0]).exists()
    tree_blobs.TREES.clear()
    assert store.get(names[3]) == bodies[3]
    counts = store.unpack_stored()
    assert (counts["unpacked"], counts["left"], counts["damaged"]) == (4, 0, 0)
    for sha, body in zip(names, bodies):
        assert plain_file(store, sha).read_bytes() == body and not packed_file(store, sha).exists()
        assert plain_file(store, sha).stat().st_mtime_ns == times[sha]
    assert store.packing_status()["packed"]["manifests"] == 0


def test_a_conversion_keeps_what_it_cannot_vouch_for(store):
    good, interrupted = manifest(library()), manifest(changed(library(), 2, seed=1))
    one, two = store.put(good), store.put(interrupted)
    # A stored manifest whose bytes are no longer its name's is left alone.
    damaged = digest("damaged")
    plain_file(store, damaged).parent.mkdir(parents=True, exist_ok=True)
    plain_file(store, damaged).write_bytes(manifest(library(seed=8)))
    # An interrupted run left a packed file beside the plain one; and a useless packed file.
    packed_file(store, two).write_bytes(tree_blobs.pack_whole(interrupted, 4000))
    packed_file(store, one).write_bytes(b"cut short")
    counts = store.pack_stored()
    assert (counts["found"], counts["packed"], counts["damaged"], counts["refused"], counts["left"]) == (3, 2, 1, 0, 0)
    assert plain_file(store, damaged).exists() and not packed_file(store, damaged).exists()
    assert not plain_file(store, one).exists() and not plain_file(store, two).exists()
    assert store.get(one) == good and store.get(two) == interrupted


def test_a_read_finds_a_manifest_that_changes_form_under_it(packing, monkeypatch):
    store = packing
    body = manifest(library())
    sha = store.put(body)
    tree_blobs.set_packing(store.root, False)
    real = tree_blobs.unpack
    ran = []

    def unpacked_meanwhile(data):
        # The conversion back runs between the reader's two looks: the packed file is gone.
        if not ran:
            ran.append(True)
            store.unpack_stored()
            raise FileNotFoundError(packed_file(store, sha))
        return real(data)

    monkeypatch.setattr(tree_blobs, "unpack", unpacked_meanwhile)
    assert store.get(sha) == body and plain_file(store, sha).exists()


def difference_file(base_body: bytes, body: bytes) -> bytes:
    """The packed file of `body` as its difference from the manifest `base_body`, however far."""
    base, tree = tree_blobs.tree_of(base_body), tree_blobs.tree_of(body)
    removed, moved = tree_blobs.difference(base, tree, 10 ** 9)
    return tree_blobs.pack_difference(len(body), hashlib.sha256(base_body).hexdigest(), tree, removed, moved)


def test_a_packed_file_is_never_replaced_by_another(packing, monkeypatch):
    store = packing
    entries = library()
    first = manifest(entries)
    base = store.put(first)
    # Another writer stored the manifest whole meanwhile: this one's difference is dropped.
    near = manifest(changed(entries, 3, seed=1))
    sha = hashlib.sha256(near).hexdigest()
    packed_file(store, sha).parent.mkdir(parents=True, exist_ok=True)
    packed_file(store, sha).write_bytes(tree_blobs.pack_whole(near, len(json.loads(near)["files"])))
    kept = packed_file(store, sha).read_bytes()
    assert store.pack(sha, near) is None and packed_file(store, sha).read_bytes() == kept
    # Another writer stored it as a difference: this one's whole file is dropped, and the manifest
    # is not listed as a base, which it is not.
    monkeypatch.setattr(tree_blobs, "DIFFERENCE_ENTRIES", 0)
    other = manifest(changed(entries, 4, seed=2))
    sha = hashlib.sha256(other).hexdigest()
    packed_file(store, sha).parent.mkdir(parents=True, exist_ok=True)
    packed_file(store, sha).write_bytes(difference_file(first, other))
    kept = packed_file(store, sha).read_bytes()
    assert store.pack(sha, other) == base and packed_file(store, sha).read_bytes() == kept
    assert tree_blobs.bases(store.root) == [base]
    assert store.get(sha) == other
    assert not [name for name in os.listdir(packed_file(store, sha).parent) if name.startswith("tmp")]


def test_a_read_follows_a_base_that_is_a_difference_by_now_and_refuses_a_circle(store):
    entries = library()
    one, two, three = manifest(entries), manifest(changed(entries, 3, seed=1)), manifest(changed(entries, 5, seed=2))
    first, second, third = (hashlib.sha256(body).hexdigest() for body in (one, two, three))
    for sha in (first, second, third):
        packed_file(store, sha).parent.mkdir(parents=True, exist_ok=True)
    packed_file(store, first).write_bytes(tree_blobs.pack_whole(one, len(entries)))
    packed_file(store, second).write_bytes(difference_file(one, two))
    packed_file(store, third).write_bytes(difference_file(two, three))  # Rests on a difference.
    assert store.get(third) == three and store.read(second) == two
    # The base as a plain file, the difference still packed.
    tree_blobs.TREES.clear()
    plain_file(store, second).write_bytes(two)
    packed_file(store, second).unlink()
    assert store.get(third) == three
    # Two that rest on each other are refused, not followed for ever.
    tree_blobs.TREES.clear()
    plain_file(store, second).unlink()
    packed_file(store, second).write_bytes(difference_file(three, two))
    with pytest.raises(ValueError, match="too deep"):
        store.get(third)
    with pytest.raises(ValueError, match="too deep"):
        store.read(second)
    assert store.get(first) == one


def test_packing_again_after_an_unpacking_rests_no_difference_on_a_difference(store, monkeypatch):
    bodies = [manifest(library())]
    for step in range(1, 7):
        bodies.append(manifest(changed(library(), 2 * step, seed=step)))
    names = [store.put(body) for body in bodies]
    for age, sha in enumerate(reversed(names)):
        stamp = 1_700_000_000 - 100 * age
        os.utime(plain_file(store, sha), (stamp, stamp))
    # Every manifest whole, so the conversion's list of recent bases names all of them.
    monkeypatch.setattr(tree_blobs, "DIFFERENCE_ENTRIES", 0)
    assert store.pack_stored()["whole"] == 7
    assert sorted(tree_blobs.bases(store.root, tree_blobs.STORED_BASES)) == sorted(names)
    assert store.unpack_stored()["unpacked"] == 7
    # The list still names them, plain now, and this process still holds their entries.
    monkeypatch.setattr(tree_blobs, "DIFFERENCE_ENTRIES", 500)
    counts = store.pack_stored()
    assert (counts["packed"], counts["whole"], counts["refused"]) == (7, 1, 0)
    headers = {sha: tree_blobs.header(packed_file(store, sha)) for sha in names}
    for value in headers.values():
        assert value["base"] is None or headers[value["base"]]["base"] is None
    tree_blobs.TREES.clear()
    fresh = BlobStore(store.root)
    for sha, body in zip(names, bodies):
        assert fresh.get(sha) == body


def test_one_conversion_of_a_store_runs_at_a_time(store):
    store.put(manifest(library()))
    with store._converting():
        with pytest.raises(ValueError, match="Another conversion"):
            store.pack_stored()
        with pytest.raises(ValueError, match="Another conversion"):
            BlobStore(store.root).unpack_stored()
    assert store.pack_stored()["packed"] == 1
    assert store.unpack_stored()["unpacked"] == 1


def test_a_snapshot_taken_while_the_store_packs_is_read_as_any_other(tmp_path, monkeypatch):
    monkeypatch.setattr(tree_blobs, "PACK_FROM_BYTES", 64)
    store = BlobStore(tmp_path / "objects")
    tree_blobs.set_packing(store.root, True)
    source = tmp_path / "source"
    (source / "Library").mkdir(parents=True)
    for index in range(6):
        (source / "Library" / f"Module{index}.lean").write_text(f"theorem t{index} : True := trivial\n", encoding="utf-8")
    first = store.snapshot(source)
    (source / "Library" / "Module3.lean").write_text("theorem changed : True := trivial\n", encoding="utf-8")
    second = store.snapshot(source, exact=True)
    assert tree_blobs.header(packed_file(store, first))["base"] is None
    assert tree_blobs.header(packed_file(store, second))["base"] == first
    entries = read_snapshot(store, second)
    assert [item["path"] for item in entries] == [f"Library/Module{index}.lean" for index in range(6)]
    assert read_snapshot(store, second) == entries  # The accepted list is found again without a plain file.
    target = tmp_path / "restored"
    store.restore(second, target)
    assert (target / "Library" / "Module3.lean").read_text(encoding="utf-8") == "theorem changed : True := trivial\n"
    store.restore(first, tmp_path / "earlier")
    assert (tmp_path / "earlier" / "Library" / "Module3.lean").read_text(encoding="utf-8").startswith("theorem t3")


def test_git_gets_a_blob_that_may_be_packed_from_its_bytes(tmp_path, monkeypatch):
    monkeypatch.setattr(tree_blobs, "PACK_FROM_BYTES", 64)
    store = BlobStore(tmp_path / "objects")
    tree_blobs.set_packing(store.root, True)
    packed = store.put(manifest(library(3)))
    whole = store.put(b'{"files":[' + b"0" * 100)
    plain = store.put(b"theorem t : True := trivial\n")
    assert packed_file(store, packed).exists() and packed_file(store, whole).exists()
    repository = RepositoryStore(tmp_path / "managed")
    repository.initialize(store)
    written = repository._write_blobs(store, [packed, whole, plain])
    for sha in (packed, whole, plain):
        oid, size = written[sha]
        assert size == store.size(sha)
        assert repository._git(["cat-file", "blob", oid], git_dir=repository.path) == store.get(sha)


def test_the_store_commands_work_on_the_store_beside_a_service(tmp_path):
    initialize(tmp_path, ProjectConfig())
    store = BlobStore(tmp_path / ".task-based" / "objects" / "sha256")
    bodies = [manifest(library()), manifest(changed(library(), 5, seed=1))]
    names = [store.put(body) for body in bodies]

    def run(*arguments):
        result = runner.invoke(app, ["--project", str(tmp_path), "store", *arguments])
        return result.exit_code, result.stdout

    code, output = run("status")
    assert code == 0 and json.loads(output)["plain"]["manifests"] == 2
    code, output = run("pack")
    assert code == 0, output
    assert {key: json.loads(output)[key] for key in ("packed", "whole", "left")} == {"packed": 2, "whole": 1, "left": 0}
    assert [store.get(sha) for sha in names] == bodies
    assert run("packing", "sometimes")[0] == 1
    code, output = run("packing", "on")
    assert code == 0 and json.loads(output) == {"packing": True} and tree_blobs.packing(store.root)
    assert run("unpack")[0] == 1  # Refused while the store packs.
    code, output = run("packing", "off")
    assert code == 0 and json.loads(output) == {"packing": False}
    code, output = run("unpack")
    assert code == 0 and json.loads(output)["unpacked"] == 2
    assert [plain_file(store, sha).read_bytes() for sha in names] == bodies
    code, output = run("status")
    assert code == 0 and json.loads(output)["packed"]["manifests"] == 0
