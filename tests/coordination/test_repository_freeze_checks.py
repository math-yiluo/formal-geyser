"""A freeze checks its file names once, and refuses what it refused when it checked them six times."""
from __future__ import annotations

import shutil
from collections import Counter

import pytest

from formal_geyser.coordination import repository as repository_module
from formal_geyser.coordination.repository import RepositoryError, RepositoryStore
from formal_geyser.coordination.storage import BlobStore

pytestmark = pytest.mark.skipif(shutil.which("git") is None, reason="Native Git is required")

FILES = {"Library/A.lean": b"def a := 1\n", "Library/A.md": b"One.\n", "Library/Deep/B.md": b"Two.\n",
         "notes/n.md": b"A note.\n"}


def manifest(blobs, files):
    return blobs.put_json({"files": [{"path": name, "sha256": blobs.put(body)} for name, body in sorted(files.items())]})


def prepared(tmp_path, name="state", files=FILES):
    blobs = BlobStore(tmp_path / name / "blobs")
    repository = RepositoryStore(tmp_path / name)
    base = repository.initialize(blobs, manifest(blobs, files))["head"]
    work = tmp_path / name / "integrator" / "work" / ".taskhub-integration" / "batch"
    repository.prepare(blobs, manifest(blobs, {**files, "Library/New.md": b"New.\n"}), base, work, ["Library/New.md"])
    return repository, blobs, work


def every_check(monkeypatch):
    """The checks as they ran before: every list and every name each time."""
    monkeypatch.setattr(RepositoryStore, "_name", lambda self, value: repository_module._relative(value))
    monkeypatch.setattr(RepositoryStore, "_file_names",
                        lambda self, values: repository_module._paths(values, max_files=self.max_files))


def add_to_index(repository, work, path, body=b"added\n"):
    sha = repository._hash_bytes(body, work / ".git")
    repository._git(["update-index", "--add", "--cacheinfo", f"100644,{sha},{path}"],
                    git_dir=work / ".git", workspace=work)


def test_a_freeze_checks_the_same_names_once(tmp_path, monkeypatch):
    repository, blobs, work = prepared(tmp_path)
    lists, names = [], Counter()
    paths, relative = repository_module._paths, repository_module._relative

    def counted_paths(values, **limits):
        lists.append(sorted(values))
        return paths(values, **limits)

    def counted_relative(value):
        names[value] += 1
        return relative(value)
    monkeypatch.setattr(repository_module, "_paths", counted_paths)
    monkeypatch.setattr(repository_module, "_relative", counted_relative)
    final = repository.finalize(work, blobs)
    tracked = sorted([*FILES, "Library/New.md"])
    assert [item["path"] for item in final["files"]] == tracked
    assert lists == [tracked]  # Before: six times.
    # Each file name once as Git's output is read and once inside that one list check; each folder once.
    assert {name: names[name] for name in tracked} == dict.fromkeys(tracked, 2)
    assert {name: names[name] for name in ("Library", "Library/Deep", "notes")} == {
        "Library": 1, "Library/Deep": 1, "notes": 1}
    assert repository._checked is None
    # Outside a freeze nothing is remembered: every call checks.
    lists.clear()
    repository.status(work)
    repository.resolve(work, ["notes/n.md"])
    assert len(lists) >= 3


def test_a_freeze_is_the_same_with_and_without_remembered_checks(tmp_path, monkeypatch):
    repository, blobs, work = prepared(tmp_path, "remembered")
    (work / "notes" / "n.md").write_bytes(b"An edited note.\n")
    (work / "Library" / "A.md").unlink()
    remembered = repository.finalize(work, blobs)
    assert repository.finalize(work, blobs) == remembered
    every_check(monkeypatch)
    repository, blobs, work = prepared(tmp_path, "plain")
    (work / "notes" / "n.md").write_bytes(b"An edited note.\n")
    (work / "Library" / "A.md").unlink()
    plain = repository.finalize(work, blobs)
    assert plain == remembered
    assert sorted(plain["changed_paths"]) == ["Library/A.md", "Library/New.md", "notes/n.md"]


def test_a_freeze_that_drops_a_file_checks_each_list_once(tmp_path, monkeypatch):
    repository, blobs, work = prepared(tmp_path)
    (work / "Library" / "A.md").unlink()  # The index names it; the frozen tree does not.
    lists = []
    paths = repository_module._paths
    monkeypatch.setattr(repository_module, "_paths",
                        lambda values, **limits: (lists.append(sorted(values)), paths(values, **limits))[1])
    final = repository.finalize(work, blobs)
    tracked = sorted([*FILES, "Library/New.md"])
    assert lists == [tracked, [name for name in tracked if name != "Library/A.md"]]
    assert [item["path"] for item in final["files"]] == lists[1]


@pytest.mark.parametrize("remember", [True, False])
@pytest.mark.parametrize("path,message", [
    ("nul.txt", "Invalid integration index"),
    ("trailing.", "Invalid integration index"),
    ("a:b", "Invalid integration index"),
    ("drafts/idea.md", "Invalid integration index"),
    ("Graphs/g.json", "Invalid integration index"),
    ("nested/.gitattributes", "Invalid integration index"),
    ("nested/.PRIVATE/notes.md", "Invalid integration index"),
    ("library/A.lean", "Portable names forbid case collisions"),
    ("NOTES/other.md", "Portable names forbid case collisions"),
])
def test_a_freeze_refuses_every_name_it_refused(tmp_path, monkeypatch, remember, path, message):
    if not remember:
        every_check(monkeypatch)
    repository, blobs, work = prepared(tmp_path)
    try:
        add_to_index(repository, work, path)
    except RepositoryError:
        pytest.skip("Git itself refuses this name in an index")
    with pytest.raises(RepositoryError) as refused:
        repository.finalize(work, blobs)
    assert type(refused.value) is RepositoryError and str(refused.value) == message
    assert repository._checked is None
    with pytest.raises(RepositoryError) as again:  # A second freeze starts with nothing remembered.
        repository.finalize(work, blobs)
    assert str(again.value) == message


@pytest.mark.parametrize("remember", [True, False])
def test_an_index_that_changes_during_a_freeze_is_checked_again(tmp_path, monkeypatch, remember):
    if not remember:
        every_check(monkeypatch)
    repository, blobs, work = prepared(tmp_path)
    working_bytes = repository._working_bytes
    calls = []

    def changing(workspace, paths):
        result = working_bytes(workspace, paths)
        if not calls:  # After the first check of the index, before the freeze reads it again.
            add_to_index(repository, work, "library/a.md")
        calls.append(len(paths))
        return result
    monkeypatch.setattr(repository, "_working_bytes", changing)
    with pytest.raises(RepositoryError, match="Portable names forbid case collisions"):
        repository.finalize(work, blobs)
    assert len(calls) == 1


def test_a_list_with_a_repeated_name_is_never_taken_for_the_checked_one(tmp_path):
    repository = RepositoryStore(tmp_path / "state")
    repository._checked = repository_module._CheckedNames()
    assert repository._file_names(["a", "b"]) == ["a", "b"]
    assert repository._file_names(["b", "a"]) == ["a", "b"]  # The same names in another order.
    with pytest.raises(RepositoryError, match="Duplicate repository path"):
        repository._file_names(["a", "a"])
    with pytest.raises(RepositoryError, match="Portable names forbid case collisions"):
        repository._file_names(["a", "A"])
    with pytest.raises(RepositoryError, match="bounded list"):
        repository._file_names(("a", "b"))  # type: ignore[arg-type]
    assert repository._file_names(["a", "b", "c"]) == ["a", "b", "c"]
    assert repository._file_names(["a", "b"]) == ["a", "b"]
    with pytest.raises(RepositoryError, match="Unsafe repository path"):
        repository._name(".git")
    assert repository._name("c") == "c" and ".git" not in repository._checked.names
