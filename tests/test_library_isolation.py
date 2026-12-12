"""The service checks library integrity in a child process, with the same exact rules."""
import asyncio
import os
from pathlib import Path

import pytest

from formal_geyser import registry, tooling
from formal_geyser.coordination.storage import BlobStore
from formal_geyser.registry import (
    EnvironmentUnavailable,
    RegistryError,
    check_library,
    library_key,
    library_manifest,
)
from formal_geyser.schemas import EnvironmentRecord, LibraryRoot
from formal_geyser.tooling import (
    LeanTooling,
    validate_libraries_isolated,
    validate_library_isolated,
)
from tests.test_library_hashing import make_library


@pytest.fixture
def library(tmp_path):
    root = make_library(tmp_path, count=6)
    blobs = BlobStore(tmp_path / "blobs")
    return root, blobs, blobs.put_json(library_manifest(root))


@pytest.fixture
def three(tmp_path):
    """Three libraries of one blob store, each a location and the hash of its manifest."""
    blobs = BlobStore(tmp_path / "blobs")
    libraries = []
    for count, name in enumerate(("first", "second", "third"), start=3):
        (tmp_path / name).mkdir()
        root = make_library(tmp_path / name, count=count)
        libraries.append((str(root), blobs.put_json(library_manifest(root))))
    return blobs, libraries


def recorded(monkeypatch):
    """What each child answered: its process and, in `libraries`, each library it was asked for."""
    responses = []
    original = tooling._run_library_check

    async def run(request):
        responses.append(await original(request))
        return responses[-1]
    monkeypatch.setattr(tooling, "_run_library_check", run)
    return responses


def rehashed(response):
    return [answer.get("rehashed") for answer in response["libraries"]]


def environment_of(proof_case, libraries):
    hub, _, _ = proof_case
    return EnvironmentRecord.model_validate(hub.artifacts["environment-1"]["data"]).model_copy(update={
        "library_roots": [LibraryRoot(path=location, manifest_sha256=sha) for location, sha in libraries]})


async def test_every_byte_is_hashed_in_another_process(library, monkeypatch):
    root, blobs, sha = library
    responses = recorded(monkeypatch)

    def no_service_threads(*_, **__):
        raise AssertionError("Library bytes were hashed on the service's own threads")
    monkeypatch.setattr(registry, "ThreadPoolExecutor", no_service_threads)
    assert await validate_library_isolated(blobs, str(root), sha) == root.resolve()
    assert rehashed(responses[0]) == [True] and responses[0]["pid"] != os.getpid()


async def test_a_changed_library_is_reported_by_the_child(library):
    root, blobs, sha = library
    (root / "file003.olean").write_bytes(b"changed library content")
    with pytest.raises(RegistryError, match="has changed"):
        await validate_library_isolated(blobs, str(root), sha)


async def test_an_unchanged_library_is_reused_only_when_requested(library, monkeypatch):
    root, blobs, sha = library
    responses = recorded(monkeypatch)
    for reuse in (True, True, False):
        await validate_library_isolated(blobs, str(root), sha, reuse_unchanged=reuse)
    assert [rehashed(response) for response in responses] == [[True], [False], [True]]
    (root / "file001.olean").write_bytes(b"a visibly different library file")
    with pytest.raises(RegistryError, match="has changed"):
        await validate_library_isolated(blobs, str(root), sha, reuse_unchanged=True)


async def test_an_incomplete_check_is_unavailable_not_a_verdict(library, tmp_path, proof_case):
    root, _, sha = library
    elsewhere = BlobStore(tmp_path / "other-blobs")  # The child cannot read the manifest.
    with pytest.raises(RegistryError, match="did not complete"):
        await validate_library_isolated(elsewhere, str(root), sha)
    with pytest.raises(EnvironmentUnavailable):
        await LeanTooling(environment_of(proof_case, [(str(root), sha)]), elsewhere).library_paths()


async def test_one_child_answers_for_each_library_as_a_child_of_its_own_does(three):
    blobs, libraries = three
    (Path(libraries[1][0]) / "file001.olean").write_bytes(b"a visibly different library file")
    asked = [*libraries, (libraries[2][0], "0" * 64)]  # The last one's manifest is not in the store.

    def request(location, sha, digest=None):
        return {"location": location, "manifest_sha256": sha, "reuse_digest": digest}
    together = await tooling._run_library_check({
        "blobs": str(blobs.root), "libraries": [request(*item) for item in asked]})
    # A request for one library, as a service started from the earlier code still sends it.
    alone = [await tooling._run_library_check({"blobs": str(blobs.root), **request(*item)}) for item in asked]
    assert len({together["pid"], os.getpid(), *(answer.pop("pid") for answer in alone)}) == 6
    assert together["libraries"] == alone
    assert [answer["ok"] for answer in alone] == [True, False, True, False]
    assert alone[1]["error"] == "Registered library file has changed"
    assert alone[3]["error"].startswith("The library integrity check did not complete: ")
    for (location, sha), answer in zip(asked, alone):
        if answer["ok"]:  # And as the check in this process finds it.
            assert check_library(blobs, location, sha) == (Path(answer["root"]), answer["digest"], True)
    again = await tooling._run_library_check({"blobs": str(blobs.root), "libraries": [
        request(*item, answer.get("digest")) for item, answer in zip(asked, alone)]})
    assert rehashed(again) == [False, None, False, None]
    assert [answer.get("digest") for answer in again["libraries"]] == [answer.get("digest") for answer in alone]


async def test_a_failing_library_is_named_and_the_others_keep_their_digests(three, monkeypatch):
    blobs, libraries = three
    roots = [Path(location).resolve() for location, _ in libraries]
    responses = recorded(monkeypatch)
    (roots[1] / "file001.olean").write_bytes(b"a visibly different library file")
    # The libraries that pass are re-hashed once, though the check they passed in failed.
    for expected in ([True, None, True], [False, None, False]):
        with pytest.raises(RegistryError, match="has changed") as refused:
            await validate_libraries_isolated(blobs, libraries, reuse_unchanged=True)
        assert libraries[1][0] in str(refused.value) and libraries[0][0] not in str(refused.value)
        assert rehashed(responses[-1]) == expected
    assert library_key(*libraries[1]) not in tooling._VERIFIED_LIBRARY_DIGESTS
    # Each digest is under its library's own key: a check of one alone reuses it.
    assert await validate_library_isolated(blobs, *libraries[2], reuse_unchanged=True) == roots[2]
    assert len(responses) == 3 and rehashed(responses[-1]) == [False]
    assert await validate_libraries_isolated(blobs, [], reuse_unchanged=True) == [] and len(responses) == 3


async def test_a_child_that_does_not_answer_for_each_library_is_no_verdict(three, monkeypatch):
    blobs, libraries = three
    passed = {"ok": True, "root": libraries[0][0], "digest": "identities", "rehashed": True}
    response = {"pid": 1}

    async def run(_request):
        return response
    monkeypatch.setattr(tooling, "_run_library_check", run)
    for answers in (None, [passed], [passed, passed, {"ok": True}], [passed, passed, "passed"]):
        response["libraries"] = answers
        with pytest.raises(RegistryError, match="did not complete"):
            await validate_libraries_isolated(blobs, libraries, reuse_unchanged=True)
    assert not any(library_key(*item) in tooling._VERIFIED_LIBRARY_DIGESTS for item in libraries)


async def test_concurrent_checks_of_the_same_libraries_share_one_child(three, monkeypatch):
    blobs, libraries = three
    roots = [Path(location).resolve() for location, _ in libraries]
    started, release = asyncio.Event(), asyncio.Event()
    requests = []

    async def run(request):
        requests.append(request)
        started.set()
        await release.wait()
        return {"pid": 1, "libraries": [
            {"ok": True, "root": str(Path(item["location"]).resolve()), "digest": "identities", "rehashed": True}
            for item in request["libraries"]]}
    monkeypatch.setattr(tooling, "_run_library_check", run)
    checks = [asyncio.create_task(validate_libraries_isolated(blobs, libraries, reuse_unchanged=True))
              for _ in range(3)]
    await started.wait()
    await asyncio.sleep(0)
    checks[0].cancel()  # One caller leaving does not stop the shared check.
    # Other libraries than those of the running check, here one of them alone, are another check.
    alone = asyncio.create_task(validate_library_isolated(blobs, *libraries[0], reuse_unchanged=True))
    await asyncio.sleep(0)
    release.set()
    assert await asyncio.gather(*checks[1:]) == [roots] * 2
    assert await alone == roots[0]
    assert [len(request["libraries"]) for request in requests] == [3, 1] and not tooling._LIBRARY_CHECKS
    assert await validate_libraries_isolated(blobs, libraries, reuse_unchanged=True) == roots
    assert len(requests) == 3  # A finished check is not reused as if it were still running.


async def test_validations_reuse_a_verified_library_until_a_file_changes(three, monkeypatch, proof_case):
    blobs, libraries = three
    roots = [Path(location).resolve() for location, _ in libraries]
    environment = environment_of(proof_case, libraries)
    responses = recorded(monkeypatch)
    for _ in range(2):
        assert await LeanTooling(environment, blobs).library_paths() == roots
    # One child for all the libraries of the environment, each time.
    assert [rehashed(response) for response in responses] == [[True] * 3, [False] * 3]
    (roots[2] / "file002.olean").write_bytes(b"a library file changed after verification")
    with pytest.raises(EnvironmentUnavailable, match="has changed") as refused:
        await LeanTooling(environment, blobs).library_paths()
    assert libraries[2][0] in str(refused.value)
    # The change was re-hashed and rejected; the unchanged libraries were not read again.
    assert len(responses) == 3 and rehashed(responses[-1]) == [False, False, None]
    assert not responses[-1]["libraries"][2]["ok"]
