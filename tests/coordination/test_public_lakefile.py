"""The lakefile.toml of a Lean project's public tree: what it declares, and that Git sync publishes it."""
from __future__ import annotations

import json
import shutil
import tomllib

import pytest

from formal_geyser.bootstrap_pins import BASELINES, package_pins
from formal_geyser.coordination import public_lakefile
from formal_geyser.coordination.config import initialize
from formal_geyser.coordination.git_sync import GitSyncService
from formal_geyser.coordination.git_transport import GitSyncError
from formal_geyser.coordination.hub import Hub
from formal_geyser.coordination.models import GitSyncConfig, ProjectConfig, RepositoryConfig
from tests.coordination.test_git_sync import MemoryTransport, command, snapshot
from tests.coordination.test_git_transport import (  # noqa: F401  (fixtures)
    Project,
    manifest,
    remote,
    transport,
)

PINS = BASELINES[1].pins()
VENDORED = {"name": "weil-conjectures", "repository": "https://github.com/owner/weil-conjectures",
            "commit": "a" * 40, "roots": ["WeilConjectures", "WeilConjectures.Extra", "Comparator.Root"],
            "lean_options": {"pp.unicode.fun": True, "maxSynthPendingDepth": 3, "warn.sorry": False,
                             "weak.linter.style.header": False},
            "source_sha256": "b" * 64, "vendored": True}
FETCHED = {"name": "other", "repository": "https://github.com/owner/other", "commit": "c" * 40,
           "roots": ["Other.Root"]}


def read(body: bytes) -> dict:
    return tomllib.loads(body.decode("utf-8"))


def test_one_library_for_each_top_level_name_that_holds_lean_modules():
    paths = ["Langlands/A.lean", "Langlands/A.md", "Langlands/B/C.lean", "Copy.lean", "Copy/D.lean", "Only.lean",
             "notes/read.md", "lean-toolchain", "my-tools/X.lean"]
    body = public_lakefile.lakefile(paths, [], PINS, (), "Langlands-lib")
    value = read(body)
    assert value["name"] == "Langlands-lib"
    assert value["defaultTargets"] == ["Copy", "Langlands", "Only"]
    assert value["require"] == [{"name": "mathlib", "git": PINS["mathlib_repository"], "rev": PINS["mathlib_commit"]}]
    assert {library["name"]: library["globs"] for library in value["lean_lib"]} == {
        "Copy": ["Copy", "Copy.+"], "Langlands": ["Langlands.+"], "Only": ["Only"]}
    # A top-level name that is no Lean name is said, not declared.
    assert "my-tools" in body.decode("utf-8") and all(library["name"] != "my-tools" for library in value["lean_lib"])


def test_a_vendored_package_is_a_library_with_its_options_and_a_fetched_one_a_requirement():
    packages = package_pins([VENDORED, FETCHED])
    # Nothing known of the package's directory: its libraries are those of the pin's roots.
    value = read(public_lakefile.lakefile(["Lib/A.lean"], ["weil-conjectures"], PINS, packages, "FormalGeyser"))
    assert value["defaultTargets"] == ["Lib"]  # The packages are built on request.
    assert value["require"][1:] == [{"name": "other", "git": FETCHED["repository"], "rev": FETCHED["commit"]}]
    libraries = {library["name"]: library for library in value["lean_lib"]}
    assert set(libraries) == {"Lib", "WeilConjectures", "Comparator"}
    weil = libraries["WeilConjectures"]
    assert weil["srcDir"] == "external/weil-conjectures"
    assert weil["roots"] == ["WeilConjectures", "WeilConjectures.Extra"]
    # Lake reads nested tables of [leanOptions] as dotted option names.
    options = {"pp": {"unicode": {"fun": True}}, "maxSynthPendingDepth": 3,
               "warn": {"sorry": False}, "weak": {"linter": {"style": {"header": False}}}}
    assert weil["leanOptions"] == options
    assert libraries["Comparator"]["roots"] == ["Comparator.Root"]
    assert libraries["Comparator"]["leanOptions"] == options
    # With the directory known, one library for each name at its top that holds modules: the closure
    # of the roots may reach a module under a name no root has (here `Weil.Definitions`), and Lake
    # finds a module only in a library that claims its name.
    known = {"weil-conjectures": ["LICENSE", "Weil/", "WeilConjectures.lean", "WeilConjectures/"]}
    value = read(public_lakefile.lakefile(["Lib/A.lean"], known, PINS, packages, "FormalGeyser"))
    assert value["defaultTargets"] == ["Lib"]
    libraries = {library["name"]: library for library in value["lean_lib"]}
    assert set(libraries) == {"Lib", "Weil", "WeilConjectures"}
    assert libraries["Weil"] == {"name": "Weil", "srcDir": "external/weil-conjectures", "globs": ["Weil.+"],
                                 "leanOptions": options}
    assert libraries["WeilConjectures"] == {
        "name": "WeilConjectures", "srcDir": "external/weil-conjectures",
        "globs": ["WeilConjectures", "WeilConjectures.+"], "leanOptions": options}
    # A vendored package that is not in the published tree is not declared.
    absent = public_lakefile.lakefile(["Lib/A.lean"], [], PINS, packages, "FormalGeyser")
    assert [library["name"] for library in read(absent)["lean_lib"]] == ["Lib"]
    assert "weil-conjectures is not published" in absent.decode("utf-8")


def test_the_package_name_is_the_projects_when_lake_can_take_it_and_no_file_without_lean_modules():
    assert read(public_lakefile.lakefile(["A.lean"], [], PINS, (), "My project!"))["name"] == "Library"
    assert public_lakefile.lakefile(["notes/a.md", "lean-toolchain"], [], PINS, (), "x") is None


def test_the_generator_reads_the_instances_recorded_environment(tmp_path):
    assert public_lakefile.generator(tmp_path, "x") is None  # No record: nothing is generated.
    record = tmp_path / "initialization.json"
    record.write_text(json.dumps({"format": 1, "pins": {**PINS, "mathlib_commit": "0" * 40}}), encoding="utf-8")
    assert public_lakefile.generator(tmp_path, "x") is None  # Not a supported baseline.
    record.write_text(json.dumps({"format": 1, "pins": PINS, "packages": [VENDORED]}), encoding="utf-8")
    generated = public_lakefile.generator(tmp_path, "x")
    assert generated(["notes/a.md"], {}) == {}
    files = generated(["Lib/A.lean"], {"weil-conjectures": ["LICENSE", "Weil/", "WeilConjectures/"]})
    assert list(files) == ["lakefile.toml"]
    assert [library["name"] for library in read(files["lakefile.toml"])["lean_lib"]] == [
        "Lib", "Weil", "WeilConjectures"]


async def publish(transport, project, generated):  # noqa: F811  (the fixture's name, as an argument)
    async def prepared(commit):
        pass
    return await transport.publish_project(project.repository, project.base, "main", {"keep.md": b"a"}, None,
                                           "Publish\n", prepared, generated=generated)


@pytest.mark.skipif(shutil.which("git") is None, reason="Native Git is required")
async def test_generated_files_are_published_at_the_top_of_the_tree(transport, tmp_path):  # noqa: F811
    project = Project(tmp_path, {"source.md": b"Base.\n", "Lib/A.lean": b""})
    package = {"Extra/A.lean": b"import Other.B\n", "Other/B.lean": b"", "Extra.lean": b"import Extra.A\n",
               "LICENSE": b"License.\n"}
    project.repository.store_package(project.blobs, "Extra", manifest(project.blobs, package),
                                     "Vendored package Extra\n")
    seen = []

    def generated(paths, packages):
        seen.append((paths, packages))
        return {"lakefile.toml": b'name = "x"\n'}
    first = await publish(transport, project, generated)
    assert transport.files(first["head"]) == {
        "source.md": b"Base.\n", "Lib/A.lean": b"", "taskhub/keep.md": b"a", "lakefile.toml": b'name = "x"\n',
        **{f"external/Extra/{name}": body for name, body in package.items()}}
    # The generator is given the source's paths and, for each package, what its directory holds at its top.
    assert seen == [(["Lib/A.lean", "source.md"], {"Extra": ["Extra.lean", "Extra/", "LICENSE", "Other/"]})]
    for bad in ({"sub/lakefile.toml": b""}, {"taskhub": b""}, {"External": b""}, {"lakefile.toml": "text"}):
        with pytest.raises(GitSyncError, match="generated file"):
            await publish(transport, project, lambda paths, packages, bad=bad: bad)


@pytest.mark.skipif(shutil.which("git") is None, reason="Native Git is required")
async def test_a_name_the_reviewed_source_uses_stays_the_sources(transport, tmp_path):  # noqa: F811
    project = Project(tmp_path, {"Lakefile.toml": b"mine\n", "Lib/A.lean": b""})
    first = await publish(transport, project, lambda paths, packages: {"lakefile.toml": b"generated\n"})
    assert transport.files(first["head"]) == {"Lakefile.toml": b"mine\n", "Lib/A.lean": b"", "taskhub/keep.md": b"a"}


@pytest.mark.skipif(shutil.which("git") is None, reason="Native Git is required")
@pytest.mark.parametrize("recorded", [False, True])
async def test_a_lean_projects_sync_publishes_the_lakefile_of_its_recorded_environment(tmp_path, recorded):
    root = tmp_path / "lean-project"
    initialize(root, ProjectConfig(name="Example-lib", domain="lean", repository=RepositoryConfig(enabled=True),
                                   sync=GitSyncConfig(enabled=True, remote=str(tmp_path / "remote.git"))))
    hub = Hub(root)
    try:
        source = {"Fixture.lean": b"-- Synthetic source publication fixture only.\n",
                  "Fixture.md": b"Synthetic storage fixture; no mathematical claim is asserted.\n",
                  "Fixture/Part.lean": b"-- Synthetic.\n", "Fixture/Part.md": b"Synthetic.\n"}
        await command(hub, "repository.initialize", {"snapshot": snapshot(hub, source)})
        if recorded:
            (hub.state_dir / "initialization.json").write_text(
                json.dumps({"format": 1, "pins": PINS, "packages": []}), encoding="utf-8")
        memory = MemoryTransport()
        result = await GitSyncService(hub, transport=memory).once()
        assert result["state"] == "synced", result
        files = memory.files(result["main"]["head"])
        assert all(files[path] == body for path, body in source.items())
        if not recorded:  # Without a recorded Lean environment nothing is generated.
            assert "lakefile.toml" not in files
            return
        value = read(files["lakefile.toml"])
        assert value["name"] == "Example-lib" and value["defaultTargets"] == ["Fixture"]
        assert value["lean_lib"] == [{"name": "Fixture", "globs": ["Fixture", "Fixture.+"]}]
        assert value["require"] == [{"name": "mathlib", "git": PINS["mathlib_repository"],
                                     "rev": PINS["mathlib_commit"]}]
    finally:
        await hub.close()
