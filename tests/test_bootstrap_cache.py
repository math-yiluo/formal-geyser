"""Pinned cache workflows with fake native commands; no network or Lean workload."""
from __future__ import annotations

import asyncio
import json
import os
from copy import deepcopy
from pathlib import Path

import pytest

from formal_geyser import bootstrap_cache as cache
from formal_geyser.bootstrap_pins import (
    BASELINES,
    DEFAULT_BASELINE,
    LEAN_TOOLCHAIN,
    PackagePin,
    closure_sha256,
)


class FakeCommands:
    """Synthetic external processes; production receipt/lock code remains active."""

    mathlib_init = False  # Also give the Mathlib root the module `Mathlib.Init`, as a compiled file.

    def __init__(self, root: Path, baseline=DEFAULT_BASELINE):
        self.root = root
        self.baseline = baseline
        # The files a pinned package's checkout holds, by package name.
        self.packages: dict[str, dict[str, str]] = {}
        self.package_builds = 0
        self.package_build_ok = True
        self.prefix = root / "installed-toolchain"
        self._toolchain(self.prefix)
        self.calls: list[dict] = []
        self.remotes: dict[str, str] = {}
        self.cached = True
        self.build_ok = True
        self.import_ok = True
        self.installed = True
        self.local_prefix: Path | None = None
        self.lean_hash = baseline.lean_commit
        self.gets = 0
        self.builds = 0
        self.fail_fetch_once = False
        self.mutate_manifest = False
        self.dirty = ""
        self.omit_outputs: set[str] = set()
        self.unused_packages: set[str] = set()
        self.manifest = {"version": "1.2.0", "packagesDir": ".lake/packages", "lakeDir": ".lake",
            "name": "mathlib", "fixedToolchain": True, "packages": [
                {"name": "batteries", "type": "git", "url": "https://github.com/leanprover-community/batteries",
                 "rev": "b" * 40, "inputRev": "main", "subDir": None},
                {"name": "Qq", "type": "git", "url": "https://github.com/leanprover-community/quote4",
                 "rev": "c" * 40, "inputRev": "master", "subDir": None}]}

    @staticmethod
    def _toolchain(prefix: Path):
        (prefix / "bin").mkdir(parents=True, exist_ok=True)
        for executable in ("lean", "lake"):
            (prefix / "bin" / executable).write_bytes(b"synthetic executable")

    @staticmethod
    def executable(name: str) -> str:
        return str(Path("/fixture") / name)

    def install(self, monkeypatch):
        monkeypatch.setattr(cache, "_run", self.run)
        monkeypatch.setattr(cache._Preparation, "executable", staticmethod(self.executable))

    def outputs(self, mathlib: Path):
        roots = [mathlib, *(mathlib / ".lake/packages" / item["name"] for item in self.manifest["packages"])]
        for index, root in enumerate(roots):
            if root.name in self.omit_outputs:
                continue
            output = root / ".lake/build/lib/lean"
            output.mkdir(parents=True, exist_ok=True)
            (output / ("Mathlib.olean" if index == 0 else root.name + ".olean")).write_bytes(b"synthetic verified olean")
            if index == 0 and (self.packages or self.mathlib_init):  # What the synthetic packages import of Mathlib.
                (output / "Mathlib").mkdir(exist_ok=True)
                (output / "Mathlib/Init.olean").write_bytes(b"synthetic verified olean")

    async def run(self, argv, *, cwd, env, stdin=None):
        self.calls.append({"argv": list(argv), "cwd": cwd, "env": dict(env), "stdin": stdin})
        name = Path(argv[0]).stem
        if name == "elan":
            if argv[1:3] == ["toolchain", "install"]:
                self.local_prefix = Path(env["ELAN_HOME"]) / "toolchains/pinned"
                self._toolchain(self.local_prefix)
                return cache._Result(0)
            assert argv[1:] == ["run", self.baseline.lean_toolchain, "lean", "--print-prefix"]
            prefix = self.local_prefix if env.get("ELAN_HOME", "").endswith("elan") else self.prefix if self.installed else None
            return cache._Result(0, str(prefix)) if prefix else cache._Result(1, stderr="not installed")
        if name == "lean":
            if argv[1:] == ["--githash"]:
                return cache._Result(0, self.lean_hash)
            # Mathlib by itself, and the roots of each package by themselves.
            assert argv[1:] == ["--stdin"] and stdin.startswith(b"import ")
            also = [line.removeprefix("import ") for line in stdin.decode().splitlines() if line != "import Mathlib"]
            assert not also or b"import Mathlib\n" not in stdin
            roots = [Path(path) for path in env["LEAN_PATH"].split(os.pathsep)]
            mathlib = roots[0].parents[3]
            required = [roots[0], *(mathlib / ".lake/packages" / item["name"] / ".lake/build/lib/lean"
                for item in self.manifest["packages"] if item["name"] not in self.unused_packages)]
            okay = self.import_ok and all(root in roots and root.is_dir() and any(root.rglob("*.olean"))
                                           for root in required)
            okay = okay and all(any((root / (module.replace(".", "/") + ".olean")).is_file() for root in roots)
                                for module in also)
            return cache._Result(0 if okay else 1, stderr="" if okay else "missing compiled module")
        if name == "lake":
            assert argv[1] == "--no-cache"
            if cwd.parent.name == "package-builds":
                assert argv[2] == "build" and all(item.startswith("+") and item.endswith(":olean") for item in argv[3:])
                assert not (cwd / "source" / "lakefile.toml").exists() and "LAKE_HOME" not in env
                self.package_builds += 1
                if self.package_build_ok:
                    for source in (cwd / "source").rglob("*.lean"):
                        output = (cwd / ".lake/build/lib/lean" / source.relative_to(cwd / "source")).with_suffix(".olean")
                        output.parent.mkdir(parents=True, exist_ok=True)
                        output.write_bytes(b"synthetic package olean")
                        # As Lake 4.35: a setup file for each module, which preparation removes.
                        setup = (cwd / ".lake/build/ir" / source.relative_to(cwd / "source")).with_suffix(".setup.json")
                        setup.parent.mkdir(parents=True, exist_ok=True)
                        setup.write_text("{}", encoding="utf-8")
                return cache._Result(0 if self.package_build_ok else 1,
                                     stderr="" if self.package_build_ok else "package build failed")
            if argv[2:] == ["exe", "cache", "get"]:
                self.gets += 1
                downloads = Path(env["MATHLIB_CACHE_DIR"])
                downloads.mkdir(parents=True, exist_ok=True)
                (downloads / "download.ltar").write_bytes(b"retained download")
                await asyncio.sleep(0.02)
                if self.cached:
                    self.outputs(cwd)
                if self.mutate_manifest:
                    value = json.loads((cwd / "lake-manifest.json").read_text())
                    value["packages"][0]["rev"] = "d" * 40
                    (cwd / "lake-manifest.json").write_text(json.dumps(value))
                return cache._Result(0 if self.cached else 1, stderr="" if self.cached else "cache download incomplete")
            assert argv[2:] == ["build", "+Mathlib:olean"]
            self.builds += 1
            if self.build_ok:
                self.outputs(cwd)
            return cache._Result(0 if self.build_ok else 1, stderr="" if self.build_ok else "build failed")
        assert name == "git"
        root = Path(argv[argv.index("-C") + 1])
        args = argv[argv.index("-C") + 2:]
        if args == ["init", "--quiet"]:
            (root / ".git").mkdir()
            (root / ".git/HEAD").write_text("ref: refs/heads/main\n")
        elif args == ["remote", "get-url", "origin"]:
            return cache._Result(0, self.remotes[str(root)]) if str(root) in self.remotes else cache._Result(2)
        elif args[:3] == ["remote", "add", "origin"]:
            self.remotes[str(root)] = args[3]
        elif args[0] == "rev-parse":
            head = (root / ".git/HEAD").read_text().strip()
            return cache._Result(0, head) if len(head) == 40 else cache._Result(128)
        elif args[:2] == ["cat-file", "-e"]:
            return cache._Result(0 if (root / ".git/fetched").exists() else 1)
        elif args[0] == "fetch":
            assert args[1:4] == ["--no-tags", "--depth=1", "origin"]
            if self.fail_fetch_once:
                self.fail_fetch_once = False
                return cache._Result(1, stderr="interrupted download")
            (root / ".git/fetched").write_text(args[-1])
        elif args[:3] == ["checkout", "--quiet", "--detach"]:
            (root / ".git/HEAD").write_text(args[3] + "\n")
            if root.parent.name == "packages" and root.parent.parent.name != ".lake":
                for relative, text in self.packages[root.name].items():
                    (root / relative).parent.mkdir(parents=True, exist_ok=True)
                    (root / relative).write_text(text)
            if root.name == "mathlib":
                (root / "lean-toolchain").write_text(self.baseline.lean_toolchain + "\n")
                (root / "lake-manifest.json").write_text(json.dumps(self.manifest))
                (root / "Mathlib.lean").write_text("import Init\n")
                (root / "Mathlib.md").write_text("Synthetic upstream-source fixture.\n")
        elif args == ["status", "--porcelain", "--untracked-files=all"]:
            return cache._Result(0, self.dirty or "?? " + cache._OWNER + "\n")
        else:
            raise AssertionError(f"Unexpected fake command: {argv}")
        return cache._Result(0)


async def fake_prepared_cache(tmp_path, monkeypatch):
    """Reusable, explicitly synthetic ready-cache fixture for runtime gate tests."""
    fake = FakeCommands(tmp_path)
    fake.install(monkeypatch)
    receipt = await cache.prepare_cache(tmp_path / "project/.dependencies")
    assert cache.validate_cache(receipt) == receipt
    return receipt, fake


async def test_prepares_exact_instance_cache_and_reuses_without_download_or_build(tmp_path, monkeypatch):
    monkeypatch.setenv("MATHLIB_CACHE_GET_URL", "https://untrusted.invalid/cache")
    monkeypatch.setenv("LEAN_PATH", "wrong/library")
    monkeypatch.setenv("ELAN_TOOLCHAIN", "wrong/toolchain")
    receipt, fake = await fake_prepared_cache(tmp_path, monkeypatch)
    assert fake.gets == 1 and fake.builds == 0
    assert all(Path(path).is_relative_to(tmp_path / "project/.dependencies") for path in receipt["source_roots"])
    assert receipt["library_roots"] == [str(Path(path) / ".lake/build/lib/lean") for path in receipt["source_roots"]]
    assert [item["commit"] for item in receipt["dependencies"]] == ["b" * 40, "c" * 40]
    assert all("MATHLIB_CACHE_GET_URL" not in call["env"] for call in fake.calls)
    assert all(call["env"]["ELAN_TOOLCHAIN"] == LEAN_TOOLCHAIN for call in fake.calls)
    assert not any("update" in call["argv"] or "default" in call["argv"] for call in fake.calls)
    fetches = sum("fetch" in call["argv"] for call in fake.calls)
    assert await cache.prepare_cache(tmp_path / "project/.dependencies") == receipt
    assert fake.gets == 1 and fake.builds == 0
    assert sum("fetch" in call["argv"] for call in fake.calls) == fetches
    imports = [call for call in fake.calls if call["stdin"] is not None]
    assert len(imports) == 3 and all(call["argv"][1:] == ["--stdin"] for call in imports)


async def test_missing_toolchain_installs_only_inside_instance(tmp_path, monkeypatch):
    fake = FakeCommands(tmp_path)
    fake.installed = False
    fake.install(monkeypatch)
    receipt = await cache.prepare_cache(tmp_path / "project/.dependencies")
    installs = [call for call in fake.calls if call["argv"][1:3] == ["toolchain", "install"]]
    assert len(installs) == 1
    assert Path(installs[0]["env"]["ELAN_HOME"]).is_relative_to(tmp_path / "project/.dependencies")
    assert Path(receipt["lean_executable"]).is_relative_to(tmp_path / "project/.dependencies")
    await cache.prepare_cache(tmp_path / "project/.dependencies")
    assert sum(call["argv"][1:3] == ["toolchain", "install"] for call in fake.calls) == 1


async def test_partial_download_builds_missing_roots_once(tmp_path, monkeypatch):
    fake = FakeCommands(tmp_path)
    fake.cached = False
    fake.install(monkeypatch)
    receipt = await cache.prepare_cache(tmp_path / ".dependencies")
    assert fake.gets == 1 and fake.builds == 1
    assert cache.validate_cache(receipt)["verification"]["succeeded"]


async def test_unused_locked_cli_without_outputs_does_not_trigger_build(tmp_path, monkeypatch):
    fake = FakeCommands(tmp_path)
    fake.manifest["packages"].append({"name": "Cli", "type": "git", "url": "https://github.com/leanprover/lean4-cli",
        "rev": "d" * 40, "inputRev": "v4.34.0", "subDir": None})
    fake.omit_outputs.add("Cli")
    fake.unused_packages.add("Cli")
    fake.install(monkeypatch)
    root = tmp_path / ".dependencies"
    receipt = await cache.prepare_cache(root)
    assert fake.gets == 1 and fake.builds == 0
    cli = next(item for item in receipt["dependencies"] if item["name"] == "Cli")
    assert cli["source_root"] in receipt["source_roots"]
    assert cli["library_root"] not in receipt["library_roots"]
    assert not Path(cli["library_root"]).exists()
    assert cache.validate_cache(receipt) == receipt
    assert await cache.prepare_cache(root) == receipt
    assert fake.gets == 1 and fake.builds == 0


async def test_missing_required_root_cannot_pass_the_actual_import_check(tmp_path, monkeypatch):
    fake = FakeCommands(tmp_path)
    fake.omit_outputs.add("Qq")
    fake.install(monkeypatch)
    root = tmp_path / ".dependencies"
    with pytest.raises(ValueError, match="cannot import Mathlib"):
        await cache.prepare_cache(root)
    assert fake.gets == fake.builds == 1
    assert not (root / cache._DIRECTORY / "ready.json").exists()


async def test_completed_extraction_without_receipt_is_verified_without_get_or_build(tmp_path, monkeypatch):
    receipt, fake = await fake_prepared_cache(tmp_path, monkeypatch)
    Path(receipt["receipt_path"]).unlink()  # Simulate interruption immediately before the ready write.
    recovered = await cache.prepare_cache(tmp_path / "project/.dependencies")
    assert cache.validate_cache(recovered) == recovered
    assert fake.gets == 1 and fake.builds == 0


async def test_failure_keeps_downloads_without_ready_and_retry_reuses_sources(tmp_path, monkeypatch):
    fake = FakeCommands(tmp_path)
    fake.cached = fake.build_ok = False
    fake.install(monkeypatch)
    root = tmp_path / ".dependencies"
    with pytest.raises(cache.CacheError, match="command failed"):
        await cache.prepare_cache(root)
    directory = root / cache._DIRECTORY
    assert not (directory / "ready.json").exists()
    assert (directory / "ltar/download.ltar").is_file()
    fetches = sum("fetch" in call["argv"] for call in fake.calls)
    fake.build_ok = True
    receipt = await cache.prepare_cache(root)
    assert sum("fetch" in call["argv"] for call in fake.calls) == fetches
    assert cache.validate_cache(receipt)


async def test_missing_ready_artifacts_are_repaired_and_old_marker_is_invalidated(tmp_path, monkeypatch):
    receipt, fake = await fake_prepared_cache(tmp_path, monkeypatch)
    Path(receipt["sentinels"][0]["path"]).unlink()
    with pytest.raises(ValueError, match="Missing or changed"):
        cache.validate_cache(receipt)
    repaired = await cache.prepare_cache(tmp_path / "project/.dependencies")
    assert fake.gets == 2 and cache.validate_cache(repaired)
    assert (Path(receipt["cache_directory"]) / "previous-ready.json").is_file()


async def test_failed_full_import_never_marks_cache_ready(tmp_path, monkeypatch):
    fake = FakeCommands(tmp_path)
    fake.import_ok = False
    fake.install(monkeypatch)
    root = tmp_path / ".dependencies"
    with pytest.raises(ValueError, match="cannot import Mathlib"):
        await cache.prepare_cache(root)
    assert fake.gets == fake.builds == 1
    assert not (root / cache._DIRECTORY / "ready.json").exists()


@pytest.mark.parametrize("failure", ["lean_commit", "mathlib_head", "dependency_head", "manifest", "dirty", "unowned"])
async def test_changed_pins_or_foreign_sources_fail_without_overwrite(tmp_path, monkeypatch, failure):
    receipt, fake = await fake_prepared_cache(tmp_path, monkeypatch)
    directory = Path(receipt["cache_directory"])
    if failure == "lean_commit":
        fake.lean_hash = "f" * 40
    elif failure in {"mathlib_head", "dependency_head"}:
        root = Path(receipt["source_roots"][0 if failure == "mathlib_head" else 1])
        (root / ".git/HEAD").write_text("d" * 40 + "\n")
    elif failure == "manifest":
        (directory / "mathlib/lake-manifest.json").write_text("{}")
    elif failure == "dirty":
        fake.dirty = " M Mathlib.lean\n"
    else:
        (directory / "owner.json").unlink()
    with pytest.raises(ValueError):
        await cache.prepare_cache(tmp_path / "project/.dependencies")
    assert fake.gets == 1 and fake.builds == 0


async def test_lake_must_not_rewrite_locked_dependency_commits(tmp_path, monkeypatch):
    fake = FakeCommands(tmp_path)
    fake.mutate_manifest = True
    fake.install(monkeypatch)
    with pytest.raises(ValueError, match="locked dependency manifest"):
        await cache.prepare_cache(tmp_path / ".dependencies")
    assert not (tmp_path / ".dependencies" / cache._DIRECTORY / "ready.json").exists()


async def test_concurrent_preparations_hold_one_cross_process_lock(tmp_path, monkeypatch):
    fake = FakeCommands(tmp_path)
    fake.install(monkeypatch)
    root = tmp_path / ".dependencies"
    first, second = await asyncio.gather(cache.prepare_cache(root), cache.prepare_cache(root))
    assert first == second and fake.gets == 1 and fake.builds == 0


async def test_runtime_validation_is_lightweight_and_checks_receipt_identity(tmp_path, monkeypatch):
    receipt, fake = await fake_prepared_cache(tmp_path, monkeypatch)
    async def forbidden(*args, **kwargs):
        raise AssertionError("Runtime readiness must not execute a command")
    monkeypatch.setattr(cache, "_run", forbidden)
    assert cache.validate_cache(receipt) == receipt
    changed = deepcopy(receipt)
    changed["pins"]["mathlib_commit"] = "f" * 40
    with pytest.raises(ValueError, match="pins"):
        cache.validate_cache(changed)
    changed = deepcopy(receipt)
    changed["source_roots"].append(str(tmp_path))
    with pytest.raises(ValueError, match="saved ready receipt"):
        cache.validate_cache(changed)
    assert fake.gets == 1


@pytest.mark.parametrize("change", ["floating", "path", "duplicate", "subdir"])
async def test_manifest_cannot_trigger_floating_or_escaping_dependency_checkout(tmp_path, monkeypatch, change):
    fake = FakeCommands(tmp_path)
    if change == "floating":
        fake.manifest["packages"][0]["rev"] = "main"
    elif change == "path":
        fake.manifest["packages"][0]["name"] = "../outside"
    elif change == "duplicate":
        fake.manifest["packages"][1]["name"] = "BATTERIES"
    else:
        fake.manifest["packages"][0]["subDir"] = "../outside"
    fake.install(monkeypatch)
    with pytest.raises(ValueError, match="exact HTTPS Git commits"):
        await cache.prepare_cache(tmp_path / ".dependencies")
    assert fake.gets == 0


def test_cache_requires_an_explicit_instance_directory():
    with pytest.raises(TypeError):
        cache.prepare_cache()


def test_disk_reserve_preserves_room_for_recovery(tmp_path, monkeypatch):
    from types import SimpleNamespace
    monkeypatch.setattr(cache.shutil, "disk_usage", lambda _: SimpleNamespace(free=cache._DISK_RESERVE - 1))
    with pytest.raises(ValueError, match="2 GiB"):
        cache._check_disk_space(tmp_path)
    monkeypatch.setattr(cache.shutil, "disk_usage", lambda _: SimpleNamespace(free=cache._DISK_RESERVE))
    cache._check_disk_space(tmp_path)


async def test_another_supported_baseline_has_its_own_cache_and_pins(tmp_path, monkeypatch):
    other = BASELINES[1]
    assert other != DEFAULT_BASELINE
    fake = FakeCommands(tmp_path, other)
    fake.install(monkeypatch)
    root = tmp_path / "project/.dependencies"
    receipt = await cache.prepare_cache(root, baseline=other)
    assert receipt["pins"] == other.pins() and cache.validate_cache(receipt) == receipt
    assert Path(receipt["cache_directory"]).name == cache._directory(other) != cache._DIRECTORY
    assert receipt["verification"]["lean_commit"] == other.lean_commit
    assert all(call["env"]["ELAN_TOOLCHAIN"] == other.lean_toolchain for call in fake.calls)
    assert "packages" not in receipt
    # A receipt of pins that are no supported baseline is refused, whatever else it says.
    with pytest.raises(cache.CacheError, match="pins"):
        cache.validate_cache({**receipt, "pins": {**other.pins(), "lean_commit": "0" * 40}})


EXTRA = {
    "lakefile.toml": 'name = "extra"\n\n[leanOptions]\nautoImplicit = false\nmaxSynthPendingDepth = 3\n'
                     'pp.unicode.fun = true\n\n[[require]]\nname = "mathlib"\nrev = "main"\n',
    "Extra/A.lean": "import Mathlib.Init\nimport Extra.B\ntheorem a : True := trivial\n",
    "Extra/B.lean": "import Mathlib.Init\ntheorem b : True := trivial\n",
    "Extra/Unused.lean": "import Extra.A\n",
}
EXTRA_OPTIONS = (("autoImplicit", False), ("maxSynthPendingDepth", 3), ("pp.unicode.fun", True))


def extra_pin(**changes) -> PackagePin:
    return PackagePin(**{"name": "Extra", "repository": "https://github.com/example/extra", "commit": "e" * 40,
                         "roots": ("Extra.A",), **changes})


async def test_a_pinned_package_is_read_compiled_once_and_registered_as_a_library(tmp_path, monkeypatch):
    fake = FakeCommands(tmp_path)
    fake.packages["Extra"] = EXTRA
    fake.install(monkeypatch)
    root = tmp_path / "project/.dependencies"
    # Reading completes the pin and compiles nothing.
    (resolved,) = await cache.resolve_packages(root, packages=[extra_pin()])
    closure = {name: EXTRA[name].encode() for name in ("Extra/A.lean", "Extra/B.lean")}
    assert resolved.lean_options == EXTRA_OPTIONS and resolved.source_sha256 == closure_sha256(closure, EXTRA_OPTIONS)
    assert fake.package_builds == 0 and fake.gets == 0
    receipt = await cache.prepare_cache(root, packages=[resolved])
    assert cache.validate_cache(receipt) == receipt and fake.package_builds == 1
    (entry,) = receipt["packages"]
    directory = root / cache._DIRECTORY
    assert entry["modules"] == 2 and entry["source_sha256"] == resolved.source_sha256
    assert entry["checkout"] == entry["source_root"] == str(directory / "packages/Extra")
    assert receipt["library_roots"][-1] == entry["library_root"] == str(
        directory / "package-builds/Extra/.lake/build/lib/lean")
    assert receipt["source_roots"][-1] == entry["source_root"]
    assert receipt["verification"]["package_roots"] == ["Extra.A"]
    # The workspace is this instance's: the closure only, the package's options, no configuration of its own.
    workspace = directory / "package-builds/Extra"
    assert sorted(path.name for path in (workspace / "source/Extra").iterdir()) == ["A.lean", "B.lean"]
    # The compiled modules stay; the setup files Lake wrote for the compile do not.
    assert len(list(workspace.rglob("*.olean"))) == 2 and not list(workspace.rglob("*.setup.json"))
    config = (workspace / "lakefile.toml").read_text()
    assert "maxSynthPendingDepth = 3" in config and "pp.unicode.fun = true" in config and "mathlib" not in config.lower()
    stubs = [(workspace / ".prebuilt" / str(index) / "lakefile.toml").read_text()
             for index in range(len(receipt["library_roots"]) - 1)]
    assert all(Path(item).as_posix() in stub for item, stub in zip(receipt["library_roots"][:-1], stubs, strict=True))
    assert all(f'path = ".prebuilt/{index}"' in config for index in range(len(stubs)))
    build = next(call for call in fake.calls if call["cwd"] == workspace)
    assert build["argv"][2:] == ["build", "+Extra.A:olean"]
    # A ready cache is reused after one import of Mathlib and one of the package's roots, each in an
    # environment of its own; nothing is rebuilt.
    assert await cache.prepare_cache(root, packages=[extra_pin()]) == receipt
    assert fake.package_builds == 1
    assert [call["stdin"] for call in fake.calls[-2:]] == [b"import Mathlib\n", b"import Extra.A\n"]
    # Its packages cannot change afterwards.
    with pytest.raises(cache.CacheError, match="other package pins"):
        await cache.prepare_cache(root)
    with pytest.raises(cache.CacheError, match="other package pins"):
        await cache.prepare_cache(root, packages=[extra_pin(commit="f" * 40)])


@pytest.mark.parametrize("failure", ["hash", "collision", "missing_root", "no_options", "build", "unprovided"])
async def test_a_package_that_differs_from_its_pin_or_collides_is_refused(tmp_path, monkeypatch, failure):
    fake = FakeCommands(tmp_path)
    fake.packages["Extra"] = dict(EXTRA)
    fake.install(monkeypatch)
    root = tmp_path / "project/.dependencies"
    pin, match = extra_pin(), ""
    if failure == "hash":
        pin, match = extra_pin(source_sha256="0" * 64), "hashes to"
    elif failure == "unprovided":
        # The package keeps `Elsewhere.Defs` under another directory, so the closure read from its
        # source directory lacks it, and no library has it: said before anything is compiled.
        fake.packages["Extra"]["Extra/B.lean"] = "import Mathlib.Init\nimport Elsewhere.Defs\nimport Lean\n"
        fake.packages["Extra"]["Other/Elsewhere/Defs.lean"] = "import Mathlib.Init\n"
        match = "1 imported module is provided by nothing.*the first is Elsewhere.Defs, imported by Extra.B"
    elif failure == "collision":
        fake.packages["Extra"]["Mathlib.lean"] = "import Mathlib.Init\n"
        pin, match = extra_pin(roots=("Extra.A", "Mathlib")), "both provide the module Mathlib"
    elif failure == "missing_root":
        pin, match = extra_pin(roots=("Extra.Absent",)), "has no module Extra.Absent"
    elif failure == "no_options":
        del fake.packages["Extra"]["lakefile.toml"]
        match = "name them in the lock"
    else:
        fake.package_build_ok = False
        match = "command failed"
    with pytest.raises(cache.CacheError, match=match):
        await cache.prepare_cache(root, packages=[pin])
    assert not (root / cache._DIRECTORY / "ready.json").exists()
    if failure == "unprovided":
        assert fake.package_builds == 0  # Refused before the compile, not by it.
    if failure == "no_options":
        # Options named in the lock replace the package's own, which are then not read.
        receipt = await cache.prepare_cache(root, packages=[extra_pin(lean_options=())])
        assert receipt["packages"][0]["lean_options"] == {}


KEPT = {"Extra/A.lean": EXTRA["Extra/A.lean"].encode(), "Extra/B.lean": EXTRA["Extra/B.lean"].encode(),
        "LICENSE": b"Synthetic license text.\n"}


def vendored_pin(**changes) -> PackagePin:
    closure = {name: body for name, body in KEPT.items() if name.endswith(".lean")}
    return extra_pin(**{"lean_options": EXTRA_OPTIONS, "source_sha256": closure_sha256(closure, EXTRA_OPTIONS),
                        "vendored": True, **changes})


async def test_a_vendored_package_is_compiled_from_the_files_the_instance_keeps(tmp_path, monkeypatch):
    fake = FakeCommands(tmp_path)
    fake.mathlib_init = True  # A vendored package is not among the fake's checkouts.
    fake.install(monkeypatch)
    root = tmp_path / "project/.dependencies"
    reads = []

    def kept(pin):
        reads.append(pin.name)
        return dict(KEPT)
    pin = vendored_pin()
    # Reading holds the files to the pin and writes none of them.
    assert await cache.resolve_packages(root, packages=[pin], kept=kept) == (pin,)
    directory = root / cache._DIRECTORY
    written = directory / "packages/Extra"
    assert not written.exists() and fake.package_builds == 0
    receipt = await cache.prepare_cache(root, packages=[pin], kept=kept)
    assert cache.validate_cache(receipt) == receipt and fake.package_builds == 1
    (entry,) = receipt["packages"]
    assert entry["vendored"] is True and entry["modules"] == 2 and entry["source_sha256"] == pin.source_sha256
    assert entry["checkout"] == entry["source_root"] == receipt["source_roots"][-1] == str(written)
    assert sorted(path.relative_to(written).as_posix() for path in written.rglob("*") if path.is_file()) == [
        cache._OWNER, "Extra/A.lean", "Extra/B.lean", "LICENSE"]
    workspace = directory / "package-builds/Extra"
    assert sorted(path.name for path in (workspace / "source/Extra").iterdir()) == ["A.lean", "B.lean"]
    assert not (workspace / "source/LICENSE").exists()
    # Nothing was fetched for it: no command ran in or on its directory.
    assert not any(str(written) in " ".join(map(str, call["argv"])) or call["cwd"] == written for call in fake.calls)
    # A ready cache reads nothing of the package again and rebuilds nothing.
    count = len(reads)
    assert await cache.prepare_cache(root, packages=[pin], kept=kept) == receipt
    assert len(reads) == count and fake.package_builds == 1
    # The same package fetched is another package to this cache.
    fake.packages["Extra"] = EXTRA
    with pytest.raises(cache.CacheError, match="other package pins"):
        await cache.prepare_cache(root, packages=[extra_pin()])
    # Readiness holds the directory to the marker written with it, as it holds a checkout to its
    # Git identity; what was compiled from it is bound by the environment's library manifests.
    (written / cache._OWNER).write_text(json.dumps({"schema_version": 1}))
    with pytest.raises(cache.CacheError, match="changed owner"):
        cache.validate_cache(receipt)


@pytest.mark.parametrize("failure", ["hash", "outside", "missing_root", "nested", "none", "foreign"])
async def test_a_vendored_package_that_differs_from_its_pin_is_refused(tmp_path, monkeypatch, failure):
    fake = FakeCommands(tmp_path)
    fake.mathlib_init = True  # A vendored package is not among the fake's checkouts.
    fake.install(monkeypatch)
    root = tmp_path / "project/.dependencies"
    files, pin = dict(KEPT), vendored_pin()

    def kept(_pin):
        return files
    if failure == "hash":
        files["Extra/B.lean"] += b"\n"
        match = "hash to"
    elif failure == "outside":
        files["Extra/Unused.lean"] = EXTRA["Extra/Unused.lean"].encode()
        match = "outside the import closure"
    elif failure == "missing_root":
        del files["Extra/A.lean"]
        match = "has no module Extra.A"
    elif failure == "nested":
        files["docs/NOTICE"] = b""
        match = "neither a module nor a file at its top"
    elif failure == "none":
        match = "is vendored"
    else:
        # A directory that is not this package's own is never replaced.
        await cache.resolve_packages(root, packages=[pin], kept=kept)
        stray = root / cache._DIRECTORY / "packages/Extra/stray.txt"
        stray.parent.mkdir(parents=True)
        stray.write_text("someone else's")
        match = "Refusing a dependency directory"
    with pytest.raises(cache.CacheError, match=match):
        await cache.prepare_cache(root, packages=[pin], kept=None if failure == "none" else kept)
    assert not (root / cache._DIRECTORY / "ready.json").exists()
    if failure == "foreign":
        assert stray.read_text() == "someone else's"


async def test_a_vendored_package_replaces_what_this_cache_made_for_it_and_what_a_stopped_run_left(
        tmp_path, monkeypatch):
    fake = FakeCommands(tmp_path)
    fake.mathlib_init = True  # A vendored package is not among the fake's checkouts.
    fake.packages["Extra"] = EXTRA
    fake.install(monkeypatch)
    root = tmp_path / "project/.dependencies"
    # The operator tried the package fetched first: its checkout stands where the files will be.
    await cache.resolve_packages(root, packages=[extra_pin()])
    packages = root / cache._DIRECTORY / "packages"
    assert (packages / "Extra/.git").is_dir()
    # A run stopped while replacing and writing left its two working directories behind.
    for name in ("Extra.writing", "Extra.replaced"):
        (packages / name / "Extra").mkdir(parents=True)
        (packages / name / "Extra/A.lean").write_text("half written")
    receipt = await cache.prepare_cache(root, packages=[vendored_pin()], kept=lambda _pin: dict(KEPT))
    assert cache.validate_cache(receipt) == receipt
    assert [path.name for path in packages.iterdir()] == ["Extra"]
    assert not (packages / "Extra/.git").exists()
    assert (packages / "Extra/Extra/A.lean").read_bytes() == KEPT["Extra/A.lean"]
