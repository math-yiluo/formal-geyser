"""Persistent validation slots through the public build and inspection entry points."""

import asyncio
import hashlib
import json
import mmap
import os
import sys
import tempfile
import threading
from contextlib import ExitStack
from dataclasses import replace
from pathlib import Path
from textwrap import dedent

import pytest

from formal_geyser.coordination.models import LeanServiceConfig
from formal_geyser.lean_service.sandbox import CodexSandbox
from formal_geyser.process import ProcessResult, ProcessRunner
from formal_geyser.registry import RegistryError, file_sha256
from formal_geyser.schemas import EnvironmentRecord
from formal_geyser.tooling import LeanTooling
from tests.conftest import FakeHub, FakeRunner, approved, fake_build_outputs, snapshot

SOURCES = {"Main.lean": b"def main := 1\n", "Side/Helper.lean": b"def helper := 1\n"}
LIB = Path(".lake/build/lib/lean")


@pytest.fixture
def tooling(proof_case):
    hub, _, _ = proof_case
    environment = EnvironmentRecord.model_validate(hub.artifacts["environment-1"]["data"])
    return LeanTooling(environment, hub.blobs, FakeRunner())


async def test_module_path_checks_leave_the_service_loop_available(tooling, monkeypatch):
    loop_thread = threading.get_ident()
    check = tooling.check_module_paths
    entered = []

    def checked(sources, libraries):
        assert threading.get_ident() != loop_thread
        entered.extend(sources)
        return check(sources, libraries)

    monkeypatch.setattr(tooling, "check_module_paths", checked)
    async with tooling.compilation(SOURCES, ["Main"], kernel_replay=False) as report:
        assert report["ok"] and report["timings"]["module_paths"] >= 0
        assert report["modules"] == [{"module": "Main", "source_sha256": hashlib.sha256(SOURCES["Main.lean"]).hexdigest()}]
    assert set(entered) == set(SOURCES)


class LakeStep(FakeRunner):
    """The synthetic Lake process may inspect or change the actual slot before returning."""

    def __init__(self, step):
        super().__init__()
        self.step = step

    async def run(self, argv, **options):
        if argv[1] == "build":
            result = ProcessResult(tuple(argv), 0, "", "", 0.0)
            return self.step(options["cwd"], result) or result
        return await super().run(argv, **options)


def write(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)


def replace_at_same_mtime(path, data):
    original = path.stat()
    assert len(data) == original.st_size
    replacement = path.with_suffix(".replacement")
    replacement.write_bytes(data)
    os.utime(replacement, ns=(original.st_atime_ns, original.st_mtime_ns))
    replacement.replace(path)
    assert path.stat().st_mtime_ns == original.st_mtime_ns


def change_source(slot, change):
    root = slot / "source"
    path = root / "Side/Helper.lean"  # A source outside the requested module's closure.
    if change == "add":
        write(root / "New/Nested/Helper.lean", b"def newHelper := 2\n")
    elif change == "remove":
        path.unlink()
    elif change == "replace":
        replace_at_same_mtime(path, b"def helper := 2\n")
    else:
        before = path.stat()
        with path.open("r+b") as file, mmap.mmap(file.fileno(), 0) as mapped:
            mapped[-2] = ord("2")
        os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
        assert path.stat().st_mtime_ns == before.st_mtime_ns


@pytest.mark.parametrize("change", ["add", "remove", "replace", "mapped_write"])
async def test_build_checks_the_entire_frozen_source_tree(tooling, change):
    def build(slot, _):
        fake_build_outputs(slot)
        change_source(slot, change)

    tooling.runner = LakeStep(build)
    report = await tooling.compile(SOURCES, ["Main"], kernel_replay=False)
    assert not report["ok"] and "frozen source" in report["reason"]
    assert not (Path(report["workspace"]) / "outputs.json").exists()


async def test_same_mtime_directory_input_is_projected_and_isolated_from_the_build(tooling, tmp_path):
    source = tmp_path / "input"
    for name, body in SOURCES.items():
        write(source / name, body)
    first = await tooling.compile(source, ["Main"], kernel_replay=False)
    assert first["ok"]
    original = source / "Side/Helper.lean"
    updated = b"def helper := 2\n"
    replace_at_same_mtime(original, updated)

    def build(slot, _):
        assert slot == Path(first["workspace"])
        projected = slot / "source/Side/Helper.lean"
        assert projected.read_bytes() == updated
        projected.write_bytes(SOURCES["Side/Helper.lean"])

    tooling.runner = LakeStep(build)
    report = await tooling.compile(source, ["Main"], kernel_replay=False)
    assert not report["ok"] and "frozen source" in report["reason"]
    assert original.read_bytes() == updated


@pytest.mark.parametrize("change", ["add", "remove", "replace", "mapped_write", "source_in_outputs"])
async def test_release_checks_the_tree_as_inspection_left_it(tooling, change):
    with pytest.raises(RegistryError, match="frozen proof input"):
        async with tooling.compilation(SOURCES, ["Main"], kernel_replay=False) as report:
            assert report["ok"]
            slot, library = Path(report["workspace"]), Path(report["build_directory"])

            def inspect(_, packet):
                assert packet["directory"] == library
                if change == "source_in_outputs":
                    write(library / "Added/After/Checkpoint.lean", b"-- new source\n")
                else:
                    change_source(slot, change)

            tooling.runner.mutate = inspect
            assert (await tooling.inspect(library, "Main", "main"))["ok"]

    assert not (slot / "outputs.json").exists()

    def retry(workspace, _):
        assert workspace == slot
        assert not (workspace / LIB / "Main.olean").exists()
        assert (workspace / "source/Side/Helper.lean").read_bytes() == SOURCES["Side/Helper.lean"]
        fake_build_outputs(workspace)

    tooling.runner = LakeStep(retry)
    assert (await tooling.compile(SOURCES, ["Main"], kernel_replay=False))["ok"]


async def test_release_detects_a_store_through_an_already_dirty_mapping(tooling):
    # The test owns the mapping. The inspector needs no open, rename, write syscall or utime
    # to change the bytes after the successful post-build source check.
    with ExitStack() as handles:
        mapped = None

        def build(slot, _):
            nonlocal mapped
            fake_build_outputs(slot)
            stream = handles.enter_context((slot / "source/Side/Helper.lean").open("r+b"))
            mapped = handles.enter_context(mmap.mmap(stream.fileno(), 0))
            mapped[-2] = ord("1")  # Dirty the page while keeping the original contents.

        tooling.runner = LakeStep(build)
        with pytest.raises(RegistryError, match="frozen proof input"):
            async with tooling.compilation(SOURCES, ["Main"], kernel_replay=False) as report:
                assert report["ok"]

                def inspect(_, _packet):
                    assert mapped is not None
                    mapped[-2] = ord("2")

                tooling.runner.mutate = inspect
                assert (await tooling.inspect(Path(report["build_directory"]), "Main", "main"))["ok"]


@pytest.mark.parametrize("change", [
    "add", "remove", "replace_different", "replace_identical",
    pytest.param("rewrite", marks=pytest.mark.skipif(os.name == "nt", reason="Linux inode change time")),
])
async def test_recovery_checks_output_names_and_bytes_before_lake_runs(tooling, change):
    def build(slot, _):
        fake_build_outputs(slot)
        write(slot / LIB / "Side/Helper.ilean", b"index")

    tooling.runner = LakeStep(build)
    first = await tooling.compile(SOURCES, ["Main"], kernel_replay=False)
    assert first["ok"]
    slot = Path(first["workspace"])
    library = slot / LIB
    side_index = library / "Side/Helper.ilean"
    if change == "add":
        write(library / "Never/Requested/A.olean.server", b"extra")
    elif change == "remove":
        side_index.unlink()
    elif change == "rewrite":
        before = side_index.stat()
        side_index.write_bytes(b"INDEX")
        os.utime(side_index, ns=(before.st_atime_ns, before.st_mtime_ns))
        after = side_index.stat()
        assert (after.st_ino, after.st_size, after.st_mtime_ns) == (
            before.st_ino, before.st_size, before.st_mtime_ns)
    else:
        replace_at_same_mtime(side_index, b"INDEX" if change == "replace_different" else b"index")

    def retry(workspace, result):
        assert workspace == slot
        remaining = {p.relative_to(library).as_posix() for p in library.rglob("*") if p.is_file()}
        if change == "replace_identical":
            assert remaining == {"Main.olean", "Side/Helper.olean", "Side/Helper.ilean"}
        else:
            assert not remaining  # Even the unrelated, intact Main.olean must have been discarded.
        return build(workspace, result)

    tooling.runner = LakeStep(retry)
    assert (await tooling.compile(SOURCES, ["Main"], kernel_replay=False))["ok"]


async def test_a_warm_build_loses_its_requested_output_even_if_the_leaf_name_survives(tooling):
    assert (await tooling.compile(SOURCES, ["Main"], kernel_replay=False))["ok"]

    def build(slot, _):
        original = slot / LIB / "Main.olean"
        moved = slot / LIB / "New/Deep/Main.olean"
        moved.parent.mkdir(parents=True)
        original.rename(moved)

    tooling.runner = LakeStep(build)
    report = await tooling.compile(SOURCES, ["Main"], kernel_replay=False)
    assert not report["ok"] and report["unreadable_output"]


@pytest.mark.skipif(sys.platform != "linux", reason="Exercises inotify watch loss")
async def test_watch_loss_before_replay_marker_verifies_the_compiled_bytes(tooling):
    from formal_geyser.lake_slot import bind_slot, current_slot

    class LostCoverage(FakeRunner):
        def shared_build_slot(self, root):
            return bind_slot(root, confined=True)

        async def run(self, argv, **options):
            result = await super().run(argv, **options)
            slot = current_slot()
            if "build" in argv:
                slot.attested = True
            elif len(argv) > 2 and Path(argv[2]).name == "KernelReplay.lean":
                directory = options["cwd"]
                # A newly created subtree forces the queued directory events to take the fallback path.
                (directory / "Unwatched").mkdir()
                (directory / "Main.olean").write_bytes(b"changed after replay")
            return result

    tooling.runner = LostCoverage()
    with pytest.raises(RegistryError, match="compiled proof input"):
        await tooling.compile(SOURCES, ["Main"])
    cache = Path(tooling.blobs.root).parent / "lake"
    assert not any(path.is_file() for path in (cache / "replays").rglob("*"))
    tooling.runner = FakeRunner()
    report = await tooling.compile(SOURCES, ["Main"])
    assert report["ok"] and report["kernel_replay"]["replayed_modules"] == ["Main"]


@pytest.mark.skipif(sys.platform != "linux", reason="Requires FIFO and fd-based directory removal")
@pytest.mark.parametrize("receipt", [True, False])
@pytest.mark.parametrize("invalid", ["fifo", "link", "linked_build"])
async def test_interrupted_or_invalid_derived_tree_can_be_rebuilt(tooling, tmp_path, receipt, invalid):
    first = await tooling.compile(SOURCES, ["Main"], kernel_replay=False)
    slot = Path(first["workspace"])
    build = slot / ".lake/build"
    sentinel = tmp_path / "outside" / "keep"
    write(sentinel, b"other owner")
    if not receipt:
        (slot / "outputs.json").unlink()
    if invalid == "fifo":
        os.mkfifo(slot / LIB / "Broken.olean")
    elif invalid == "link":
        (slot / LIB / "Broken.olean").symlink_to(sentinel)
    else:
        build.rename(tmp_path / "old-build")
        build.symlink_to(sentinel.parent, target_is_directory=True)

    def rebuild(workspace, _):
        assert workspace == slot and not (workspace / LIB / "Main.olean").exists()
        fake_build_outputs(workspace)

    tooling.runner = LakeStep(rebuild)
    assert (await tooling.compile(SOURCES, ["Main"], kernel_replay=False))["ok"]
    assert sentinel.read_bytes() == b"other owner" and (slot / "outputs.json").is_file()


@pytest.mark.parametrize("failure", ["timed_out", "output_limited"])
async def test_quiescent_failed_replay_preserves_the_successful_lake_checkpoint(proof_case, failure):
    from tests.test_lean_service import spec, started

    class IncompleteReplay(FakeRunner):
        fail_once = True
        cached = []

        async def run(self, argv, **options):
            if "build" in argv:
                self.cached.append((options["cwd"] / LIB / "Candidate.olean").is_file())
            if len(argv) > 2 and Path(argv[2]).name == "KernelReplay.lean" and self.fail_once:
                self.fail_once = False
                return ProcessResult(tuple(argv), None, "", "", 0.01, **{failure: True})
            return await super().run(argv, **options)

    hub, _, artifact = proof_case
    runner = IncompleteReplay()
    service = await started(hub, runner)
    try:
        body = spec(hub, snapshot=artifact["snapshot"])
        first = await service.submit(body)
        report = (await service.wait(first["id"], 30))["result"]["compilation"]
        assert not report["ok"] and report["kernel_replay"]["process"][failure]
        assert (Path(report["workspace"]) / "outputs.json").is_file()
        second = await service.submit(body)
        assert second["id"] != first["id"]
        assert (await service.wait(second["id"], 30))["result"]["compilation"]["kernel_replay"]["ok"]
        assert runner.cached == [False, True]
    finally:
        await service.close()


async def test_checkpoint_reflects_the_new_source_set_and_lakes_actual_outputs(tooling):
    old = {**SOURCES, "Old/Gone.lean": b"def oldValue := 0\n"}
    new = {**SOURCES, "New/Deep/Added.lean": b"def newValue := 3\n"}

    def seed(slot, _):
        fake_build_outputs(slot)
        write(slot / LIB / "Side/Helper.ilean", b"index")
        write(slot / LIB / "Old/Gone.olean.private", b"old facet")
        write(slot / ".lake/build/ir/Old/Gone.c", b"old IR")

    tooling.runner = LakeStep(seed)
    first = await tooling.compile(old, ["Main", "Side.Helper", "Old.Gone"], kernel_replay=True)
    assert first["ok"]

    def rebuild(slot, _):
        assert slot == Path(first["workspace"])
        assert not (slot / "source/Old/Gone.lean").exists()
        assert not list((slot / LIB / "Old").glob("Gone.*"))
        assert not (slot / ".lake/build/ir/Old/Gone.c").exists()
        assert (slot / LIB / "Main.olean").read_bytes() == SOURCES["Main.lean"]
        (slot / LIB / "Side/Helper.ilean").unlink()
        replace_at_same_mtime(slot / LIB / "Side/Helper.olean", b"def helper := 2\n")
        added = (slot / "source/New/Deep/Added.lean").read_bytes()
        assert added == new["New/Deep/Added.lean"]
        write(slot / LIB / "New/Deep/Added.olean", added)
        write(slot / LIB / "New/Deep/Added.olean.server", b"new facet")

    tooling.runner = LakeStep(rebuild)
    report = await tooling.compile(new, ["Main", "Side.Helper", "New.Deep.Added"], kernel_replay=True)
    assert report["ok"]
    assert set(report["kernel_replay"]["replayed_modules"]) == {"Side.Helper", "New.Deep.Added"}
    assert report["kernel_replay"]["previously_replayed_modules"] == ["Main"]
    assert "New.Deep.Added" in report["built_modules"] and "Main" in report["reused_modules"]
    slot = Path(report["workspace"])
    expected = {"Main.olean": SOURCES["Main.lean"], "Side/Helper.olean": b"def helper := 2\n",
                "New/Deep/Added.olean": new["New/Deep/Added.lean"],
                "New/Deep/Added.olean.server": b"new facet"}
    files = json.loads((slot / "outputs.json").read_bytes())["files"]
    assert {name: entry["sha256"] for name, entry in files.items()} == {
        name: hashlib.sha256(body).hexdigest() for name, body in expected.items()
    }


@pytest.mark.parametrize("ending", ["cancelled", "tree_still_running", "timed_out", "output_limited", "diagnostic"])
async def test_retry_after_a_partial_build_uses_only_a_completed_checkpoint(tooling, ending):
    first = await tooling.compile(SOURCES, ["Main"], kernel_replay=False)
    assert first["ok"]
    slot = Path(first["workspace"])
    receipt = slot / "outputs.json"
    seal = slot.parents[2] / "receipts" / slot.parent.name / slot.name
    assert seal.read_text() == hashlib.sha256(receipt.read_bytes()).hexdigest()
    partial = slot / LIB / "Partial/Extra.olean.private"

    def write_partial(workspace):
        assert workspace == slot
        assert not receipt.exists() and not seal.exists()
        write(partial, b"completed facet")

    if ending == "cancelled":
        started = asyncio.Event()

        class WaitingLake(FakeRunner):
            async def run(self, argv, **options):
                try:
                    write_partial(options["cwd"])
                finally:
                    started.set()
                await asyncio.Future()

        tooling.runner = WaitingLake()
        task = asyncio.create_task(tooling.compile(SOURCES, ["Main"], kernel_replay=False))
        try:
            async with asyncio.timeout(10):
                await started.wait()
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
    else:
        def partial_build(workspace, result):
            write_partial(workspace)
            if ending == "diagnostic":
                return replace(result, returncode=1, stdout='{"severity":"error","data":"synthetic error"}\n')
            if ending == "tree_still_running":
                return replace(result, tree_quiet=False)
            return replace(result, **{ending: True})

        tooling.runner = LakeStep(partial_build)
        failure = await tooling.compile(SOURCES, ["Main"], kernel_replay=False)
        assert not failure["ok"]

    completed = ending == "diagnostic"
    assert receipt.exists() == completed and seal.exists() == completed

    def retry(workspace, _):
        assert workspace == slot
        assert partial.exists() == completed
        assert (workspace / LIB / "Main.olean").exists() == completed
        fake_build_outputs(workspace)

    tooling.runner = LakeStep(retry)
    assert (await tooling.compile(SOURCES, ["Main"], kernel_replay=False))["ok"]
    assert seal.read_text() == hashlib.sha256(receipt.read_bytes()).hexdigest()


async def test_sandboxed_service_discovers_new_and_changed_compiled_paths(request):
    """Run the actual sandbox and job runner with two pinned synthetic executables."""
    from tests.test_lean_service import CODEX, spec, started

    codex = os.environ.get("FORMAL_GEYSER_TEST_CODEX") or CODEX
    if sys.platform != "linux" or not codex:
        pytest.skip("Requires the local Linux Codex sandbox in .tools or FORMAL_GEYSER_TEST_CODEX")
    # The sandbox mounts its own /dev. Keep the project and its executables visible even
    # when the host stores pytest's temporary directories in /dev/shm.
    temporary = tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1], prefix=".slot-sandbox-")
    request.addfinalizer(temporary.cleanup)
    hub = FakeHub(Path(temporary.name))
    lean = hub.root / "lean"
    lean.write_bytes(b"#!/bin/sh\nprintf '%s\\n' synthetic-version\n")
    lake = lean.with_name("lake")
    lake.write_text(f"#!{sys.executable}\n" + dedent("""\
        import os
        from pathlib import Path

        action = Path("source/Main.lean").read_text().split()[-1]
        lib = Path(".lake/build/lib/lean")
        lib.mkdir(parents=True, exist_ok=True)
        facet = lib / "Main.olean.private"
        extra = lib / "New/Deep/Extra.olean.server"
        if action == "seed":
            (lib / "Main.olean").write_bytes(b"main")
            facet.write_bytes(b"old")
        elif action == "replace":
            old = facet.stat()
            tmp = lib / "next"
            tmp.write_bytes(b"new")
            os.utime(tmp, ns=(old.st_atime_ns, old.st_mtime_ns))
            tmp.replace(facet)
        elif action == "add":
            extra.parent.mkdir(parents=True)
            extra.write_bytes(b"extra")
        elif action == "remove":
            extra.unlink()
        """), encoding="utf-8")
    for path in (lean, lake):
        path.chmod(0o755)
    environment = EnvironmentRecord(name="Synthetic slot build", lean_executable=str(lean), lean_version="synthetic-version",
                                    lean_executable_sha256=file_sha256(lean), lake_executable_sha256=file_sha256(lake),
                                    local_execution="trusted-code-only")
    approved(hub, "environment-1", environment, "lean.environment@1")

    service = await started(hub, ProcessRunner(), LeanServiceConfig(sessions=0, bookkeeping_processes=0),
                            sandbox=CodexSandbox(str(codex), hub.root / "sandbox-home"))
    try:
        for action in ("seed", "replace", "add", "remove"):
            frozen = snapshot(hub, "Main.lean", f"-- {action}\n".encode())
            job = await service.submit(spec(hub, snapshot=frozen, modules=["Main"], replay=False))
            done = await service.wait(job["id"], 30)
            report = done["result"].get("compilation", {})
            assert report.get("ok"), done["result"]
            receipt = Path(report["workspace"]) / "outputs.json"
            files = json.loads(receipt.read_bytes())["files"]
            expected = {"Main.olean": b"main", "Main.olean.private": b"old" if action == "seed" else b"new"}
            if action == "add":
                expected["New/Deep/Extra.olean.server"] = b"extra"
            assert {name: item["sha256"] for name, item in files.items()} == {
                name: hashlib.sha256(value).hexdigest() for name, value in expected.items()}
    finally:
        await service.close()


class Confined(LakeStep):
    """A runner whose slots are confined, as the Codex sandbox's are."""

    def shared_build_slot(self, root):
        from formal_geyser.lake_slot import bind_slot
        return bind_slot(root, confined=True)


@pytest.mark.skipif(sys.platform != "linux" or os.geteuid() == 0, reason="Modes and links as a build can leave them")
@pytest.mark.parametrize("left", ["link_beside_the_build", "unreadable_directory", "unwritable_directory",
                                  "file_where_a_directory_belongs"])
async def test_what_a_build_left_below_lake_does_not_fail_the_slots_later_jobs(tooling, tmp_path, left):
    # A build may write all of .lake: a link beside .lake/build, or a directory that cannot be
    # read, must not fail every later job in the slot.
    first = await tooling.compile(SOURCES, ["Main"], kernel_replay=False)
    slot = Path(first["workspace"])
    sentinel = tmp_path / "outside" / "keep"
    write(sentinel, b"other owner")
    confined = False
    if left == "link_beside_the_build":
        (slot / ".lake/stray").symlink_to(sentinel.parent, target_is_directory=True)
    elif left == "unreadable_directory":
        write(slot / LIB / "Locked/Inner.olean", b"compiled")
        (slot / LIB / "Locked").chmod(0)
    elif left == "unwritable_directory":
        (slot / LIB / "Side").chmod(0o555)
        (slot / "outputs.json").unlink()  # An interrupted build: its outputs are to be discarded.
    else:
        outputs = slot / ".lake/build/ir/Side"
        if outputs.is_dir():
            outputs.rmdir()
        write(outputs, b"a file where the outputs of Side/ go")
        confined = True  # The coordinator makes the output directories of a confined build itself.

    def rebuild(workspace, _):
        assert workspace == slot and not (workspace / LIB / "Main.olean").exists()
        fake_build_outputs(workspace)

    tooling.runner = (Confined if confined else LakeStep)(rebuild)
    report = await tooling.compile(SOURCES, ["Main"], kernel_replay=False)
    assert report["ok"] and (slot / "outputs.json").is_file()
    assert not (slot / ".lake/stray").exists() and not (slot / LIB / "Locked").exists()
    assert sentinel.read_bytes() == b"other owner" and sentinel.parent.is_dir()
    # And the slot is an ordinary one again: its outputs are kept for the next job.
    def kept(workspace, _):
        assert (workspace / LIB / "Main.olean").exists()
        fake_build_outputs(workspace)

    tooling.runner = LakeStep(kept)
    assert (await tooling.compile(SOURCES, ["Main"], kernel_replay=False))["ok"]
