"""What a kernel replay does before it records a group's markers when no directory watch vouches
for the slot: it hashes the group's compiled import closure, each file once in the replay and
again only when the file has changed; and a Lean process that did not end cleanly makes the check
unavailable, not a rejection of the candidate."""
from __future__ import annotations

import json
from contextlib import contextmanager
from pathlib import Path

import pytest

from formal_geyser.lake_slot import bind_slot, current_slot
from formal_geyser.lean_service.executor import definitive
from formal_geyser.registry import EnvironmentUnavailable, RegistryError
from formal_geyser.schemas import EnvironmentRecord
from formal_geyser.tooling import LeanTooling, error_report
from tests.test_replay_keys import Incremental, hashed, write  # noqa: F401  (`hashed` is a fixture)

LEAVES = [f"Leaf{index}" for index in range(8)]


class Pooled(Incremental):
    """A runner whose replay is the Integrator's: a pool of two processes taking small groups."""

    def __init__(self, before_replay=None):
        super().__init__()
        self.before_replay = before_replay

    @contextmanager
    def replay_pool(self, pending, threads):
        yield 2

    async def run(self, argv, **options):
        if len(argv) > 2 and Path(argv[2]).name == "KernelReplay.lean" and self.before_replay is not None:
            self.before_replay(json.loads(Path(argv[-2]).read_text(encoding="utf-8"))["modules"], options["cwd"])
        return await super().run(argv, **options)


def library(tmp_path) -> Path:
    root = tmp_path / "input"
    write(root, "Base.lean", "def base : Nat := 1\n")
    for index, name in enumerate(LEAVES):
        write(root, name + ".lean", f"import Base\ndef leaf{index} : Nat := base + {index}\n")
    return root


def tooling_for(proof_case, runner) -> LeanTooling:
    hub, _, _ = proof_case
    return LeanTooling(EnvironmentRecord.model_validate(hub.artifacts["environment-1"]["data"]), hub.blobs, runner)


async def test_without_a_watch_a_file_shared_by_the_groups_is_hashed_once_in_the_replay(proof_case, tmp_path, hashed):  # noqa: F811
    # A group's import closure can be a large part of the Library's build: hashed anew for every
    # group, the same bytes would be read once for each of them.
    runner = Pooled()
    report = await tooling_for(proof_case, runner).compile(library(tmp_path), LEAVES)
    replay = report["kernel_replay"]
    assert report["ok"] and replay["ok"] and len(replay["groups"]) == 3 and replay["pool_size"] == 2
    assert sorted(module for group in runner.replays for module in group) == sorted(["Base", *LEAVES])
    assert report["slot_io"]["fallback"]  # No watch: this runner is not confined.
    # Once at the checkpoint and once in the replay, though every group's closure holds Base.
    assert hashed.count("Base.olean") == 2
    assert all(hashed.count(name + ".olean") == 2 for name in LEAVES)


async def test_without_a_watch_a_file_changed_between_two_groups_is_still_found(proof_case, tmp_path):
    seen: list[list[str]] = []

    def rewrite(modules, build_directory):
        seen.append(modules)
        if len(seen) == 3:  # A process takes its second group once its first group's markers are recorded.
            (build_directory / "Base.olean").write_bytes(b"other bytes, of another length")

    runner = Pooled(before_replay=rewrite)
    with pytest.raises(RegistryError, match="Replay changed a compiled proof input") as found:
        await tooling_for(proof_case, runner).compile(library(tmp_path), LEAVES)
    assert not isinstance(found.value, EnvironmentUnavailable)  # A finding, not a fault of the machine.
    assert len(seen) == 3  # Three groups in all: Base was hashed for the first of them and again when it changed.


async def test_a_replay_process_that_did_not_end_cleanly_leaves_the_check_unavailable(proof_case, tmp_path):
    hub, _, _ = proof_case

    class Unquiet(Pooled):
        def shared_build_slot(self, root):
            return bind_slot(root, confined=False)

    def lose_quiescence(modules, build_directory):
        current_slot().quiet = False  # As JobRunner.run records a process tree it could not confirm ended.

    runner = Unquiet(before_replay=lose_quiescence)
    with pytest.raises(EnvironmentUnavailable, match="did not end cleanly") as fault:
        await tooling_for(proof_case, runner).compile(library(tmp_path), LEAVES)
    # The service keeps and reuses only definitive results, and TaskHub rejects on a finding only.
    error = {"error": {"type": type(fault.value).__name__, "message": str(fault.value)}}
    assert not definitive(error)
    assert error_report(fault.value, "lean.proof@1").verdict == "unavailable"
    markers = list(Path(hub.blobs.root).parent.glob("lake/replays/*/*"))
    assert markers == []  # No group's markers were recorded.
