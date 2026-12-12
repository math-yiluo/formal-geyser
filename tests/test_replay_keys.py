"""A replay key names a module's compiled parts by their hashes. A part takes its hash from the slot's receipt while
its file has the identity recorded there and is hashed otherwise, so the keys are those of every part hashed: the
markers of the replays already done are named by them. A receipt counts only with the seal its checkpoint wrote."""
from __future__ import annotations

import copy
import hashlib
import json
import os
import sys
from pathlib import Path

import pytest

from formal_geyser import lake_build
from formal_geyser.lake_build import _checkpoint, _recover, _replay_keys, _seal
from formal_geyser.lake_slot import bind_slot, current_slot
from formal_geyser.process import ProcessResult
from formal_geyser.schemas import EnvironmentRecord
from formal_geyser.tooling import LeanTooling
from tests.conftest import FakeRunner

SOURCES = {"A.lean": b"import B\nimport C\n", "B.lean": b"import C\n", "C.lean": b"",
           "Sub/D.lean": b"import A\nimport Mathlib.Data.Nat\n", "E.lean": b"def e : Nat := 1\n"}
COMPILED = {"A.olean": b"A olean", "A.olean.server": b"A server", "A.olean.private": b"A private",
            "B.olean": b"B olean", "C.olean": b"C olean", "C.olean.private": b"C private",
            "Sub/D.olean": b"D olean", "Sub/D.olean.private": b"D private"}
# The keys of this tree as they are computed without a receipt, in their order.
KEYS = {"C": "9cb42cf092de891e8ada57e245a257a6fbbf299406afffb2bac3deab47978c8d",
        "B": "6b353d6748cc87ee71c15230cc45429a38c2db93469f5b916caa6659ef0cf4c7",
        "A": "e11f1bbdda732c512dfd3bc431762919ef0c8500ce44ef5ce3934f1883fc227d",
        "Sub.D": "915b80de96ca696cbe33c9357e954121619102f258d3b6906ad32355fd4973be",
        "E": "e8c2211b7d5f080b633b7da8a37ef2dfd8a601301b7fc8d4e539b5e7df7711ad"}


@pytest.fixture
def slot(tmp_path) -> Path:
    root = tmp_path / "lake" / "workspaces" / ("n" * 20) / "0"
    for name, body in COMPILED.items():
        path = root / ".lake" / "build" / "lib" / "lean" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(body)
    return root


@pytest.fixture
def hashed(monkeypatch) -> list[str]:
    """The compiled files hashed since, by name."""
    names: list[str] = []
    original = lake_build.file_sha256

    def counted(path):
        if ".olean" in Path(path).name:
            names.append(Path(path).name)
        return original(path)

    monkeypatch.setattr(lake_build, "file_sha256", counted)
    return names


def keys(slot: Path, receipt=None) -> dict[str, str]:
    return _replay_keys(slot / ".lake" / "build" / "lib" / "lean", SOURCES, ["Sub.D", "E"], "identity-1", receipt)


def test_the_keys_are_those_of_every_part_hashed_and_the_receipt_spares_the_hashing(slot, hashed):
    without = keys(slot)
    assert without == KEYS and list(without) == list(KEYS)
    assert sorted(hashed) == sorted(Path(name).name for name in COMPILED)
    receipt = _checkpoint(slot)
    hashed.clear()
    given = keys(slot, receipt)
    assert given == KEYS and list(given) == list(KEYS)
    assert hashed == []
    # The receipt as the slot's next build reads it gives them too.
    assert keys(slot, _recover(slot)) == KEYS and hashed == []


def test_a_file_changed_after_the_checkpoint_is_hashed_again_and_changes_the_keys_that_name_it(slot, hashed):
    receipt = _checkpoint(slot)
    library = slot / ".lake" / "build" / "lib" / "lean"
    (library / "B.olean").write_bytes(b"B olean, built again")
    # The same size written at another time is another file too.
    stamp = (library / "C.olean.private").stat().st_mtime_ns + 10**9
    (library / "C.olean.private").write_bytes(b"C PRIVATE")
    os.utime(library / "C.olean.private", ns=(stamp, stamp))
    hashed.clear()
    changed = keys(slot, receipt)
    assert sorted(hashed) == ["B.olean", "C.olean.private"]
    assert changed == keys(slot)  # What hashing every part gives for the tree as it is now.
    assert all(changed[module] != KEYS[module] for module in ("C", "B", "A", "Sub.D"))
    assert changed["E"] == KEYS["E"]


@pytest.mark.parametrize("field", range(5))  # Size, modification time, change time, device, file number.
def test_an_entry_whose_identity_differs_from_the_file_is_not_used(slot, hashed, field):
    receipt = copy.deepcopy(_checkpoint(slot))
    receipt["C.olean"]["identity"][field] += 1
    receipt["C.olean"]["sha256"] = "0" * 64
    del receipt["B.olean"]  # No entry: hashed.
    hashed.clear()
    assert keys(slot, receipt) == KEYS
    assert sorted(hashed) == ["B.olean", "C.olean"]


def test_the_hash_recorded_for_the_file_as_it_is_names_it_in_the_key(slot, hashed):
    receipt = copy.deepcopy(_checkpoint(slot))
    receipt["E.olean"] = {"sha256": "0" * 64, "identity": [0, 0, 0, 0, 0]}  # No such file: absent, as without it.
    receipt["B.olean"]["sha256"] = hashlib.sha256(b"other bytes").hexdigest()
    hashed.clear()
    named = keys(slot, receipt)
    assert hashed == [] and named["B"] != KEYS["B"] and named["C"] == KEYS["C"] and named["E"] == KEYS["E"]


def test_a_receipt_counts_only_with_the_seal_its_checkpoint_wrote(slot, hashed):
    entries = _checkpoint(slot)
    receipt, seal = slot / "outputs.json", _seal(slot)
    assert seal == slot.parents[2] / "receipts" / ("n" * 20) / "0"  # Outside what a build may write.
    assert seal.read_text() == hashlib.sha256(receipt.read_bytes()).hexdigest()
    hashed.clear()
    assert _recover(slot) == entries and not receipt.exists() and not seal.exists() and hashed == []
    # A receipt written by anything else: each identity is the file's, the hashes are not.
    forged = {name: {"sha256": "0" * 64, "identity": entry["identity"]} for name, entry in entries.items()}
    for leave_seal in (False, True):
        _checkpoint(slot, entries)
        receipt.write_bytes(json.dumps({"version": 1, "files": forged}).encode())
        if not leave_seal:
            seal.unlink()
        assert _recover(slot) == {}  # Its hashes are not believed,
        assert all((slot / ".lake/build/lib/lean" / name).is_file() for name in COMPILED)  # the outputs stay,
        hashed.clear()
        assert _checkpoint(slot, {}) == entries  # and the next checkpoint hashes each of them.
        assert sorted(hashed) == sorted(Path(name).name for name in COMPILED)
        assert _recover(slot) == entries


class Incremental(FakeRunner):
    """Compiles a module only where its output is missing or its source has changed, as Lake does."""

    async def run(self, argv, **kwargs):
        if "build" not in argv:
            return await super().run(argv, **kwargs)
        self.calls.append((argv, kwargs))
        directory = kwargs["cwd"]
        for source in (directory / "source").rglob("*.lean"):
            target = directory / ".lake/build/lib/lean" / source.relative_to(directory / "source").with_suffix(".olean")
            if not target.exists() or target.read_bytes() != source.read_bytes():
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(source.read_bytes())
        return ProcessResult(tuple(argv), self.exit_code, "", "", 0.01)


def write(root: Path, name: str, body: str) -> None:
    (root / name).parent.mkdir(parents=True, exist_ok=True)
    (root / name).write_text(body, encoding="utf-8")


class IsolatedIncremental(Incremental):
    """Synthetic isolated writer. The real sandbox exercises the same boundary in test_lean_service_real."""

    def shared_build_slot(self, root):
        return bind_slot(root, confined=True)

    async def run(self, argv, **options):
        result = await super().run(argv, **options)
        if "build" in argv:
            current_slot().attested = True
        return result


@pytest.mark.parametrize("isolated", [
    False, pytest.param(True, marks=pytest.mark.skipif(sys.platform != "linux", reason="Requires inotify")),
])
async def test_hashes_for_checkpointed_outputs_and_new_replay_markers(proof_case, tmp_path, hashed, isolated):
    hub, _, _ = proof_case
    environment = EnvironmentRecord.model_validate(hub.artifacts["environment-1"]["data"])
    root = tmp_path / "input"
    write(root, "Base.lean", "def base : Nat := 1\n")
    write(root, "Top.lean", "import Base\ndef top : Nat := base\n")
    runner = IsolatedIncremental() if isolated else Incremental()
    tooling = LeanTooling(environment, hub.blobs, runner)
    first = await tooling.compile(root, ["Top"])
    assert first["ok"] and first["kernel_replay"]["replayed_modules"] == ["Base", "Top"]
    initial = ["Base.olean", "Top.olean"]
    # Both take their initial hashes at the checkpoint. Without verified write isolation,
    # publishing a new replay marker independently hashes the group's compiled closure.
    assert sorted(hashed) == sorted(initial if isolated else initial * 2)
    hashed.clear()
    second = await tooling.compile(root, ["Top"])
    assert second["ok"] and second["workspace"] == first["workspace"] and hashed == []
    assert second["kernel_replay"]["previously_replayed_modules"] == ["Base", "Top"]
    write(root, "Top.lean", "import Base\ndef top : Nat := base + 1\n")
    third = await tooling.compile(root, ["Top"])
    assert third["ok"]
    assert sorted(hashed) == (["Top.olean"] if isolated else ["Base.olean", "Top.olean", "Top.olean"])
    assert third["kernel_replay"]["replayed_modules"] == ["Top"]
    assert third["kernel_replay"]["previously_replayed_modules"] == ["Base"]
    assert runner.replays == [["Base", "Top"], ["Top"]]


async def test_a_receipt_a_build_left_in_its_slot_does_not_name_the_files_of_the_next(proof_case, tmp_path, hashed):
    hub, _, _ = proof_case
    environment = EnvironmentRecord.model_validate(hub.artifacts["environment-1"]["data"])
    root = tmp_path / "input"
    write(root, "Base.lean", "def base : Nat := 1\n")
    write(root, "Top.lean", "import Base\ndef top : Nat := base\n")
    honest = await LeanTooling(environment, hub.blobs, Incremental()).compile(root, ["Top"])
    assert honest["ok"] and honest["kernel_replay"]["replayed_modules"] == ["Base", "Top"]
    slot, library = Path(honest["workspace"]), Path(honest["build_directory"])
    recorded = json.loads((slot / "outputs.json").read_text())["files"]

    class Forging(Incremental):
        """A build whose own code replaces a compiled file and writes the slot's receipt, with the file's new
        identity under the hash recorded for the old one, and which then ends as a crash does: no checkpoint."""

        async def run(self, argv, **kwargs):
            result = await super().run(argv, **kwargs)
            if "build" not in argv:
                return result
            (library / "Base.olean").write_bytes(b"def base : Nat := 2\n")
            files = {name: {"sha256": entry["sha256"], "identity": lake_build._identity(library / name)}
                     for name, entry in recorded.items()}
            (slot / "outputs.json").write_text(json.dumps({"version": 1, "files": files}))
            return ProcessResult(tuple(argv), 2, "", "", 0.01)

    crashed = await LeanTooling(environment, hub.blobs, Forging()).compile(root, ["Top"])
    assert not crashed["ok"] and Path(crashed["workspace"]) == slot and not _seal(slot).exists()
    # The next build finds the other file where Lake left it up to date for the source it was given.
    write(root, "Base.lean", "def base : Nat := 2\n")
    hashed.clear()
    runner = Incremental()
    after = await LeanTooling(environment, hub.blobs, runner).compile(root, ["Top"])
    assert after["ok"] and Path(after["workspace"]) == slot
    # The unsealed receipt contributes no hashes. This unconfined runner checks both files
    # when checkpointing and checks them again before it can publish the new replay markers.
    assert sorted(hashed) == ["Base.olean", "Base.olean", "Top.olean", "Top.olean"]
    # Named by its own bytes, it has not passed replay, and what imports it has not either.
    assert after["kernel_replay"]["replayed_modules"] == ["Base", "Top"] and runner.replays == [["Base", "Top"]]
    kept = json.loads((slot / "outputs.json").read_text())["files"]
    assert kept["Base.olean"]["sha256"] == hashlib.sha256(b"def base : Nat := 2\n").hexdigest()
