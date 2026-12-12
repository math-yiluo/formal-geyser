"""Continuing a public branch that another instance published: the operator adopts its head before
this project's first synchronization, and the publications go on from there."""
from __future__ import annotations

import os
import subprocess

import pytest
from typer.testing import CliRunner

from formal_geyser.coordination.cli import app
from formal_geyser.coordination.errors import HubError
from formal_geyser.coordination.git_sync import GitSyncService
from formal_geyser.coordination.git_transport import GitSyncTransport
from tests.coordination.test_git_sync import case, json_bytes  # noqa: F401  (fixture)
from tests.coordination.test_git_transport import push_external

FOREIGN = {"taskhub/sync.json": json_bytes({"project_id": "another-project"}),
           "foreign.md": b"Published by the instance before this one.\n"}


async def refused(service, commit) -> str:
    with pytest.raises(HubError) as caught:
        await service.adopt(commit)
    return caught.value.code


async def test_an_adopted_head_is_the_parent_of_the_first_publication(case):  # noqa: F811
    foreign = case.transport.seed("main", FOREIGN)
    # Unasked, another history is never published onto, and the refusal names the way.
    first = await case.service.once()
    assert first["state"] == "error" and "taskctl sync adopt" in first["error"]["message"]
    assert case.transport.branches["main"] == foreign and ("publish_project", "main") not in case.transport.calls
    # Only the branch's present head, named in full, is adopted.
    assert await refused(case.service, "main") == "INVALID_INPUT"
    assert await refused(case.service, foreign[:12]) == "INVALID_INPUT"
    assert await refused(case.service, "0" * 40) == "SYNC_REMOTE_HEAD_DIFFERS"
    assert (await case.service.status())["main_head"] is None
    adopted = await case.service.adopt(foreign)
    assert adopted["adopted"] == foreign and adopted["branch"] == "main"
    assert case.transport.branches["main"] == foreign  # Nothing is pushed by adopting.
    assert (await case.service.status())["main_head"] == foreign
    second = await case.service.once()
    assert second["state"] == "synced" and second["main"]["changed"], second
    head = second["main"]["head"]
    assert head != foreign and case.transport.branches["main"] == head
    # The tree is this project's: its source and its state, and nothing of the adopted tree.
    files = case.transport.files(head)
    assert files["document.md"] == b"Reviewed base document.\n" and "foreign.md" not in files
    assert b"another-project" not in files["taskhub/sync.json"]
    # A project that has synchronized adopts nothing more.
    assert await refused(case.service, head) == "SYNC_ALREADY_STARTED"
    assert (await case.service.once())["main"] == {"head": head, "changed": False}


async def test_nothing_is_adopted_from_an_empty_remote(case):  # noqa: F811
    assert await refused(case.service, "0" * 40) == "SYNC_NOTHING_TO_ADOPT"
    assert (await case.service.once())["state"] == "synced"


def git(remote, *arguments: str) -> str:
    environment = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    environment.update({"GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"})
    return subprocess.run(["git", "--git-dir", str(remote), *arguments], check=True, capture_output=True,
                          timeout=15, env=environment).stdout.decode("utf-8")


async def test_with_real_git_the_history_goes_on_from_the_adopted_commit(case, tmp_path):  # noqa: F811
    subprocess.run(["git", "init", "--bare", "--template=", "--initial-branch=main", str(case.remote)],
                   check=True, capture_output=True, timeout=15,
                   env={**os.environ, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"})
    other = GitSyncTransport(tmp_path / "other-client", str(case.remote))
    other.initialize()
    earlier = await push_external(other, case.remote, {"foreign.md": b"First.\n"})
    foreign = await push_external(other, case.remote, FOREIGN, parent=earlier)
    service = GitSyncService(case.hub, transport=GitSyncTransport(case.hub.state_dir, str(case.remote)))
    assert (await service.once())["state"] == "error"
    assert git(case.remote, "rev-parse", "main").strip() == foreign
    assert (await service.adopt(foreign))["adopted"] == foreign
    result = await service.once()
    assert result["state"] == "synced", result
    head = result["main"]["head"]
    # One new commit on the old history: its parents are the adopted head and the reviewed source.
    assert git(case.remote, "rev-list", "--parents", "-n", "1", head).split() == [head, foreign, case.base]
    assert git(case.remote, "rev-list", "--first-parent", head).split() == [head, foreign, earlier]
    names = git(case.remote, "ls-tree", "-r", "--name-only", head).splitlines()
    assert "document.md" in names and "foreign.md" not in names and "taskhub/sync.json" in names
    # Later publications are ordinary children.
    assert (await service.once())["main"] == {"head": head, "changed": False}


def test_taskctl_adopts_for_a_stopped_project_only(case):  # noqa: F811
    result = CliRunner().invoke(app, ["--project", str(case.root), "--url", "http://127.0.0.1:1", "sync",
                                      "adopt", "0" * 40])
    said = result.output + (result.stderr if getattr(result, "stderr_bytes", None) else "")
    assert result.exit_code == 1 and "without --url" in said
