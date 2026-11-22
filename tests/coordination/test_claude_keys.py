"""Keys kept for Claude's key profiles: kept, used and forgotten from the Claude tab or taskctl, and
never shown, recorded or sent back."""
from __future__ import annotations

import json
import os

import pytest
from fastapi.testclient import TestClient

from formal_geyser.coordination.api import create_app
from formal_geyser.coordination.claude_keys import (
    LIMITED_MS,
    SWITCH_GRACE_MS,
    after_limit,
    list_keys,
    mask,
    note_limited,
    remove_key,
    save_key,
    use_key,
)
from formal_geyser.coordination.claude_profiles import api_key_file
from formal_geyser.coordination.config import initialize
from formal_geyser.coordination.hub import Hub
from formal_geyser.coordination.models import (
    ClaudeConfig,
    OpenAIGatewayConfig,
    OpenAIModelConfig,
    ProjectConfig,
)

CONSOLE_A = "sk-ant-api03-first-key-0123456789abcdef"
CONSOLE_B = "sk-ant-api03-second-key-9876543210fedcba"
OPENAI_A = "sk-proj-openai-key-aaaaaaaaaaaaaaaa1111"
SECRETS = (CONSOLE_A, CONSOLE_B, OPENAI_A)


def _config(tmp_path) -> ClaudeConfig:
    return ClaudeConfig(home=str(tmp_path / "claude"), profiles=["main", "console", "pro"],
                        api_key_profiles=["console"], openai_profiles=["pro"],
                        openai=OpenAIGatewayConfig(model="gpt-test", models={"gpt-test": OpenAIModelConfig()}))


def test_keys_are_kept_used_and_forgotten_and_shown_by_label_and_mask(tmp_path):
    config = _config(tmp_path)
    assert list_keys(config) == {"console": {"provider": "anthropic", "keys": [], "active": None},
                                 "pro": {"provider": "openai", "keys": [], "active": None}}
    first = save_key(config, "console", CONSOLE_A + "\n", " First ", use=True, now=1000)
    assert first["label"] == "First" and first["in_use"] and first["mask"] == "sk-ant-…cdef" and "key" not in first
    key_file = api_key_file(config, "console")
    assert key_file is not None and key_file.read_text() == CONSOLE_A
    second = save_key(config, "console", CONSOLE_B, "Second", use=False, now=2000)
    assert not second["in_use"] and key_file.read_text() == CONSOLE_A
    # Kept once: the same key again only takes the new label.
    assert save_key(config, "console", CONSOLE_A, "First again", use=False, now=3000)["id"] == first["id"]
    listed = list_keys(config)["console"]
    assert [(key["label"], key["in_use"]) for key in listed["keys"]] == [("First again", True), ("Second", False)]
    assert listed["active"] == {"mask": mask(CONSOLE_A), "kept": True}
    use_key(config, "console", second["id"], now=4000)
    assert key_file.read_text() == CONSOLE_B
    note_limited(config, "console", "Credit balance is too low", now=5000)
    keys = list_keys(config)["console"]["keys"]
    assert (keys[1]["limited_at"], keys[1]["limited_reason"], keys[1]["used_at"]) == (5000, "Credit balance is too low", 4000)
    assert keys[0]["limited_at"] is None
    # A key written before keys were kept is in use but not among them.
    key_file.write_text("sk-ant-api03-handwritten-key-000000000000")
    assert list_keys(config)["console"]["active"] == {"mask": "sk-ant-…0000", "kept": False}
    use_key(config, "console", second["id"], now=6000)
    # Forgetting the key in use leaves the profile without a key.
    assert remove_key(config, "console", second["id"])["in_use"] and not key_file.exists()
    assert list_keys(config)["console"]["active"] is None
    # The OpenAI profile's keys are its own, beside its key file.
    save_key(config, "pro", OPENAI_A, "Pro500", use=True, now=7000)
    pro = api_key_file(config, "pro")
    assert pro is not None and pro.read_text() == OPENAI_A
    if os.name == "posix":
        saved = pro.parent / ".saved" / "pro"
        assert saved.stat().st_mode & 0o777 == 0o700
        assert all(path.stat().st_mode & 0o777 == 0o600 for path in saved.iterdir())
    assert not any(secret in json.dumps(list_keys(config)) for secret in SECRETS)


def test_invalid_keys_labels_profiles_and_ids_are_refused_without_repeating_the_key(tmp_path):
    config = _config(tmp_path)
    for profile, key, label, match in (("main", CONSOLE_A, "x", "bills a key"), ("console", "two words", "x", "one API key"),
                                       ("console", CONSOLE_A, "  ", "label"), ("console", CONSOLE_A, "bad\nlabel", "label")):
        with pytest.raises(ValueError, match=match) as refused:
            save_key(config, profile, key, label, use=True, now=1)
        assert CONSOLE_A not in str(refused.value)
    for key_id in ("../../etc/passwd", "0" * 16, None):
        with pytest.raises(ValueError, match="No such kept key"):
            use_key(config, "console", key_id, now=1)


def test_the_claude_tab_keeps_and_switches_keys_and_nothing_in_the_project_holds_one(tmp_path):
    project = tmp_path / "project"
    initialize(project, ProjectConfig(claude=_config(tmp_path)))
    with TestClient(create_app(project)) as client:
        assert client.get("/v1/runtime/claude-keys").json()["profiles"]["console"]["keys"] == []
        kept = client.post("/v1/runtime/claude-keys/save", json={"profile": "console", "label": "First", "key": CONSOLE_A})
        assert kept.status_code == 200, kept.text
        assert CONSOLE_A not in kept.text and kept.json()["profiles"]["console"]["keys"][0]["in_use"]  # In use by default.
        second = client.post("/v1/runtime/claude-keys/save",
                             json={"profile": "console", "label": "Second", "key": CONSOLE_B, "use": False}).json()
        second_id = next(key["id"] for key in second["profiles"]["console"]["keys"] if key["label"] == "Second")
        used = client.post("/v1/runtime/claude-keys/use", json={"profile": "console", "id": second_id})
        assert used.status_code == 200 and used.json()["profiles"]["console"]["active"]["mask"] == mask(CONSOLE_B)
        # The profile counts as signed in with its key; its history names the label and mask only.
        profiles = client.get("/v1/runtime/claude-profiles").json()
        assert next(item for item in profiles["profiles"] if item["name"] == "console")["signed_in"] is True
        assert [item["reason"] for item in profiles["history"] if item["kind"] == "key"][:2] == [
            "in use: Second (" + mask(CONSOLE_B) + ")", "kept: Second (" + mask(CONSOLE_B) + ")"]
        # Refusals never repeat what was sent.
        for body in ({"profile": "main", "label": "x", "key": CONSOLE_A}, {"profile": "console", "label": "", "key": CONSOLE_A},
                     {"profile": "console", "label": "x", "key": CONSOLE_A, "use": "yes"}):
            refused = client.post("/v1/runtime/claude-keys/save", json=body)
            assert refused.status_code == 422 and CONSOLE_A not in refused.text
        assert client.post("/v1/runtime/claude-keys/save", content=b"not json").status_code == 422
        assert client.post("/v1/runtime/claude-keys/other", json={"profile": "console"}).status_code == 404
        removed = client.post("/v1/runtime/claude-keys/remove", json={"profile": "console", "id": second_id})
        assert removed.status_code == 200 and removed.json()["profiles"]["console"]["active"] is None
    # No file of the project, its database and its events included, holds a key.
    for path in project.rglob("*"):
        if path.is_file():
            data = path.read_bytes()
            assert not any(secret.encode() in data for secret in SECRETS), path


async def test_a_limit_is_noted_on_the_key_in_use(tmp_path):
    project = tmp_path / "project"
    initialize(project, ProjectConfig(claude=_config(tmp_path)))
    hub = Hub(project)
    now = [1_800_000_000_000]
    hub.clock = lambda: now[0]
    try:
        await hub.claude_key_command("save", {"profile": "pro", "label": "Pro500", "key": OPENAI_A})
        now[0] += SWITCH_GRACE_MS + 1  # A report this late is the key's own, not the one's before it.
        await hub.claude_limit_reached("pro", "OpenAI: You exceeded your current quota")
        key = (await hub.claude_keys())["profiles"]["pro"]["keys"][0]
        assert key["limited_reason"] == "OpenAI: You exceeded your current quota" and key["limited_at"]
    finally:
        await hub.close()


OPENAI_B = "sk-proj-openai-key-bbbbbbbbbbbbbbbb2222"
OPENAI_C = "sk-proj-openai-key-cccccccccccccccc3333"


def test_a_refused_or_spent_key_gives_way_to_the_next_kept_key(tmp_path):
    config = _config(tmp_path)
    now = 1_800_000_000_000
    for offset, (key, label) in enumerate(((OPENAI_A, "A"), (OPENAI_B, "B"), (OPENAI_C, "C"))):
        save_key(config, "pro", key, label, use=label == "A", now=now + offset)
    key_file = api_key_file(config, "pro")
    assert key_file is not None and key_file.read_text() == OPENAI_A
    # Reported within the grace after A was put in use: the key before's report; nothing changes.
    assert after_limit(config, "pro", "quota", now=now + 1_000) == {"stale": True}
    assert key_file.read_text() == OPENAI_A and list_keys(config)["pro"]["keys"][0]["limited_at"] is None
    now += SWITCH_GRACE_MS + 1
    switched = after_limit(config, "pro", "OpenAI: You exceeded your current quota", now=now)["switched"]
    assert (switched["from"]["label"], switched["to"]["label"], switched["to"]["in_use"]) == ("A", "B", True)
    assert key_file.read_text() == OPENAI_B
    # B fails too, later: C, the next one; A is skipped while its own failure is recent.
    now += SWITCH_GRACE_MS + 1
    assert after_limit(config, "pro", "refused", now=now)["switched"]["to"]["label"] == "C"
    now += SWITCH_GRACE_MS + 1
    assert after_limit(config, "pro", "refused", now=now) == {}  # A and B failed within the hour: none left.
    assert key_file.read_text() == OPENAI_C
    assert [bool(key["limited_at"]) for key in list_keys(config)["pro"]["keys"]] == [True, True, True]
    # An hour after A's failure, A may be used again.
    assert after_limit(config, "pro", "refused", now=now + LIMITED_MS)["switched"]["to"]["label"] == "A"
    # A profile whose key file holds a key not kept here gives way to its first kept key.
    key_file.write_text("sk-proj-handwritten-key-dddddddddddd4444")
    assert after_limit(config, "pro", "refused", now=now + 2 * LIMITED_MS)["switched"]["from"]["label"] == "a key not kept here"


async def test_the_profile_goes_on_with_its_next_key_and_is_set_aside_only_without_one(tmp_path):
    project = tmp_path / "project"
    initialize(project, ProjectConfig(claude=_config(tmp_path)))
    hub = Hub(project)
    now = [1_800_000_000_000]
    hub.clock = lambda: now[0]
    try:
        await hub.claude_key_command("save", {"profile": "pro", "label": "A", "key": OPENAI_A})
        now[0] += 1  # Kept in a known order: kept keys are ordered by when they were kept.
        await hub.claude_key_command("save", {"profile": "pro", "label": "B", "key": OPENAI_B, "use": False})
        ids = {key["label"]: key["id"] for key in (await hub.claude_keys())["profiles"]["pro"]["keys"]}
        await hub.claude_key_command("use", {"profile": "pro", "id": ids["A"]})
        now[0] += SWITCH_GRACE_MS + 1
        await hub.claude_limit_reached("pro", "OpenAI: You exceeded your current quota")
        view = await hub.claude_profiles()
        pro = next(item for item in view["profiles"] if item["name"] == "pro")
        assert pro["limited_until"] is None and pro["signed_in"] is True
        assert view["history"][0]["kind"] == "key" and view["history"][0]["reason"].startswith("in use by itself: B (")
        keys = (await hub.claude_keys())["profiles"]["pro"]["keys"]
        assert [(key["label"], key["in_use"], bool(key["limited_at"])) for key in keys] == [("A", False, True), ("B", True, False)]
        # Turns that began with A report it after the switch: nothing more happens.
        now[0] += 5_000
        await hub.claude_limit_reached("pro", "OpenAI: You exceeded your current quota")
        assert next(item for item in (await hub.claude_profiles())["profiles"] if item["name"] == "pro")["limited_until"] is None
        # B fails as well, later: no usable key is left, and the profile is set aside as before.
        now[0] += SWITCH_GRACE_MS + 1
        await hub.claude_limit_reached("pro", "OpenAI: You exceeded your current quota")
        pro = next(item for item in (await hub.claude_profiles())["profiles"] if item["name"] == "pro")
        assert pro["limited_until"] == now[0] + 3_600_000
    finally:
        await hub.close()
