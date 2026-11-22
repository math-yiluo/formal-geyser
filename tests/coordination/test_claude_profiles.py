"""Claude subscription profiles used one at a time: a conversation is stored once whichever profile
runs it, a usage limit moves Claude to the next profile, and Claude waits only while every profile is
at its limit, until the first reset."""
from __future__ import annotations

import datetime as dt
import os
from pathlib import Path
from uuid import uuid4
from zoneinfo import ZoneInfo

import pytest

from formal_geyser.coordination.claude_profiles import (
    UNKNOWN_RESET_MS,
    api_key_file,
    key_provider,
    parse_limit,
    prepare_profile,
    profile_files,
    profile_home,
    profile_homes,
)
from formal_geyser.coordination.config import initialize
from formal_geyser.coordination.errors import HubError
from formal_geyser.coordination.hub import Hub
from formal_geyser.coordination.models import (
    Actor,
    ClaudeConfig,
    Command,
    OpenAIGatewayConfig,
    OpenAIModelConfig,
    ProjectConfig,
    Role,
)
from formal_geyser.coordination.native_permissions import protected_reads
from formal_geyser.coordination.runtime.claude_bridge import read_session, write_session
from formal_geyser.coordination.runtime.helpers import DecisionHelpers

NOW = 1_800_000_000_000
NAMES = ["main", "second", "third"]


def claude(tmp_path, names=NAMES) -> ClaudeConfig:
    return ClaudeConfig(home=str(tmp_path / "claude"), profiles=names)


def sign_in(config: ClaudeConfig, *names: str) -> None:
    for name in names:
        home = prepare_profile(config, name)
        (home / ".credentials.json").write_text("{}", encoding="utf-8")


async def command(hub, name, payload, role=Role.OPERATOR):
    return await hub.execute(Command(name=name, payload=payload, key=uuid4().hex), Actor(role=role))


@pytest.fixture
async def hub(tmp_path):
    config = claude(tmp_path)
    initialize(tmp_path / "project", ProjectConfig(claude=config))
    sign_in(config, *NAMES)
    hub = Hub(tmp_path / "project")
    now = [NOW]
    hub.clock = lambda: now[0]
    hub.now = now
    await hub.refresh_claude_profiles()
    try:
        yield hub
    finally:
        await hub.close()


def test_profile_names_are_checked():
    for names in (["main", "main"], ["has space"], ["-dash-first"], ["x" * 33]):
        with pytest.raises(ValueError):
            ClaudeConfig(home="/h", profiles=names)
    assert ClaudeConfig(home="/h", profiles=["main", "alt.2", "c_3"]).profiles == ["main", "alt.2", "c_3"]


def test_a_conversation_is_stored_once_whichever_profile_runs_it(tmp_path):
    config = claude(tmp_path)
    files = profile_files(config)
    main, second = profile_home(config, "main"), profile_home(config, "second")
    assert main == tmp_path / "claude" and second == tmp_path / "claude" / "profiles" / "second"
    assert files["second"]["problem"] is None and files["second"]["signed_in"] is False
    for entry in ("projects", "task-based", "session-env", "sessions", "shell-snapshots"):
        assert (second / entry).is_symlink() and (second / entry).resolve() == (main / entry).resolve()
    # Started under one profile, continued under another: the same records, in one place.
    session = str(uuid4())
    write_session(main, {"session_id": session, "format": 1, "turns": ["first"]})
    record = read_session(second, session)
    write_session(second, {**record, "turns": [*record["turns"], "second"]})
    assert read_session(main, session)["turns"] == ["first", "second"]
    transcript = second / "projects" / "task-based" / (session + ".jsonl")
    transcript.parent.mkdir(parents=True, exist_ok=True)
    transcript.write_text("{}\n", encoding="utf-8")
    assert (main / "projects" / "task-based" / (session + ".jsonl")).read_text(encoding="utf-8") == "{}\n"
    # Each profile keeps only its own sign-in.
    assert not (second / ".credentials.json").is_symlink()


def test_a_profile_with_conversations_of_its_own_is_refused(tmp_path):
    config = claude(tmp_path, ["main", "second"])
    second = profile_home(config, "second")
    (second / "projects" / "task-based").mkdir(parents=True)
    (second / "projects" / "task-based" / "old.jsonl").write_text("{}\n", encoding="utf-8")
    assert "keeps conversations of its own" in profile_files(config)["second"]["problem"]
    # An empty directory that Claude Code made in place of a link is replaced.
    (second / "projects" / "task-based" / "old.jsonl").unlink()
    (second / "projects" / "task-based").rmdir()
    assert profile_files(config)["second"]["problem"] is None
    assert (second / "projects").is_symlink()


def test_without_profiles_the_home_is_the_only_one(tmp_path):
    config = ClaudeConfig(home=str(tmp_path / "claude"))
    assert profile_homes(config) == [str(tmp_path / "claude")]
    assert profile_homes(ClaudeConfig()) == []


def test_reset_times_and_kinds_are_read_from_either_report():
    assert parse_limit("Claude subscription limit reached (five_hour); resets at 1800003600", NOW) == (
        1_800_003_600_000, "5h")
    assert parse_limit("Claude subscription limit reached (seven_day_opus); resets at 1800300000", NOW)[1] == "weekly"
    # The older message without its kind keeps working.
    assert parse_limit("Claude subscription limit reached; resets at 1800003600", NOW) == (1_800_003_600_000, "unknown")
    denver = ZoneInfo("America/Denver")
    now = dt.datetime(2026, 10, 25, 10, 0, tzinfo=denver)
    until, kind = parse_limit("Claude Code ended the turn: You've hit your session limit · resets 1:30pm (America/Denver)",
                              int(now.timestamp() * 1000))
    assert (dt.datetime.fromtimestamp(until / 1000, denver), kind) == (now.replace(hour=13, minute=30), "5h")
    # A time already past today is tomorrow's.
    until, _ = parse_limit("You've hit your session limit · resets 7am (America/Denver)", int(now.timestamp() * 1000))
    assert dt.datetime.fromtimestamp(until / 1000, denver) == now.replace(hour=7) + dt.timedelta(days=1)
    until, kind = parse_limit("You've hit your weekly limit · resets Oct 28, 9am (America/Denver)", int(now.timestamp() * 1000))
    assert (dt.datetime.fromtimestamp(until / 1000, denver), kind) == (now.replace(day=28, hour=9), "weekly")
    assert parse_limit("Limit reached", NOW) == (NOW + UNKNOWN_RESET_MS, "unknown")


async def test_a_limit_moves_claude_to_the_next_profile_and_back_only_when_needed(hub):
    async def chosen():
        return (await hub.claude_session_profile())["name"]

    async def hold():
        return await hub.db.read(lambda c: hub._dispatch_hold(c, "claude"))

    assert await chosen() == "main"
    await hub.claude_limit_reached("main", "Claude subscription limit reached (five_hour); resets at 1800003600")
    profile = await hub.claude_session_profile()
    assert profile == {"name": "second", "home": str(profile_home(hub.config.claude, "second"))}
    # Another conversation still running on the old profile reports the same limit: nothing moves.
    await hub.claude_limit_reached("main", "You've hit your session limit")
    assert await chosen() == "second" and await hold() is None
    await hub.claude_limit_reached("second", "Claude subscription limit reached (seven_day); resets at 1800500000")
    await hub.claude_limit_reached("third", "Claude subscription limit reached (five_hour); resets at 1800007200")
    held = await hold()
    assert (held["code"], held["until"], held["backend"]) == ("claudeProfilesLimited", 1_800_003_600_000, "claude")
    view = (await hub.backend_status())["claude_profiles"]
    assert view["held_until"] == 1_800_003_600_000 and view["selected"] == "third"
    assert [(item["name"], item["limit_type"]) for item in view["profiles"]] == [
        ("main", "5h"), ("second", "weekly"), ("third", "5h")]
    # The first reset ends the hold by itself, and the next session moves to the reset profile.
    hub.now[0] = 1_800_003_600_001
    assert await hold() is None
    assert await chosen() == "main"
    # It stays there after a profile earlier in the order resets: it moves only when limited.
    hub.now[0] = 1_800_007_200_001
    assert await chosen() == "main"
    assert (await hub.claude_profile_summary()) == {"selected": "main", "held_until": None, "held": None, "count": 3}


async def test_claude_stays_on_a_working_profile_when_one_ahead_resets(hub):
    async def chosen():
        return (await hub.claude_session_profile())["name"]

    assert await chosen() == "main"
    await hub.claude_limit_reached("main", "Claude subscription limit reached (five_hour); resets at 1800003600")
    assert await chosen() == "second"
    hub.now[0] = 1_800_003_600_001  # main has reset; second still works.
    assert await chosen() == "second"


async def test_profiles_that_cannot_be_used_are_passed_over(hub):
    (profile_home(hub.config.claude, "second") / ".credentials.json").unlink()
    await hub.refresh_claude_profiles()
    await hub.claude_limit_reached("main", "resets at 1800003600")
    assert (await hub.claude_session_profile())["name"] == "third"
    await hub.claude_limit_reached("third", "resets at 1800003600")
    # The profile without a sign-in does not count as available; the others are limited.
    assert (await hub.db.read(lambda c: hub._dispatch_hold(c, "claude")))["code"] == "claudeProfilesLimited"


async def test_the_operator_selects_a_profile_and_clears_its_limit(hub):
    await hub.claude_limit_reached("main", "resets at 1800003600")
    view = await command(hub, "runtime.select_claude_profile", {"profile": "main"})
    assert view["selected"] == "main" and view["profiles"][0]["limited_until"] is None
    assert (await hub.claude_session_profile())["name"] == "main"
    (profile_home(hub.config.claude, "third") / ".credentials.json").unlink()
    await hub.refresh_claude_profiles()
    for payload, code in (({"profile": "fourth"}, "INVALID_INPUT"), ({"profile": "third"}, "PROFILE_UNUSABLE")):
        with pytest.raises(HubError) as error:
            await command(hub, "runtime.select_claude_profile", payload)
        assert error.value.code == code
    with pytest.raises(HubError):
        await command(hub, "runtime.select_claude_profile", {"profile": "second"}, role=Role.RUNNER)


async def test_a_profile_out_of_the_rotation_is_never_switched_to(hub):
    async def chosen():
        return (await hub.claude_session_profile())["name"]

    async def hold():
        return await hub.db.read(lambda c: hub._dispatch_hold(c, "claude"))

    def rotation(name, included):
        return command(hub, "runtime.set_claude_profile_rotation", {"profile": name, "in_rotation": included})

    # Taking the one in use out moves Claude to the next one in the rotation at once.
    view = await rotation("main", False)
    assert view["selected"] == "second" and [item["in_rotation"] for item in view["profiles"]] == [False, True, True]
    assert await chosen() == "second"
    # Limits pass over it too, and Claude waits for the first reset in the rotation.
    await hub.claude_limit_reached("second", "resets at 1800003600")
    assert await chosen() == "third"
    await hub.claude_limit_reached("third", "resets at 1800007200")
    held = await hold()
    assert (held["code"], held["until"]) == ("claudeProfilesLimited", 1_800_003_600_000)
    hub.now[0] = 1_800_003_600_001
    assert await hold() is None and await chosen() == "second"
    # With none in the rotation, Claude waits for the operator, not for a reset.
    await rotation("second", False)
    await rotation("third", False)
    held = await hold()
    assert (held["code"], held["until"]) == ("claudeProfilesUnavailable", None)
    assert (await hub.claude_profile_summary())["held"] == "claudeProfilesUnavailable"
    # Putting one back in moves Claude there; selecting one by hand puts it back in.
    hub.now[0] = 1_800_007_200_001
    view = await rotation("third", True)
    assert view["selected"] == "third" and view["hold"] is None
    view = await command(hub, "runtime.select_claude_profile", {"profile": "main"})
    assert view["selected"] == "main" and view["profiles"][0]["in_rotation"] is True
    history = [(item["kind"], item["profile"], item["reason"]) for item in reversed(view["history"])]
    assert history[:2] == [("excluded", "main", None), ("selected", "second", "excluded")]
    assert history[-4:] == [("included", "third", None), ("selected", "third", "excluded"), ("included", "main", None),
                            ("selected", "main", "operator")]
    for payload in ({"profile": "fourth", "in_rotation": False}, {"profile": "main", "in_rotation": "no"}):
        with pytest.raises(HubError) as error:
            await command(hub, "runtime.set_claude_profile_rotation", payload)
        assert error.value.code == "INVALID_INPUT"


class FakeHub:
    def __init__(self):
        self.calls = []

    async def hold_dispatch(self, code, detail, *, subject_id, worker_id=None):
        self.calls.append(("hold", code))
        return True

    async def claude_limit_reached(self, profile, detail, *, subject_id=None, worker_id=None):
        self.calls.append(("limit", profile))
        if profile == "broken":
            raise RuntimeError("database unavailable")


class Runner(DecisionHelpers):
    def __init__(self):
        self.hub = FakeHub()


class Harness:
    def __init__(self, profile):
        self.claude_profile = profile


async def test_a_claude_usage_limit_is_recorded_for_its_profile_not_held():
    runner = Runner()
    limit = {"code": "claudeUsageLimit", "message": "Claude subscription limit reached; resets at 1800003600"}
    await runner._note_account_hold(limit, subject_id="a", worker_id="w", harness=Harness("main"))
    assert runner.hub.calls == [("limit", "main")]
    # Unrecorded, or from an activation without a profile, it holds Claude.
    await runner._note_account_hold(limit, subject_id="a", worker_id="w", harness=Harness("broken"))
    await runner._note_account_hold(limit, subject_id="a", worker_id="w", harness=Harness(None))
    # Other account errors hold Claude too.
    await runner._note_account_hold({"code": "claudeSignInRequired", "message": "x"}, subject_id="a",
                                    worker_id="w", harness=Harness("main"))
    assert runner.hub.calls[1:] == [("limit", "broken"), ("hold", "claudeUsageLimit"), ("hold", "claudeUsageLimit"),
                                    ("hold", "claudeSignInRequired")]


def test_every_profiles_sign_in_is_protected(tmp_path, monkeypatch):
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(tmp_path / "missing-runtime"))
    config = claude(tmp_path)
    sign_in(config, *NAMES)
    protected = protected_reads(str(tmp_path / "codex"), profile_homes(config))
    assert {str((profile_home(config, name) / ".credentials.json").resolve()) for name in NAMES} <= set(protected)


async def test_the_claude_tab_keeps_each_limit_and_switch_once(hub):
    await hub.claude_limit_reached("main", "Claude subscription limit reached (five_hour); resets at 1800003600")
    await hub.claude_limit_reached("main", "You've hit your session limit")  # The same limit, reported again.
    await hub.claude_limit_reached("second", "Claude subscription limit reached (seven_day); resets at 1800500000")
    await hub.claude_limit_reached("third", "resets at 1800007200")
    view = await hub.claude_profiles()
    assert [(item["kind"], item["profile"], item["reason"]) for item in reversed(view["history"])] == [
        ("limited", "main", None), ("selected", "second", "limit"), ("limited", "second", None),
        ("selected", "third", "limit"), ("limited", "third", None), ("all_limited", None, None)]
    assert view["history"][0]["until"] == 1_800_003_600_000
    assert [item["last_limited_at"] for item in view["profiles"]] == [NOW, NOW, NOW]
    await command(hub, "runtime.select_claude_profile", {"profile": "main"})
    latest = (await hub.claude_profiles())["history"][0]
    assert (latest["kind"], latest["profile"], latest["previous"], latest["reason"]) == ("selected", "main", "third", "operator")


def test_api_key_profiles_are_configured_profiles():
    assert ClaudeConfig(home="/h", profiles=["main", "console"], api_key_profiles=["console"]).api_key_profiles == ["console"]
    for keyed in (["other"], ["console", "console"]):
        with pytest.raises(ValueError, match="api_key_profiles"):
            ClaudeConfig(home="/h", profiles=["main", "console"], api_key_profiles=keyed)
    assert api_key_file(ClaudeConfig(home="/h", profiles=["main", "console"], api_key_profiles=["console"]), "main") is None


KEYED = ["main", "second", "console"]


def write_key(config: ClaudeConfig, name: str, written_at_ms: int) -> None:
    key = api_key_file(config, name)
    assert key is not None
    key.parent.mkdir(parents=True, exist_ok=True)
    key.write_text("sk-ant-test", encoding="ascii")
    os.utime(key, ns=(written_at_ms * 1_000_000, written_at_ms * 1_000_000))


@pytest.fixture
async def keyed_hub(tmp_path):
    config = ClaudeConfig(home=str(tmp_path / "claude"), profiles=KEYED, api_key_profiles=["console"])
    initialize(tmp_path / "project", ProjectConfig(claude=config))
    sign_in(config, "main", "second")
    hub = Hub(tmp_path / "project")
    now = [NOW]
    hub.clock = lambda: now[0]
    hub.now = now
    await hub.refresh_claude_profiles()
    try:
        yield hub
    finally:
        await hub.close()


async def test_an_api_key_profile_is_usable_while_its_key_file_holds_a_key(keyed_hub, tmp_path):
    config = keyed_hub.config.claude
    files = profile_files(config)
    key = tmp_path / "claude" / "api-keys" / "console"
    # The keys' directory exists (only its owner may enter it) before any key is written.
    assert files["console"] == {"home": str(profile_home(config, "console")), "signed_in": False,
                                "api_key": str(key), "api_key_at": None, "problem": None}
    assert key.parent.is_dir() and (os.name != "posix" or key.parent.stat().st_mode & 0o777 == 0o700)
    assert "api_key" not in files["main"]
    with pytest.raises(HubError, match="taskctl backend claude-key console"):
        await command(keyed_hub, "runtime.select_claude_profile", {"profile": "console"})
    key.write_text("", encoding="ascii")
    assert profile_files(config)["console"]["signed_in"] is False
    write_key(config, "console", NOW - 60_000)
    assert profile_files(config)["console"]["signed_in"] is True
    assert profile_files(config)["console"]["api_key_at"] == NOW - 60_000
    await keyed_hub.refresh_claude_profiles()
    view = await command(keyed_hub, "runtime.select_claude_profile", {"profile": "console"})
    assert [item["api_key"] for item in view["profiles"]] == [True, False, False]  # console now first
    assert await keyed_hub.claude_session_profile() == {"name": "console", "home": str(profile_home(config, "console")),
                                                        "api_key": str(key), "provider": "anthropic"}
    assert [item["key_provider"] for item in view["profiles"]] == ["anthropic", None, None]


async def test_claude_leaves_an_api_key_profile_as_soon_as_a_profile_ahead_can_be_used(keyed_hub):
    config = keyed_hub.config.claude
    write_key(config, "console", NOW - 60_000)
    await keyed_hub.refresh_claude_profiles()

    async def chosen():
        return (await keyed_hub.claude_session_profile())["name"]

    async def hold():
        return await keyed_hub.db.read(lambda c: keyed_hub._dispatch_hold(c, "claude"))

    await keyed_hub.claude_limit_reached("main", "Claude subscription limit reached (five_hour); resets at 1800003600")
    await keyed_hub.claude_limit_reached("second", "Claude subscription limit reached (seven_day); resets at 1800500000")
    assert await chosen() == "console"
    # Out of credit: set aside for an hour, or until a new key is written.
    await keyed_hub.claude_limit_reached("console", "Credit balance is too low")
    assert (await hold())["code"] == "claudeProfilesLimited"
    view = await keyed_hub.claude_profiles()
    assert view["profiles"][2]["limited_until"] == NOW + 3_600_000
    write_key(config, "console", NOW + 1_000)
    await keyed_hub.refresh_claude_profiles()
    assert await hold() is None and await chosen() == "console"
    # The new key fails too: a limit of its own, from its own report.
    keyed_hub.now[0] = NOW + 120_000
    await keyed_hub.claude_limit_reached("console", "Credit balance is too low")
    limited = [item for item in (await keyed_hub.claude_profiles())["history"]
               if item["kind"] == "limited" and item["profile"] == "console"]
    assert [item["until"] for item in limited] == [NOW + 120_000 + 3_600_000, NOW + 3_600_000]
    write_key(config, "console", NOW + 130_000)
    await keyed_hub.refresh_claude_profiles()
    assert await chosen() == "console"
    # A subscription profile ahead of it resets: sessions go back to it at once, unlike between
    # subscription profiles (test_claude_stays_on_a_working_profile_when_one_ahead_resets).
    keyed_hub.now[0] = 1_800_003_600_001
    assert await chosen() == "main"
    history = [(item["kind"], item["profile"], item["reason"]) for item in (await keyed_hub.claude_profiles())["history"]]
    assert history[0] == ("selected", "main", "priority")


async def test_an_api_key_profiles_spending_is_added_up(keyed_hub):
    await keyed_hub.claude_spend_observed("console", {"costUsd": 0.25})
    keyed_hub.now[0] = NOW + 60_000
    await keyed_hub.claude_spend_observed("console", {"costUsd": 1.5})
    for ignored in ({"costUsd": -1}, {"costUsd": float("inf")}, {"costUsd": True}, {}):
        await keyed_hub.claude_spend_observed("console", ignored)
    await keyed_hub.claude_spend_observed("fourth", {"costUsd": 9.0})  # Not a configured profile.
    profiles = (await keyed_hub.claude_profiles())["profiles"]
    assert [(item["name"], item["spent_usd"], item["spent_since"]) for item in profiles] == [
        ("main", None, None), ("second", None, None), ("console", 1.75, NOW)]


async def test_a_refused_or_exhausted_key_sets_its_profile_aside_not_claude():
    runner = Runner()
    await runner._note_account_hold({"code": "claudeApiKeyUnusable", "message": "Credit balance is too low"},
                                    subject_id="a", worker_id="w", harness=Harness("console"))
    assert runner.hub.calls == [("limit", "console")]


def test_the_api_keys_are_protected(tmp_path, monkeypatch):
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(tmp_path / "missing-runtime"))
    config = ClaudeConfig(home=str(tmp_path / "claude"), profiles=[*KEYED, "pro"], api_key_profiles=["console"],
                          openai_profiles=["pro"], openai=OPENAI)
    profile_files(config)  # Makes the keys' directories.
    protected = protected_reads(str(tmp_path / "codex"), profile_homes(config))
    assert str((tmp_path / "claude" / "api-keys").resolve()) in protected
    assert str((tmp_path / "claude" / "openai-keys").resolve()) in protected


OPENAI = OpenAIGatewayConfig(model="gpt-test", small_model="gpt-small", models={
    "gpt-test": OpenAIModelConfig(context_tokens=400_000, input_usd=2.0, cached_input_usd=0.5, output_usd=10.0),
    "gpt-small": OpenAIModelConfig(context_tokens=200_000)})


def test_openai_profiles_are_configured_key_profiles_with_a_described_model():
    config = ClaudeConfig(home="/h", profiles=["main", "console", "pro"], api_key_profiles=["console"],
                          openai_profiles=["pro"], openai=OPENAI)
    assert api_key_file(config, "pro") == Path("/h") / "openai-keys" / "pro"
    assert api_key_file(config, "console") == Path("/h") / "api-keys" / "console" and api_key_file(config, "main") is None
    assert [key_provider(config, name) for name in ("main", "console", "pro")] == [None, "anthropic", "openai"]
    for broken, match in (({"openai_profiles": ["other"]}, "openai_profiles"),
                          ({"openai_profiles": ["pro", "pro"]}, "openai_profiles"),
                          ({"openai_profiles": ["console"]}, "not both"),
                          ({"openai": None}, r"\[claude.openai\]")):
        with pytest.raises(ValueError, match=match):
            ClaudeConfig(**{"home": "/h", "profiles": ["main", "console", "pro"], "api_key_profiles": ["console"],
                            "openai_profiles": ["pro"], "openai": OPENAI, **broken})
    with pytest.raises(ValueError, match="must describe 'gpt-other'"):
        OpenAIGatewayConfig(model="gpt-other", models={"gpt-test": OpenAIModelConfig()})
    with pytest.raises(ValueError, match="effort levels"):
        OpenAIGatewayConfig(model="gpt-test", efforts={"ultra": "ultra"}, models={"gpt-test": OpenAIModelConfig()})


async def test_an_openai_profile_rotates_like_a_key_profile_and_its_sessions_run_on_openai(tmp_path):
    config = ClaudeConfig(home=str(tmp_path / "claude"), profiles=["main", "pro"], openai_profiles=["pro"], openai=OPENAI)
    initialize(tmp_path / "project", ProjectConfig(claude=config))
    sign_in(config, "main")
    hub = Hub(tmp_path / "project")
    now = [NOW]
    hub.clock = lambda: now[0]
    try:
        await hub.refresh_claude_profiles()
        view = await hub.claude_profiles()
        assert [(item["name"], item["api_key"], item["key_provider"], item["signed_in"]) for item in view["profiles"]] == [
            ("main", False, None, True), ("pro", True, "openai", False)]
        with pytest.raises(HubError, match="taskctl backend claude-key pro"):
            await command(hub, "runtime.select_claude_profile", {"profile": "pro"})
        write_key(config, "pro", NOW - 60_000)
        await hub.refresh_claude_profiles()
        await command(hub, "runtime.select_claude_profile", {"profile": "pro"})
        assert await hub.claude_session_profile() == {
            "name": "pro", "home": str(profile_home(config, "pro")),
            "api_key": str(tmp_path / "claude" / "openai-keys" / "pro"), "provider": "openai"}
    finally:
        await hub.close()


async def test_reported_usage_is_shown_until_its_window_resets(hub):
    report = {"status": "allowed_warning", "rateLimitType": "five_hour", "utilization": 0.82, "resetsAt": 1800003600}
    await hub.claude_usage_observed("main", report)
    await hub.claude_usage_observed("main", {**report, "rateLimitType": "seven_day", "utilization": 0.4,
                                             "resetsAt": 1800500000, "status": "allowed"})
    for ignored in ({**report, "status": "unknown"}, {**report, "rateLimitType": None}):
        await hub.claude_usage_observed("main", ignored)
    await hub.claude_usage_observed("fourth", report)  # Not a configured profile.
    usage = (await hub.claude_profiles())["profiles"][0]["usage"]
    assert [(item["window"], item["status"], item["utilization"], item["resets_at"]) for item in usage] == [
        ("five_hour", "allowed_warning", 0.82, 1_800_003_600_000), ("seven_day", "allowed", 0.4, 1_800_500_000_000)]
    hub.now[0] = 1_800_003_600_001  # The 5-hour window has reset: what was reported for it no longer applies.
    assert [item["window"] for item in (await hub.claude_profiles())["profiles"][0]["usage"]] == ["seven_day"]


async def test_a_claude_activation_passes_usage_reports_to_its_handler(tmp_path):
    from types import SimpleNamespace

    from formal_geyser.coordination.runtime.claude import ClaudeHarness

    harness, seen = ClaudeHarness(claude(tmp_path)), []

    async def handler(info):
        seen.append(info["status"])
    harness.set_rate_limit_handler(handler)
    harness.session = SimpleNamespace(thread_id="thread")
    await harness._notification("account/rateLimit", {"threadId": "thread", "status": "allowed_warning"})
    await harness._notification("account/rateLimit", {"threadId": "other", "status": "rejected"})
    assert seen == ["allowed_warning"]
