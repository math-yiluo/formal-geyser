"""The keys kept for Claude's key profiles, and which one each profile uses.

A Console API key profile or an OpenAI profile (claude_profiles) bills the key in its key file,
which Claude Code or the session's OpenAI gateway reads. The operator may keep several keys for
such a profile and choose the one it uses, in the Claude tab or with ``taskctl backend
claude-key``: each kept key is a file of its own in ``<keys directory>/.saved/<profile>/``, which
no sandboxed command can read (the keys directory is hidden whole: native_permissions), and
using one writes it to the profile's key file in one step, so running conversations change keys
as they do when the file is written by hand (claude_profiles).

A key is never shown or sent back once kept. What is shown is its label, its first characters
and last four (``mask``), and when it was kept, last used, and last refused or out of credit.
Nothing but those reaches TaskHub's database, events or answers.

When the key in use is refused or out of credit, the next kept key that was not is put in use by
itself (``after_limit``); only a profile with no such key is set aside.
"""
from __future__ import annotations

import json
import re
import secrets
from pathlib import Path
from typing import Any

from .claude_profiles import api_key_file, key_provider, profile_names
from .models import ClaudeConfig
from .storage import atomic_write

SAVED = ".saved"
# A key: printable ASCII without spaces (Anthropic's are "sk-ant-...", OpenAI's "sk-...").
KEY_TEXT = re.compile(r"[!-~]{8,4096}")
LABEL_TEXT = re.compile(r"[^\x00-\x1f\x7f]{1,80}")
KEY_ID = re.compile(r"[0-9a-f]{16}")
REASON_CHARS = 300
# A kept key refused or out of credit is not put in use again by itself for this long (an API key
# profile's limit lasts as long: account_profiles.UNKNOWN_RESET_MS); the operator may use it at once.
LIMITED_MS = 3_600_000
# A refused or spent key reported this soon after another key was put in use is the key before's:
# Claude Code reads a Console key file again only every minute (claude_bridge.API_KEY_REFRESH_MS),
# and the turns that started with the old key end after the switch, each reporting it.
SWITCH_GRACE_MS = 120_000


def key_profiles(config: ClaudeConfig) -> list[str]:
    """The profiles that bill a key, in the configured order."""
    return [name for name in profile_names(config) if api_key_file(config, name) is not None]


def mask(key: str) -> str:
    """What is shown of a key: enough to tell keys apart, never enough to use one."""
    return (key[:7] if len(key) >= 24 else key[:3]) + "…" + key[-4:]


def _key_file(config: ClaudeConfig, profile: Any) -> Path:
    path = api_key_file(config, profile) if isinstance(profile, str) else None
    if path is None:
        raise ValueError("Expected a Claude profile that bills a key (claude.api_key_profiles or claude.openai_profiles)")
    return path


def _private(directory: Path) -> None:
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    directory.chmod(0o700)


def _saved(key_file: Path, profile: str) -> Path:
    return key_file.parent / SAVED / profile


def _read(path: Path) -> dict[str, Any] | None:
    try:
        record = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if (not isinstance(record, dict) or not isinstance(record.get("key"), str) or not KEY_ID.fullmatch(str(record.get("id")))
            or not isinstance(record.get("label"), str)):
        return None
    return record


def _write(directory: Path, record: dict[str, Any]) -> None:
    # mkstemp makes the file 0600; it is replaced in one step.
    atomic_write(directory / (record["id"] + ".json"), json.dumps(record, ensure_ascii=False).encode("utf-8"),
                 prefix=".key.")


def _records(directory: Path) -> list[dict[str, Any]]:
    found = [_read(path) for path in sorted(directory.glob("*.json"))] if directory.is_dir() else []
    return sorted((record for record in found if record is not None), key=lambda record: (record.get("saved_at") or 0,
                                                                                            record["id"]))


def _active(key_file: Path) -> str:
    try:
        return key_file.read_text(encoding="utf-8").strip()
    except OSError:
        return ""


def shown(record: dict[str, Any], active: str) -> dict[str, Any]:
    """A kept key as it is shown: everything but the key."""
    return {"id": record["id"], "label": record["label"], "mask": mask(record["key"]),
            "saved_at": record.get("saved_at"), "used_at": record.get("used_at"),
            "limited_at": record.get("limited_at"), "limited_reason": record.get("limited_reason"),
            "in_use": bool(active) and record["key"] == active}


def list_keys(config: ClaudeConfig) -> dict[str, Any]:
    """Each key profile's kept keys, the one in use marked, and the key its file holds now (shown
    as its mask, and whether it is one of the kept ones: one written before keys were kept is not)."""
    profiles = {}
    for name in key_profiles(config):
        key_file = _key_file(config, name)
        active = _active(key_file)
        keys = [shown(record, active) for record in _records(_saved(key_file, name))]
        profiles[name] = {"provider": key_provider(config, name), "keys": keys,
                          "active": {"mask": mask(active), "kept": any(key["in_use"] for key in keys)} if active else None}
    return profiles


def save_key(config: ClaudeConfig, profile: Any, key: Any, label: Any, *, use: bool, now: int) -> dict[str, Any]:
    """Keep a key for a profile, and with `use` make it the one the profile uses. A key already
    kept for the profile is kept once (its label is the new one)."""
    key_file = _key_file(config, profile)
    if not isinstance(key, str) or not KEY_TEXT.fullmatch(key.strip()):
        raise ValueError("Expected one API key: printable characters without spaces, on one line")
    if not isinstance(label, str) or not LABEL_TEXT.fullmatch(label.strip()):
        raise ValueError("Expected a label of 1 to 80 characters")
    key, label = key.strip(), label.strip()
    directory = _saved(key_file, profile)
    _private(key_file.parent)
    _private(key_file.parent / SAVED)
    _private(directory)
    record = next((found for found in _records(directory) if found["key"] == key), None)
    if record is None:
        record = {"id": secrets.token_hex(8), "key": key, "saved_at": now, "used_at": None, "limited_at": None,
                  "limited_reason": None}
    record["label"] = label
    _write(directory, record)
    if use:
        return use_key(config, profile, record["id"], now=now)
    return shown(record, _active(key_file))


def _find(directory: Path, key_id: Any) -> dict[str, Any]:
    record = _read(directory / (key_id + ".json")) if isinstance(key_id, str) and KEY_ID.fullmatch(key_id) else None
    if record is None:
        raise ValueError("No such kept key for this profile")
    return record


def use_key(config: ClaudeConfig, profile: Any, key_id: Any, *, now: int) -> dict[str, Any]:
    """Make a kept key the one the profile uses: its key file is replaced in one step, and a limit
    the profile reached with another key ends (claude_profiles)."""
    key_file = _key_file(config, profile)
    directory = _saved(key_file, profile)
    record = _find(directory, key_id)
    _private(key_file.parent)
    atomic_write(key_file, record["key"].encode("ascii"), prefix="." + profile + ".")
    record["used_at"] = now
    _write(directory, record)
    return shown(record, record["key"])


def remove_key(config: ClaudeConfig, profile: Any, key_id: Any) -> dict[str, Any]:
    """Forget a kept key. If the profile uses it, its key file is removed too: the profile has no
    key until another is used (claude_profiles counts it as not signed in)."""
    key_file = _key_file(config, profile)
    directory = _saved(key_file, profile)
    record = _find(directory, key_id)
    was = shown(record, _active(key_file))
    if was["in_use"]:
        key_file.unlink(missing_ok=True)
    (directory / (record["id"] + ".json")).unlink(missing_ok=True)
    return was


def after_limit(config: ClaudeConfig, profile: str, reason: str, *, now: int) -> dict[str, Any]:
    """What a key profile's refused or spent key leads to, when the profile reports it: the kept
    key in use is marked so, and the next kept key in the kept order that was not refused or out of
    credit in the last LIMITED_MS is put in use instead, so the profile goes on without being set
    aside. Returns {"switched": {"from": ..., "to": ...}} (as shown) after a switch; {"stale": True}
    for a report that came within SWITCH_GRACE_MS of putting the key in use, which belongs to the
    key before it (nothing is marked or set aside); {} when no other kept key can be used, and the
    profile is set aside as before."""
    key_file = api_key_file(config, profile)
    if key_file is None:
        return {}
    directory = _saved(key_file, profile)
    active = _active(key_file)
    records = _records(directory)
    position = next((index for index, record in enumerate(records) if active and record["key"] == active), None)
    current = records[position] if position is not None else None
    if current is not None and current.get("used_at") and now - current["used_at"] < SWITCH_GRACE_MS:
        return {"stale": True}
    if current is not None:
        current.update(limited_at=now, limited_reason=reason[:REASON_CHARS])
        _write(directory, current)
    start = position + 1 if position is not None else 0
    candidate = next((record for record in records[start:] + records[:start]
                      if record["key"] != active and not (record.get("limited_at")
                                                          and now - record["limited_at"] < LIMITED_MS)), None)
    if candidate is None:
        return {}
    was = shown(current, active) if current is not None else {
        "label": "a key not kept here", "mask": mask(active) if active else "none"}
    return {"switched": {"from": was, "to": use_key(config, profile, candidate["id"], now=now)}}


def note_limited(config: ClaudeConfig, profile: str, reason: str, *, now: int) -> None:
    """Record on the kept key a profile uses that it was refused or ran out of credit."""
    key_file = api_key_file(config, profile)
    if key_file is None:
        return
    active = _active(key_file)
    directory = _saved(key_file, profile)
    for record in _records(directory):
        if active and record["key"] == active:
            record.update(limited_at=now, limited_reason=reason[:REASON_CHARS])
            _write(directory, record)
            return
