"""Filesystem access for Lean service processes.

A shared Lake build writes its .lake directory, generated prebuilt packages' .lake state,
the artifact cache and job scratch. Replay and inspection read the slot and write scratch.
Private development processes keep their writable working directory.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Callable, Mapping, Sequence

# The trusted shell must deliver the first line before starting user code. Only a matching
# positive first line counts; a missing line, launcher diagnostic or truncated pipe fails
# closed. The working directory really must be read-only inside this mount namespace.
_CHECK_MOUNT = """
tag=$1; lake=$2; shift 2
verdict=verify
case ",$(/usr/bin/findmnt -n -o VFS-OPTIONS -T .)," in
    *,ro,*)
        if [ -z "$lake" ]; then verdict=isolated
        elif /usr/bin/mountpoint -q -- "$lake"; then
            case "$(/usr/bin/stat -f -c %T -- "$lake")" in
                ext2/ext3|xfs|btrfs|tmpfs) verdict=isolated;;
            esac
        fi;;
esac
printf '%s=%s\n' "$tag" "$verdict" >&2 || exit 125
exec "$@"
"""


class Unavailable:
    """The configured sandbox cannot run here: every Lean process fails closed, as unavailable."""

    name = "unavailable"

    def __init__(self, reason: str):
        self.reason = reason

    def wrap(self, argv: Sequence[str], *, cwd: Path, env: Mapping[str, str],
             writable: Sequence[Path]) -> tuple[list[str], dict[str, str]]:
        from ..registry import EnvironmentUnavailable

        raise EnvironmentUnavailable("The Lean service's sandbox is unavailable: " + self.reason)


class Unsandboxed:
    name = "none"

    def wrap(self, argv: Sequence[str], *, cwd: Path, env: Mapping[str, str],
             writable: Sequence[Path]) -> tuple[list[str], dict[str, str]]:
        return list(argv), dict(env)


class CodexSandbox:
    name = "codex"

    def __init__(self, executable: str, home: Path,
                 protected: Sequence[str] | Callable[[], Sequence[str]] = ()):
        """`protected`: what Lean code may not read either (native_permissions.protected_reads), or
        how to find it, for each process: a sign-in made while the service runs is protected too."""
        from ..coordination.runtime.executable import resolve_codex_executable

        self.executable = resolve_codex_executable(executable)
        self.home = home
        self.protected = protected if callable(protected) else list(protected)
        home.mkdir(parents=True, exist_ok=True)

    def wrap(self, argv: Sequence[str], *, cwd: Path, env: Mapping[str, str],
             writable: Sequence[Path]) -> tuple[list[str], dict[str, str]]:
        return self._wrap(argv, cwd, env, writable, ":workspace")

    def wrap_slot(self, argv: Sequence[str], *, cwd: Path, env: Mapping[str, str],
                  writable: Sequence[Path], lake: Path | None, attestation: str = "slot-mount"
                  ) -> tuple[list[str], dict[str, str]]:
        """No implicit writable cwd. Only Lake gets the slot's .lake mount; helpers write scratch."""
        argv = ["/bin/sh", "-c", _CHECK_MOUNT, "check-slot-mount", attestation, str(lake) if lake else "", *argv]
        return self._wrap(argv, cwd, env, writable, ":read-only")

    def _wrap(self, argv: Sequence[str], cwd: Path, env: Mapping[str, str],
              writable: Sequence[Path], base: str) -> tuple[list[str], dict[str, str]]:
        protected = self.protected() if callable(self.protected) else self.protected
        # /tmp (`:slash_tmp`) is memory here; Lean's temporary files go in a writable root.
        access = {":slash_tmp": "read", **dict.fromkeys(protected, "deny"),
                  **dict.fromkeys((str(Path(path).resolve()) for path in writable), "write")}
        table = "{" + ", ".join(f"{json.dumps(path)} = {json.dumps(mode)}" for path, mode in access.items()) + "}"
        command = [self.executable,
                   "-c", f'permissions.lean.extends="{base}"', "-c", "permissions.lean.filesystem=" + table,
                   "sandbox", "-P", "lean", "-C", str(cwd), "--", *argv]
        return command, {**env, "CODEX_HOME": str(self.home)}
