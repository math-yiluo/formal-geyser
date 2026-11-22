"""A Claude worker's Bash command never waits on Claude Code's stdin.

Claude Code 2.1.323 starts each command's shell with stdin from a socket it never writes or
closes and adds `< /dev/null` only to commands without a heredoc or a `<`. These tests run
commands the way it does (`<env script>`, then `eval '<command>'`, then `pwd -P`) with such a
socket as stdin, and never add its redirect: the worst case, as for a command with a heredoc.
"""
from __future__ import annotations

import shlex
import shutil
import socket
import subprocess
import sys

import pytest

from formal_geyser.coordination.runtime import claude_bridge

pytestmark = pytest.mark.skipif(sys.platform == "win32" or shutil.which("bash") is None,
                                reason="Claude workers run Bash on Linux")


def _run(command: str, workdir, *, script: str | None) -> subprocess.CompletedProcess:
    cwd_file = workdir / "cwd"
    parts = [script + "\n:"] if script else []
    shell = " && ".join([*parts, "eval " + shlex.quote(command), "pwd -P >| " + shlex.quote(str(cwd_file))])
    held, child = socket.socketpair()
    try:
        # The test's own limit only turns a regression into a failure instead of a stuck suite.
        return subprocess.run(["bash", "-c", shell], stdin=child, capture_output=True, text=True,
                              cwd=workdir, timeout=20)
    finally:
        child.close()
        held.close()


def test_the_bridge_runs_the_stdin_script_before_every_command():
    assert claude_bridge.CLI_ENVIRONMENT["CLAUDE_ENV_FILE"] == str(claude_bridge.BASH_ENV_FILE)
    assert claude_bridge.BASH_ENV_FILE.read_text(encoding="utf-8").strip() == "exec 0</dev/null"


def test_without_the_script_a_command_reading_stdin_never_ends(tmp_path):
    with pytest.raises(subprocess.TimeoutExpired):
        cwd_file = tmp_path / "cwd"
        held, child = socket.socketpair()
        try:
            subprocess.run(["bash", "-c", "eval " + shlex.quote("read -r line  # a < b")
                            + " && pwd -P >| " + shlex.quote(str(cwd_file))],
                           stdin=child, capture_output=True, cwd=tmp_path, timeout=2)
        finally:
            child.close()
            held.close()


@pytest.mark.parametrize("command,expected", [
    # grep without a file; the Lean combinator's "<" stops the CLI's own redirect.
    ('grep -n "simp <;> ring" -A3 | head -2; echo "grep done"', "grep done\n"),
    # A heredoc, then cat reading stdin.
    ("python3 - <<'EOF'\nprint('heredoc ok')\nEOF\ncat > /dev/null\necho after-cat", "heredoc ok\nafter-cat\n"),
    # A command substitution leaves grep without files.
    ('grep -c alpha $(python3 -c "print()") | head -1  # a < b', "0\n"),
    ('read -r line; echo "read status $?"', "read status 1\n"),
    ('echo "stdin $(readlink /proc/$$/fd/0)"', "stdin /dev/null\n"),
])
def test_commands_that_read_stdin_end_at_once(tmp_path, command, expected):
    result = _run(command, tmp_path, script=claude_bridge.BASH_ENV_FILE.read_text(encoding="utf-8").strip())
    assert result.stdout == expected


@pytest.mark.parametrize("command,expected", [
    ("cat <<'EOF' | wc -l\none\ntwo\nEOF", "2\n"),
    ("wc -l < data.txt", "2\n"),
    ("printf 'a\\nb\\na\\n' | grep -c a", "2\n"),
    ('tr a-z A-Z <<< "here string"', "HERE STRING\n"),
    ("python3 -c 'import sys; print(sys.stdin.read().split())' <<'EOF'\nx y\nEOF", "['x', 'y']\n"),
    ("echo one # a trailing comment", "one\n"),
])
def test_heredocs_pipes_and_redirects_keep_their_own_input(tmp_path, command, expected):
    (tmp_path / "data.txt").write_text("alpha\nbeta\n")
    result = _run(command, tmp_path, script=claude_bridge.BASH_ENV_FILE.read_text(encoding="utf-8").strip())
    assert result.stdout == expected


def test_exit_status_and_directory_changes_are_unchanged(tmp_path):
    script = claude_bridge.BASH_ENV_FILE.read_text(encoding="utf-8").strip()
    assert _run("echo before; exit 3", tmp_path, script=script).returncode == 3
    _run("mkdir -p sub && cd sub", tmp_path, script=script)
    assert (tmp_path / "cwd").read_text().strip() == str((tmp_path / "sub").resolve())
