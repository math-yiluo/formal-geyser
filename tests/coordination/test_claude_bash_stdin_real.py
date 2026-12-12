"""The audited Claude Code itself runs a worker's Bash commands with stdin from /dev/null, and
saves a long output to a file where the bridge's setting says.

Opt-in: set FORMAL_GEYSER_TEST_CLAUDE_CLI=1 on a Linux host with the `claude` extra
(`uv sync --extra claude`), bubblewrap and socat, and run it again whenever the audited Claude
Code changes. Claude Code runs with the bridge's own options, in its sandbox; a local stand-in
for the Messages API plays the model, asking for each command as a Bash call. It is reached with
a placeholder key, so no account is used.
"""
from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import re
import shutil
import threading
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Callable

import pytest

from formal_geyser.coordination.runtime import claude_bridge

pytestmark = pytest.mark.skipif(
    os.environ.get("FORMAL_GEYSER_TEST_CLAUDE_CLI") != "1"
    or importlib.util.find_spec("claude_agent_sdk") is None
    or shutil.which("bwrap") is None or shutil.which("socat") is None,
    reason="set FORMAL_GEYSER_TEST_CLAUDE_CLI=1 with the claude extra, bubblewrap and socat")
# The test's own limit: a command still waiting after it shows as a missing result.
WAIT_SECONDS = 90


class Model(BaseHTTPRequestHandler):
    """Each request offering Bash asks for the next command; once all have results, it ends.
    A command may be a function of the results so far."""
    protocol_version = "HTTP/1.1"
    commands: list[str | Callable[[dict[int, str]], str]] = []
    results: dict[int, str] = {}

    def log_message(self, *args) -> None:
        pass

    def do_POST(self) -> None:
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
        for message in body.get("messages") or []:
            content = message.get("content")
            for block in content if isinstance(content, list) else []:
                if block.get("type") == "tool_result" and str(block.get("tool_use_id")).startswith("toolu_case_"):
                    value = block.get("content")
                    text = value if isinstance(value, str) else "".join(
                        part.get("text", "") for part in value or [] if isinstance(part, dict))
                    Model.results.setdefault(int(block["tool_use_id"].rsplit("_", 1)[1]), text)
        following = len(Model.results)
        if any(tool.get("name") == "Bash" for tool in body.get("tools") or []) and following < len(Model.commands):
            block = {"type": "tool_use", "id": f"toolu_case_{following}", "name": "Bash", "input": {}}
            command = Model.commands[following]
            delta = {"type": "input_json_delta", "partial_json": json.dumps({
                "command": command if isinstance(command, str) else command(dict(Model.results)),
                "description": "case"})}
            stop = "tool_use"
        else:
            block, delta, stop = {"type": "text", "text": ""}, {"type": "text_delta", "text": "Done."}, "end_turn"
        message_id, usage = "msg_" + uuid.uuid4().hex, {"input_tokens": 10, "output_tokens": 1}
        if not body.get("stream"):
            reply = json.dumps({"id": message_id, "type": "message", "role": "assistant", "model": body.get("model"),
                                "content": [{"type": "text", "text": "Done."}], "stop_reason": "end_turn",
                                "stop_sequence": None, "usage": usage}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)
            return
        events = [
            {"type": "message_start", "message": {"id": message_id, "type": "message", "role": "assistant",
                                                  "model": body.get("model"), "content": [], "stop_reason": None,
                                                  "stop_sequence": None, "usage": usage}},
            {"type": "content_block_start", "index": 0, "content_block": block},
            {"type": "content_block_delta", "index": 0, "delta": delta},
            {"type": "content_block_stop", "index": 0},
            {"type": "message_delta", "delta": {"stop_reason": stop, "stop_sequence": None},
             "usage": {"output_tokens": 5}},
            {"type": "message_stop"}]
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Connection", "close")
        self.end_headers()
        for event in events:
            self.wfile.write(f"event: {event['type']}\ndata: {json.dumps(event)}\n\n".encode())
        self.close_connection = True


async def _run(commands: list[str | Callable[[dict[int, str]], str]], tmp_path: Path, monkeypatch) -> list[str]:
    sdk = claude_bridge.load_sdk()
    Model.commands, Model.results = list(commands), {}
    server = ThreadingHTTPServer(("127.0.0.1", 0), Model)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    home, work = tmp_path / "claude-home", tmp_path / "work"
    home.mkdir()
    work.mkdir()
    (work / "data.txt").write_text("alpha\nbeta\n")
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(home))
    bridge = claude_bridge.Bridge(sdk)
    session_id = str(uuid.uuid4())
    bridge.params = {"cwd": str(work), "instructions": "Run the commands.", "tools": [], "allowedDomains": ["*"]}
    bridge.workspace, bridge.session = work.resolve(), {"id": session_id, "launch": {"session_id": session_id}}
    bridge.record = {"format": 1, "session_id": session_id, "tools": [], "turns": []}
    options = bridge._options({"session_id": session_id})
    options.env = {**options.env, "ANTHROPIC_API_KEY": "sk-ant-local-placeholder",
                   "ANTHROPIC_BASE_URL": f"http://127.0.0.1:{server.server_address[1]}"}
    options.model = "claude-sonnet-4-5"
    client = sdk.ClaudeSDKClient(options)

    async def turn() -> None:
        await client.connect()
        await client.query("Run the commands.")
        async for message in client.receive_response():
            if isinstance(message, sdk.ResultMessage):
                return
    try:
        await asyncio.wait_for(turn(), WAIT_SECONDS)
    except TimeoutError:
        pass
    finally:
        await asyncio.wait_for(client.disconnect(), 60)
        server.shutdown()
        shutil.rmtree(Path("/tmp") / ("tbc-" + session_id.replace("-", "")[:12]), ignore_errors=True)
    return [Model.results.get(index, "<no result>").split("<system-reminder>")[0].strip()
            for index in range(len(commands))]


async def test_claude_code_runs_commands_with_stdin_from_dev_null(tmp_path, monkeypatch):
    results = await _run([
        # grep without a file, and a "<" that stops Claude Code's own redirect.
        'grep -n "simp <;> ring" -A3 | head -2; echo grep-done',
        # A heredoc, then cat.
        "python3 - <<'EOF'\nprint('heredoc ok')\nEOF\ncat > /dev/null\necho after-cat",
        'echo "stdin $(readlink /proc/$$/fd/0)"  # a < b',
        "cat <<'EOF' | wc -l\none\ntwo\nEOF",
        "wc -l < data.txt",
        "touch ../outside 2>/dev/null && echo wrote-outside || echo outside-denied",
    ], tmp_path, monkeypatch)
    assert results == ["grep-done", "heredoc ok\nafter-cat", "stdin /dev/null", "2", "2", "outside-denied"]


async def test_claude_code_saves_a_long_output_to_a_file_the_worker_can_search(tmp_path, monkeypatch):
    limit = claude_bridge.SHELL_OUTPUT_CHARACTERS
    lines = limit // 80  # About 90 characters a line: past the limit, below Claude Code's own 30,000.
    assert limit < lines * 88 and lines * 92 < 30000

    def search(results: dict[int, str]) -> str:
        named = re.search(r"saved to: (\S+)", results.get(1, ""))
        return f"grep -c '^line ' {named.group(1)}" if named else "echo no-file-named"

    results = await _run([
        f"python3 -c \"print('a' * {limit - 1000})\"",
        f"python3 -c \"[print('line', n, 'b' * 80) for n in range({lines})]\"",
        search,
    ], tmp_path, monkeypatch)
    assert results[0] == "a" * (limit - 1000)
    assert "Output too large" in results[1] and "/tool-results/" in results[1] and len(results[1]) < 3000
    assert results[2] == str(lines)
