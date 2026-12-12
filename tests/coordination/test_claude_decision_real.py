"""The audited Claude Code itself runs a decision: a session with the bridge's decision options
is offered the answer tool and nothing else, lets the model use it, and reports the answer as
its result's structured output.

Opt-in like test_claude_bash_stdin_real: set FORMAL_GEYSER_TEST_CLAUDE_CLI=1 on a Linux host with
the `claude` extra, bubblewrap and socat, and run it again whenever the audited Claude Code
changes. A local stand-in for the Messages API plays the model, reached with a placeholder key,
so no account is used.
"""
from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import shutil
import threading
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from formal_geyser.coordination.runtime import claude_bridge
from formal_geyser.coordination.runtime.helpers import (
    decision_instructions,
    decision_schema,
    wake_schema,
)

pytestmark = pytest.mark.skipif(
    os.environ.get("FORMAL_GEYSER_TEST_CLAUDE_CLI") != "1"
    or importlib.util.find_spec("claude_agent_sdk") is None
    or shutil.which("bwrap") is None or shutil.which("socat") is None,
    reason="set FORMAL_GEYSER_TEST_CLAUDE_CLI=1 with the claude extra, bubblewrap and socat")
WAIT_SECONDS = 90
DECISION_INSTRUCTIONS = decision_instructions("claude")


class Model(BaseHTTPRequestHandler):
    """Answers the first request that offers tools with a call of `call` (a tool's name and its
    input), and ends the turn once that call has a result. Keeps what each request offered."""
    protocol_version = "HTTP/1.1"
    call: tuple[str, dict[str, Any]] = ("", {})
    offered: list[list[str]] = []
    systems: list[str] = []
    schemas: dict[str, Any] = {}
    results: list[str] = []

    def log_message(self, *args) -> None:
        pass

    def do_POST(self) -> None:
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
        tools = body.get("tools") or []
        answered = False
        for message in body.get("messages") or []:
            content = message.get("content")
            for block in content if isinstance(content, list) else []:
                if block.get("type") == "tool_result" and block.get("tool_use_id") == "toolu_answer":
                    value = block.get("content")
                    text = value if isinstance(value, str) else "".join(
                        part.get("text", "") for part in value or [] if isinstance(part, dict))
                    answered = True
                    if text not in Model.results:
                        Model.results.append(text)
        if tools:
            system = body.get("system")
            Model.offered.append([str(tool.get("name")) for tool in tools])
            Model.systems.append(system if isinstance(system, str) else "".join(
                part.get("text", "") for part in system or [] if isinstance(part, dict)))
            Model.schemas.update({str(tool.get("name")): tool.get("input_schema") for tool in tools})
        if tools and not answered:
            name, tool_input = Model.call
            block = {"type": "tool_use", "id": "toolu_answer", "name": name, "input": {}}
            delta = {"type": "input_json_delta", "partial_json": json.dumps(tool_input)}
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


async def _decide(schema: dict[str, Any], call: tuple[str, dict[str, Any]], tmp_path: Path, monkeypatch) -> Any:
    """One decision turn of Claude Code with the bridge's own options; its result message."""
    sdk = claude_bridge.load_sdk()
    Model.call, Model.offered, Model.systems, Model.schemas, Model.results = call, [], [], {}, []
    server = ThreadingHTTPServer(("127.0.0.1", 0), Model)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    home, work = tmp_path / "claude-home", tmp_path / "work"
    home.mkdir(exist_ok=True)
    work.mkdir(exist_ok=True)
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(home))
    bridge = claude_bridge.Bridge(sdk)
    session_id = str(uuid.uuid4())
    bridge.decision = True
    bridge.params = {"cwd": str(work), "instructions": DECISION_INSTRUCTIONS, "tools": [], "allowedDomains": [],
                     "decision": True, "outputSchema": schema}
    bridge.workspace, bridge.session = work.resolve(), {"id": session_id, "launch": {"session_id": session_id}}
    bridge.record = {"format": 1, "session_id": session_id, "tools": [], "turns": []}
    options = bridge._options({"session_id": session_id})
    options.env = {**options.env, "ANTHROPIC_API_KEY": "sk-ant-local-placeholder",
                   "ANTHROPIC_BASE_URL": f"http://127.0.0.1:{server.server_address[1]}"}
    options.model = "claude-haiku-4-5"
    client = sdk.ClaudeSDKClient(options)
    found: list[Any] = []

    async def turn() -> None:
        await client.connect()
        await client.query("Decide.")
        async for message in client.receive_response():
            if isinstance(message, sdk.ResultMessage):
                found.append(message)
                return
    try:
        await asyncio.wait_for(turn(), WAIT_SECONDS)
    except TimeoutError:
        pass
    finally:
        await asyncio.wait_for(client.disconnect(), 60)
        server.shutdown()
        shutil.rmtree(Path("/tmp") / ("tbc-" + session_id.replace("-", "")[:12]), ignore_errors=True)
    assert found, (Model.offered, Model.results, list(bridge.stderr)[-5:])
    return found[0]


ASSIGNMENT = decision_schema({"kind": "assignment",
                              "candidates": {"workers": [{"name": "Worker 3"}, {"name": "Worker 17"}]}})


async def test_claude_code_offers_a_decision_its_answer_tool_only_and_reports_the_answer(tmp_path, monkeypatch):
    result = await _decide(ASSIGNMENT, (claude_bridge.ANSWER_TOOL, {"worker": "Worker 17"}), tmp_path, monkeypatch)
    # Every request of the session offered the answer tool and no other, with the decision's schema.
    assert Model.offered and all(names == [claude_bridge.ANSWER_TOOL] for names in Model.offered), Model.offered
    assert Model.schemas[claude_bridge.ANSWER_TOOL].get("properties") == ASSIGNMENT["properties"]
    # The instructions are the whole system prompt: Claude Code's own for coding work is not sent.
    assert all(DECISION_INSTRUCTIONS in system for system in Model.systems), Model.systems
    assert all(len(system) < len(DECISION_INSTRUCTIONS) + 2000 for system in Model.systems), Model.systems
    assert (result.subtype, result.is_error) == ("success", False), (result, Model.results)
    assert result.structured_output == {"worker": "Worker 17"}, (result, Model.results)


async def test_claude_code_takes_a_wake_decisions_schema_and_a_null_answer(tmp_path, monkeypatch):
    schema = wake_schema(["pair_1", "pair_2", "pair_3"])
    answer = {name: False for name in schema["properties"]}
    result = await _decide(schema, (claude_bridge.ANSWER_TOOL, answer), tmp_path, monkeypatch)
    assert result.structured_output == answer, (result, Model.results)
    result = await _decide(ASSIGNMENT, (claude_bridge.ANSWER_TOOL, {"worker": None}), tmp_path, monkeypatch)
    assert result.structured_output == {"worker": None}, (result, Model.results)


async def test_a_decision_cannot_use_any_other_tool(tmp_path, monkeypatch):
    # A call of a tool the session does not have is answered with an error, and nothing runs.
    result = await _decide(ASSIGNMENT, ("Bash", {"command": "touch made-by-a-decision", "description": "case"}),
                           tmp_path, monkeypatch)
    assert not (tmp_path / "work" / "made-by-a-decision").exists()
    assert result.structured_output is None, result
