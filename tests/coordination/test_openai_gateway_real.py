"""The audited Claude Code itself runs a turn on OpenAI through the session's gateway.

Opt-in: set FORMAL_GEYSER_TEST_CLAUDE_CLI=1 on a Linux host with the `claude` extra
(`uv sync --extra claude`), bubblewrap and socat, and run it again whenever the audited Claude
Code changes. The bridge starts Claude Code with its own options, in its sandbox, on an OpenAI
profile; a local stand-in for OpenAI's Responses API plays the model: it asks for a Bash command,
then ends. No account is used.
"""
from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import shutil
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from formal_geyser.coordination.runtime import claude_bridge, openai_gateway
from formal_geyser.coordination.runtime.tools import dynamic_tools

from .test_claude_runtime import FakePeer

pytestmark = pytest.mark.skipif(
    os.environ.get("FORMAL_GEYSER_TEST_CLAUDE_CLI") != "1"
    or importlib.util.find_spec("claude_agent_sdk") is None
    or shutil.which("bwrap") is None or shutil.which("socat") is None,
    reason="set FORMAL_GEYSER_TEST_CLAUDE_CLI=1 with the claude extra, bubblewrap and socat")
WAIT_SECONDS = 120
USAGE = {"input_tokens": 1000, "input_tokens_details": {"cached_tokens": 600}, "output_tokens": 50}
REASONING = {"type": "reasoning", "id": "rs_1", "summary": [], "encrypted_content": "opaque-1"}


class OpenAI(BaseHTTPRequestHandler):
    """The Responses API: a request without a command's output asks for one; then the answer ends."""
    protocol_version = "HTTP/1.1"
    requests: list[dict] = []
    refuse: dict | None = None  # An error to answer every request with.
    limited = 0  # How many requests are first refused for the tokens per minute.

    def log_message(self, *args) -> None:
        pass

    def do_POST(self) -> None:
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
        OpenAI.requests.append(body)
        if OpenAI.limited:
            OpenAI.limited -= 1
            reply = json.dumps({"error": {"type": "tokens", "code": "rate_limit_exceeded", "message": (
                "Rate limit reached for gpt-test on tokens per min (TPM): Limit 1000000, Used 990000, "
                "Requested 74032. Please try again in 1.5s.")}}).encode()
            self.send_response(429)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)
            return
        if OpenAI.refuse is not None:
            reply = json.dumps(OpenAI.refuse).encode()
            self.send_response(429)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)
            return
        answered = any(item.get("type") == "function_call_output" for item in body.get("input") or [])
        if answered:
            output = [{"type": "message", "id": "msg_2", "role": "assistant",
                       "content": [{"type": "output_text", "text": "Done on GPT."}]}]
        else:
            output = [REASONING, {"type": "function_call", "id": "fc_1", "call_id": "call_echo", "name": "Bash",
                                  "arguments": json.dumps({"command": "echo from-gpt", "description": "echo"})}]
        response = {"id": "resp_1", "status": "completed", "output": output, "usage": USAGE}
        if not body.get("stream"):
            reply = json.dumps(response).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)
            return
        events = [{"type": "response.created", "response": {**response, "status": "in_progress", "output": []}}]
        for index, item in enumerate(output):
            events.append({"type": "response.output_item.added", "output_index": index, "item": item})
            events.append({"type": "response.output_item.done", "output_index": index, "item": item})
        events.append({"type": "response.completed", "response": response})
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.flush()
        # The model thinks a while before its first answer ends: Claude Code gets pings meanwhile.
        time.sleep(0 if answered else 1.0)
        for event in events:
            self.wfile.write(f"event: {event['type']}\ndata: {json.dumps(event)}\n\n".encode())
        self.close_connection = True


async def _turn(tmp_path: Path, monkeypatch) -> tuple[claude_bridge.Bridge, list]:
    sdk = claude_bridge.load_sdk()
    OpenAI.requests = []
    server = ThreadingHTTPServer(("127.0.0.1", 0), OpenAI)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    home, work = tmp_path / "claude-home", tmp_path / "work"
    key = home / "openai-keys" / "pro"
    key.parent.mkdir(parents=True)
    key.write_text("sk-local-placeholder\n", encoding="ascii")
    work.mkdir()
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(home))
    monkeypatch.setattr(openai_gateway, "PING_SECONDS", 0.2)
    bridge = claude_bridge.Bridge(sdk)
    bridge.peer = FakePeer()
    openai = {"keyFile": str(key), "model": "gpt-test", "smallModel": None,
              "baseUrl": f"http://127.0.0.1:{server.server_address[1]}/v1", "efforts": {},
              "models": {"gpt-test": {"context_tokens": 400_000, "input_usd": 2.0, "cached_input_usd": 0.5,
                                      "output_usd": 10.0}}}
    try:
        opened = await asyncio.wait_for(bridge.handle("thread/start", {
            "cwd": str(work), "instructions": "Run the command, then stop.", "tools": dynamic_tools(),
            "allowedDomains": ["*"], "effort": "high", "openai": openai}), WAIT_SECONDS)
        assert opened["model"] == "gpt-test"
        await bridge.handle("turn/start", {"threadId": bridge.session["id"],
                                           "input": [{"type": "text", "text": "Run it."}]})
        await asyncio.wait_for(bridge.turn.task, WAIT_SECONDS)
    finally:
        server.shutdown()
    return bridge, list(OpenAI.requests)


async def test_claude_code_runs_a_tool_loop_on_openai_through_the_gateway(tmp_path, monkeypatch):
    bridge, requests = await _turn(tmp_path, monkeypatch)
    try:
        notifications = bridge.peer.notifications
        assert notifications[-1][1]["turn"]["status"] == "completed", notifications[-3:]
        main = [request for request in requests if request.get("tools")]
        assert len(main) >= 2 and main[0]["model"] == "gpt-test" and main[0]["reasoning"] == {"effort": "high"}
        assert main[0]["store"] is False and main[0]["include"] == ["reasoning.encrypted_content"]
        # Claude Code ran the command in its sandbox and sent its output back; the reasoning that
        # asked for it was given back verbatim, before the call.
        follow = main[1]["input"]
        kinds = [item.get("type") or item.get("role") for item in follow]
        assert kinds.index("reasoning") < kinds.index("function_call") < kinds.index("function_call_output")
        assert next(item for item in follow if item.get("type") == "reasoning")["encrypted_content"] == "opaque-1"
        output = next(item for item in follow if item.get("type") == "function_call_output")
        assert output["call_id"] == "call_echo" and "from-gpt" in output["output"]
        texts = [params["item"]["text"] for method, params in notifications
                 if method == "item/completed" and params["item"]["type"] == "agentMessage"]
        assert texts[-1] == "Done on GPT."
        # Claude Code read the gateway's counts: 400 fresh and 600 cached input, 50 output, per request.
        usage = [params["tokenUsage"] for method, params in notifications if method == "thread/tokenUsage/updated"]
        assert {(sample["last"]["inputTokens"], sample["last"]["cachedInputTokens"]) for sample in usage[:-1]} == {
            (1000, 600)}
        assert usage[-1]["total"]["inputTokens"] == 1000 * len(requests)
        costs = [params["costUsd"] for method, params in notifications if method == "account/cost"]
        assert costs == [pytest.approx(len(requests) * (400 * 2.0 + 600 * 0.5 + 50 * 10.0) / 1e6)]
    finally:
        await bridge.close()


async def test_an_openai_key_out_of_credit_is_a_billing_error_to_claude_code(tmp_path, monkeypatch):
    OpenAI.refuse = {"error": {"message": "You exceeded your current quota", "type": "insufficient_quota",
                               "code": "insufficient_quota"}}
    try:
        bridge, _ = await _turn(tmp_path, monkeypatch)
    finally:
        OpenAI.refuse = None
    try:
        errors = [params["error"] for method, params in bridge.peer.notifications if method == "error"]
        assert [error.get("code") for error in errors] == ["claudeApiKeyUnusable"], errors
        assert "exceeded your current quota" in errors[0]["message"]
    finally:
        await bridge.close()


async def test_claude_code_waits_while_the_gateway_waits_out_a_rate_limit(tmp_path, monkeypatch):
    OpenAI.limited = 2
    try:
        bridge, requests = await _turn(tmp_path, monkeypatch)
    finally:
        OpenAI.limited = 0
    try:
        notifications = bridge.peer.notifications
        assert notifications[-1][1]["turn"]["status"] == "completed", notifications[-3:]
        assert not [params for method, params in notifications if method == "error"]
        # The first request was refused twice and sent again, unchanged, then the turn went on.
        main = [request for request in requests if request.get("tools")]
        assert main[0]["input"] == main[1]["input"] == main[2]["input"] and len(main) >= 4
    finally:
        await bridge.close()
