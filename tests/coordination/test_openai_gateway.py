"""The OpenAI gateway: Claude Code's Messages requests run on OpenAI's Responses API."""
from __future__ import annotations

import asyncio
import json
from pathlib import Path

import httpx
import pytest

from formal_geyser.coordination.runtime import openai_gateway as gw
from formal_geyser.coordination.runtime.openai_gateway import (
    EventTranslator,
    GatewaySettings,
    ModelSpec,
    OpenAIGateway,
    OutputStore,
    anthropic_error,
    anthropic_usage,
    build_request,
    duration_seconds,
    message_from_response,
    rate_limit_delay,
)

MODEL = "gpt-test"
SPEC = ModelSpec(context_tokens=400_000, max_output_tokens=64_000, input_usd=2.0, cached_input_usd=0.5,
                 output_usd=10.0)


def _settings(tmp_path: Path, **changes) -> GatewaySettings:
    key = tmp_path / "openai-keys" / "pro"
    key.parent.mkdir(parents=True, exist_ok=True)
    if not key.exists():
        key.write_text("sk-test-first\n", encoding="ascii")
    values = {"key_file": key, "model": MODEL, "session_id": "session-1", "small_model": "gpt-small",
              "models": {MODEL: SPEC, "gpt-small": ModelSpec(context_tokens=200_000)}, "effort": "high",
              "store_path": tmp_path / "sessions" / "session-1.openai.jsonl"}
    values.update(changes)
    return GatewaySettings(**values)


def _sse(events: list[dict]) -> bytes:
    return b"".join(f"event: {event['type']}\ndata: {json.dumps(event)}\n\n".encode() for event in events)


USAGE = {"input_tokens": 1000, "input_tokens_details": {"cached_tokens": 600}, "output_tokens": 50,
         "output_tokens_details": {"reasoning_tokens": 30}}
REASONING = {"type": "reasoning", "id": "rs_1", "summary": [], "encrypted_content": "opaque-reasoning"}
MESSAGE = {"type": "message", "id": "msg_1", "role": "assistant", "status": "completed", "phase": "commentary",
           "content": [{"type": "output_text", "text": "Running it.", "annotations": []}]}
CALL = {"type": "function_call", "id": "fc_1", "call_id": "call_1", "name": "Bash", "status": "completed",
        "arguments": json.dumps({"command": "echo hi"})}


def _tool_call_stream() -> list[dict]:
    """A response that thinks, says a sentence and calls Bash, streamed as OpenAI does."""
    return [
        {"type": "response.created", "response": {"status": "in_progress"}},
        {"type": "response.output_item.added", "output_index": 0, "item": {**REASONING, "encrypted_content": None}},
        {"type": "response.output_item.done", "output_index": 0, "item": REASONING},
        {"type": "response.output_item.added", "output_index": 1, "item": {**MESSAGE, "content": []}},
        {"type": "response.output_text.delta", "output_index": 1, "item_id": "msg_1", "delta": "Running "},
        {"type": "response.output_text.delta", "output_index": 1, "item_id": "msg_1", "delta": "it."},
        {"type": "response.output_item.done", "output_index": 1, "item": MESSAGE},
        {"type": "response.output_item.added", "output_index": 2, "item": {**CALL, "arguments": ""}},
        {"type": "response.function_call_arguments.delta", "output_index": 2, "delta": '{"command":'},
        {"type": "response.function_call_arguments.delta", "output_index": 2, "delta": ' "echo hi"}'},
        {"type": "response.output_item.done", "output_index": 2, "item": CALL},
        {"type": "response.completed", "response": {"status": "completed", "output": [REASONING, MESSAGE, CALL],
                                                    "usage": USAGE}},
    ]


def _events(payload: bytes) -> list[tuple[str, dict]]:
    events = []
    for chunk in payload.decode().split("\n\n"):
        lines = dict(line.split(": ", 1) for line in chunk.splitlines() if ": " in line)
        if "event" in lines:
            events.append((lines["event"], json.loads(lines["data"])))
    return events


# -- Requests --------------------------------------------------------------------------------

def test_a_messages_request_becomes_a_stateless_responses_request(tmp_path):
    settings = _settings(tmp_path)
    body = {
        "model": MODEL, "max_tokens": 100_000, "stream": True, "output_config": {"effort": "max"},
        "system": [{"type": "text", "text": "x-anthropic-billing-header: cc_version=2.1.323;"},
                   {"type": "text", "text": "You are Claude Code.", "cache_control": {"type": "ephemeral"}}],
        "tools": [{"name": "Bash", "description": "Run a command",
                   "input_schema": {"$schema": "http://json-schema.org/draft-07/schema#", "type": "object",
                                    "properties": {"command": {"type": "string"}}}},
                  {"type": "web_search_20250305", "name": "web_search"}],
        "tool_choice": {"type": "auto", "disable_parallel_tool_use": True},
        "messages": [
            {"role": "user", "content": [{"type": "text", "text": "Run echo hi"},
                                         {"type": "image", "source": {"type": "base64", "media_type": "image/png",
                                                                      "data": "AAAA"}}]},
            {"role": "system", "content": "# Environment\nlinux"},
            {"role": "assistant", "content": [{"type": "thinking", "thinking": "", "signature": "claude-only"},
                                              {"type": "text", "text": "Running it."},
                                              {"type": "tool_use", "id": "call_9", "name": "Bash",
                                               "input": {"command": "echo hi"}}]},
            {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "call_9",
                                          "content": [{"type": "text", "text": "hi"},
                                                      {"type": "image", "source": {"type": "url", "url": "https://x/i.png"}}]},
                                         {"type": "text", "text": "<system-reminder>go on</system-reminder>"}]},
        ]}
    request = build_request(body, settings, OutputStore(None), model=MODEL, stream=True)
    assert request["store"] is False and request["include"] == ["reasoning.encrypted_content"]
    assert request["prompt_cache_key"] == "session-1" and request["stream"] is True
    # max asks for xhigh; the output is capped at the model's most.
    assert request["reasoning"] == {"effort": "xhigh"} and request["max_output_tokens"] == 64_000
    assert request["tool_choice"] == "auto" and request["parallel_tool_calls"] is False
    assert request["tools"] == [{"type": "function", "name": "Bash", "description": "Run a command", "strict": False,
                                 "parameters": {"type": "object", "properties": {"command": {"type": "string"}}}}]
    items = request["input"]
    # The billing header is not instructions; the system prompt and the system message are the developer's.
    assert items[0]["role"] == "developer" and items[0]["content"].endswith("You are Claude Code.")
    assert "billing" not in items[0]["content"] and gw.HARNESS_NOTE in items[0]["content"]
    assert items[1] == {"role": "user", "content": [{"type": "input_text", "text": "Run echo hi"},
                                                    {"type": "input_image", "image_url": "data:image/png;base64,AAAA"}]}
    assert items[2] == {"role": "developer", "content": "# Environment\nlinux"}
    # An answer the gateway never kept is sent as its text and calls; Claude's thinking is not.
    assert items[3] == {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "Running it."}]}
    assert items[4] == {"type": "function_call", "call_id": "call_9", "name": "Bash",
                        "arguments": json.dumps({"command": "echo hi"})}
    assert items[5] == {"type": "function_call_output", "call_id": "call_9", "output": "hi"}
    assert items[6] == {"role": "user", "content": [
        {"type": "input_text", "text": "Content the tool results above returned:"},
        {"type": "input_image", "image_url": "https://x/i.png"},
        {"type": "input_text", "text": "<system-reminder>go on</system-reminder>"}]}
    assert len(items) == 7


def test_a_kept_answer_is_given_back_verbatim_and_found_again_after_a_restart(tmp_path):
    settings = _settings(tmp_path)
    store = OutputStore(settings.store_path)
    store.add([REASONING, MESSAGE, CALL])
    store.add([{"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "All done."}]}])
    body = {"model": MODEL, "messages": [
        {"role": "user", "content": "Run echo hi"},
        {"role": "assistant", "content": [{"type": "text", "text": "Running it."},
                                          {"type": "tool_use", "id": "call_1", "name": "Bash", "input": {}}]},
        {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "call_1", "content": "hi"}]},
        {"role": "assistant", "content": [{"type": "text", "text": "All done.\n"}]}]}
    for kept in (store, OutputStore(settings.store_path)):
        items = build_request(body, settings, kept, model=MODEL, stream=False)["input"]
        assert items[1:4] == [{"type": "reasoning", "summary": [], "encrypted_content": "opaque-reasoning"},
                              {"type": "message", "role": "assistant", "phase": "commentary",
                               "content": [{"type": "output_text", "text": "Running it."}]},
                              {"type": "function_call", "call_id": "call_1", "name": "Bash",
                               "arguments": json.dumps({"command": "echo hi"})}]
        assert items[-1]["content"][0]["text"] == "All done."
    # Without the reasoning, when OpenAI could not read it.
    items = build_request(body, settings, store, model=MODEL, stream=False, reasoning=False)["input"]
    assert not [item for item in items if item.get("type") == "reasoning"]
    if __import__("os").name == "posix":
        assert settings.store_path.stat().st_mode & 0o777 == 0o600


def test_models_are_routed_and_efforts_mapped(tmp_path):
    settings = _settings(tmp_path)
    assert settings.route(MODEL) == MODEL and settings.route("gpt-small") == "gpt-small"
    assert settings.route("claude-haiku-5-5") == "gpt-small" and settings.route("claude-opus-5-5") == MODEL
    body = {"model": MODEL, "messages": [{"role": "user", "content": "Hi"}]}
    # No effort in the request: the session's.
    assert build_request(body, settings, OutputStore(None), model=MODEL, stream=False)["reasoning"] == {"effort": "high"}
    settings.efforts["high"] = "none"
    assert "reasoning" not in build_request(body, settings, OutputStore(None), model=MODEL, stream=False)
    assert build_request(body, settings, OutputStore(None), model=MODEL, stream=False)["max_output_tokens"] == 64_000


# -- Answers ---------------------------------------------------------------------------------

def test_a_streamed_response_becomes_one_messages_stream_when_it_ends(tmp_path):
    translator = EventTranslator(MODEL)
    stream = _tool_call_stream()
    # Nothing until the response ends: its counts come first in Claude Code's stream.
    assert all(translator.feed(event) == [] for event in stream[:-1])
    events = _events(b"".join(translator.feed(stream[-1])))
    assert [name for name, _ in events] == [
        "message_start", "content_block_start", "content_block_delta", "content_block_stop",
        "content_block_start", "content_block_delta", "content_block_stop", "message_delta", "message_stop"]
    # Input less its cached part, the cached part, and the output with its reasoning.
    usage = {"input_tokens": 400, "cache_read_input_tokens": 600, "cache_creation_input_tokens": 0, "output_tokens": 50}
    assert events[0][1]["message"]["usage"] == usage and events[0][1]["message"]["model"] == MODEL
    assert events[1][1]["content_block"] == {"type": "text", "text": ""}
    assert events[2][1]["delta"] == {"type": "text_delta", "text": "Running it."}
    assert events[4][1] == {"type": "content_block_start", "index": 1,
                            "content_block": {"type": "tool_use", "id": "call_1", "name": "Bash", "input": {}}}
    assert json.loads(events[5][1]["delta"]["partial_json"]) == {"command": "echo hi"}
    assert events[-2][1]["delta"]["stop_reason"] == "tool_use" and events[-2][1]["usage"] == usage


def test_items_that_ended_stand_in_for_a_final_response_without_output_and_incomplete_responses(tmp_path):
    translator = EventTranslator(MODEL)
    events = _events(b"".join(b"".join(translator.feed(event)) for event in [
        {"type": "response.output_item.done", "output_index": 1, "item": CALL},
        {"type": "response.output_item.done", "output_index": 0, "item": MESSAGE},
        {"type": "response.incomplete", "response": {"status": "incomplete", "output": [],
                                                     "incomplete_details": {"reason": "max_output_tokens"}}}]))
    texts = [data["delta"] for name, data in events if name == "content_block_delta"]
    assert texts == [{"type": "text_delta", "text": "Running it."},
                     {"type": "input_json_delta", "partial_json": json.dumps({"command": "echo hi"})}]
    # A call among the output answers tool use; without one, an answer cut at its limit is max_tokens.
    assert events[-2][1]["delta"]["stop_reason"] == "tool_use"
    cut = EventTranslator(MODEL).feed({"type": "response.incomplete", "response": {
        "status": "incomplete", "output": [MESSAGE], "incomplete_details": {"reason": "max_output_tokens"}}})
    assert _events(b"".join(cut))[-2][1]["delta"]["stop_reason"] == "max_tokens"
    failed = EventTranslator(MODEL)
    assert _events(b"".join(failed.feed({"type": "response.failed", "response": {"error": {"message": "boom"}}})))[-1] == (
        "error", {"type": "error", "error": {"type": "overloaded_error", "message": "boom"}})


def test_a_whole_response_and_usage(tmp_path):
    message = message_from_response({"status": "completed", "output": [REASONING, MESSAGE, CALL], "usage": USAGE}, "shown")
    assert message["model"] == "shown" and message["stop_reason"] == "tool_use"
    assert message["content"] == [{"type": "text", "text": "Running it."},
                                  {"type": "tool_use", "id": "call_1", "name": "Bash", "input": {"command": "echo hi"}}]
    assert anthropic_usage(None) == {"input_tokens": 0, "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0,
                                     "output_tokens": 0}
    assert SPEC.cost(anthropic_usage(USAGE)) == pytest.approx((400 * 2.0 + 600 * 0.5 + 50 * 10.0) / 1e6)
    assert ModelSpec().cost(anthropic_usage(USAGE)) == 0.0


def test_openai_errors_in_the_wording_claude_code_acts_on():
    def error(status, code, kind="invalid_request_error", message="detail"):
        return anthropic_error(status, json.dumps({"error": {"message": message, "type": kind, "code": code}}).encode(),
                               400_000)
    status, body = error(429, "insufficient_quota", "insufficient_quota")
    assert status == 400 and "credit balance is too low" in body["error"]["message"].lower()
    status, body = error(400, "context_length_exceeded")
    assert status == 400 and body["error"]["message"].startswith("prompt is too long: 400001 tokens > 400000 maximum")
    assert error(401, "invalid_api_key")[1]["error"]["type"] == "authentication_error"
    assert error(429, "rate_limit_exceeded", "requests")[0] == 429
    assert error(503, None, "server_error")[0] == 529 and error(500, None, "server_error")[0] == 500
    assert anthropic_error(502, b"<html>", None)[1]["error"]["type"] == "api_error"


# -- The endpoint ----------------------------------------------------------------------------

class Upstream:
    """OpenAI's Responses API, played: each request is kept, each answer taken from `answers`."""

    def __init__(self, *answers):
        self.answers = list(answers)
        self.requests: list[tuple[dict, dict]] = []

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append((dict(request.headers), json.loads(request.content)))
        answer = self.answers.pop(0)
        return answer() if callable(answer) else answer


def _streamed(events=None, delay: float = 0.0) -> httpx.Response:
    async def body():
        if delay:
            await asyncio.sleep(delay)
        yield _sse(events or _tool_call_stream())
    return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=body())


def _request(token: str | None, **body) -> dict:
    return {"headers": {"x-api-key": token} if token else {},
            "json": {"model": MODEL, "max_tokens": 1000, "stream": True,
                     "messages": [{"role": "user", "content": "Run echo hi"}], **body}}


async def _gateway(tmp_path, upstream: Upstream, rate_wait_seconds: float | None = None, **changes) -> OpenAIGateway:
    gateway = OpenAIGateway(_settings(tmp_path, **changes), transport=httpx.MockTransport(upstream), ping_seconds=0.05,
                            rate_wait_seconds=rate_wait_seconds)
    await gateway.start()
    return gateway


async def test_the_gateway_streams_openai_answers_keeps_them_and_counts_their_cost(tmp_path):
    upstream = Upstream(lambda: _streamed(delay=0.2))
    gateway = await _gateway(tmp_path, upstream)
    base = gateway.environment()["ANTHROPIC_BASE_URL"]
    assert gateway.environment()["CLAUDE_CODE_MAX_CONTEXT_TOKENS"] == "400000"
    assert gateway.environment()["ANTHROPIC_DEFAULT_HAIKU_MODEL"] == "gpt-small"
    try:
        async with httpx.AsyncClient(base_url=base) as client:
            # Only the session's token is served.
            for token in (None, "wrong"):
                refused = await client.post("/v1/messages", **_request(token))
                assert refused.status_code == 401 and not upstream.requests
            assert (await client.post("/v1/messages/count_tokens", **_request(gateway.token))).status_code == 404
            answer = await client.post("/v1/messages?beta=true", **_request(gateway.token))
        assert answer.status_code == 200 and answer.headers["content-type"].startswith("text/event-stream")
        events = _events(answer.content)
        # Pings at once and while OpenAI works, then the whole answer.
        names = [name for name, _ in events]
        assert names[:2] == ["ping", "ping"] and names.index("message_start") > 1
        assert "ping" not in names[names.index("message_start"):] and names[-2:] == ["message_delta", "message_stop"]
        headers, sent = upstream.requests[0]
        assert headers["authorization"] == "Bearer sk-test-first" and sent["model"] == MODEL and sent["stream"]
        # Kept for the next request, and counted at the configured prices.
        assert gateway.store.find(["call_1"], "") is not None and gateway.settings.store_path.is_file()
        assert gateway.take_spent() == pytest.approx(SPEC.cost(anthropic_usage(USAGE))) and gateway.take_spent() == 0
    finally:
        await gateway.close()


async def test_a_new_key_is_used_from_the_next_request_and_errors_reach_claude_code_in_its_words(tmp_path):
    quota = httpx.Response(429, json={"error": {"message": "You exceeded your current quota", "type": "insufficient_quota",
                                                "code": "insufficient_quota"}})
    upstream = Upstream(quota, httpx.Response(401, json={"error": {"message": "Incorrect API key", "code": "invalid_api_key"}}))
    gateway = await _gateway(tmp_path, upstream)
    try:
        async with httpx.AsyncClient(base_url=gateway.environment()["ANTHROPIC_BASE_URL"]) as client:
            first = await client.post("/v1/messages", **_request(gateway.token))
            assert first.status_code == 400 and "credit balance is too low" in first.json()["error"]["message"].lower()
            assert gateway.last_error and "exceeded your current quota" in gateway.last_error
            gateway.settings.key_file.write_text("sk-test-second", encoding="ascii")
            second = await client.post("/v1/messages", **_request(gateway.token))
            assert second.status_code == 401 and second.json()["error"]["type"] == "authentication_error"
            assert [headers["authorization"] for headers, _ in upstream.requests] == [
                "Bearer sk-test-first", "Bearer sk-test-second"]
            # No key at all: refused without asking OpenAI.
            gateway.settings.key_file.write_text("", encoding="ascii")
            third = await client.post("/v1/messages", **_request(gateway.token))
            assert third.status_code == 401 and len(upstream.requests) == 2
    finally:
        await gateway.close()


async def test_reasoning_another_key_cannot_read_is_left_out_and_a_whole_answer_is_served(tmp_path):
    unreadable = httpx.Response(400, json={"error": {"message": "The encrypted content could not be decrypted",
                                                     "code": "invalid_encrypted_content"}})
    whole = httpx.Response(200, json={"status": "completed", "output": [MESSAGE], "usage": USAGE})
    upstream = Upstream(unreadable, whole)
    gateway = await _gateway(tmp_path, upstream)
    gateway.store.add([REASONING, MESSAGE, CALL])
    messages = [{"role": "user", "content": "Run echo hi"},
                {"role": "assistant", "content": [{"type": "text", "text": "Running it."},
                                                  {"type": "tool_use", "id": "call_1", "name": "Bash", "input": {}}]},
                {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "call_1", "content": "hi"}]}]
    try:
        async with httpx.AsyncClient(base_url=gateway.environment()["ANTHROPIC_BASE_URL"]) as client:
            answer = await client.post("/v1/messages", **_request(gateway.token, stream=False, messages=messages))
        assert answer.status_code == 200 and answer.json()["content"] == [{"type": "text", "text": "Running it."}]
        kinds = [[item.get("type") for item in sent["input"]] for _, sent in upstream.requests]
        assert "reasoning" in kinds[0] and "reasoning" not in kinds[1] and not upstream.requests[1][1]["stream"]
    finally:
        await gateway.close()


async def test_a_stream_cut_short_ends_in_an_error_claude_code_retries(tmp_path):
    cut = [event for event in _tool_call_stream() if event["type"] != "response.completed"]
    upstream = Upstream(lambda: _streamed(cut))
    gateway = await _gateway(tmp_path, upstream)
    try:
        async with httpx.AsyncClient(base_url=gateway.environment()["ANTHROPIC_BASE_URL"]) as client:
            answer = await client.post("/v1/messages", **_request(gateway.token))
        name, data = _events(answer.content)[-1]
        assert name == "error" and data["error"]["type"] == "overloaded_error"
        assert gateway.take_spent() == 0 and gateway.store.find(["call_1"], "") is None
    finally:
        await gateway.close()


def test_settings_come_from_the_bridges_parameters(tmp_path):
    settings = GatewaySettings.from_params(
        {"keyFile": str(tmp_path / "k"), "model": MODEL, "smallModel": None, "baseUrl": "https://example.test/v1/",
         "efforts": {"max": "ultra"}, "models": {MODEL: {"context_tokens": 1000, "input_usd": 1.0}}},
        session_id="s", effort="max", store_path=None)
    assert settings.base_url == "https://example.test/v1" and settings.efforts["max"] == "ultra"
    assert settings.efforts["high"] == "high" and settings.spec(MODEL).context_tokens == 1000
    assert settings.route("claude-haiku-5-5") == MODEL  # No small model: the session's.
    for broken in ({"keyFile": "relative", "model": MODEL}, {"keyFile": str(tmp_path / "k"), "model": ""}):
        with pytest.raises(ValueError):
            GatewaySettings.from_params(broken, session_id="s", effort=None, store_path=None)


def _limited(message: str, code: str = "rate_limit_exceeded", headers: dict | None = None) -> httpx.Response:
    return httpx.Response(429, headers=headers or {}, json={"error": {
        "message": message, "type": "tokens", "code": code}})


TPM = ("Rate limit reached for gpt-test in organization org-x on tokens per min (TPM): Limit 1000000, Used 949830, "
       "Requested 74032. Please try again in {wait}. Visit https://platform.openai.com/account/rate-limits")


def test_a_rate_limit_names_how_long_to_wait():
    assert duration_seconds("1.432s") == pytest.approx(1.432) and duration_seconds("20ms") == pytest.approx(0.02)
    assert duration_seconds("6m0s") == 360 and duration_seconds("1h2m3s") == 3723 and duration_seconds("soon") is None

    def delay(response, waits=0):
        return rate_limit_delay(response.status_code, response.content, response.headers, waits)
    assert 1.432 <= delay(_limited(TPM.format(wait="1.432s"))) <= 1.432 * 1.25
    assert 0.5 <= delay(_limited("Slow down", headers={"retry-after-ms": "500"})) <= 0.625
    assert 3 <= delay(_limited("Slow down", headers={"retry-after": "3"})) <= 3.75
    # Nothing named: 2, 4, 8 ... seconds; never more than a minute, never less than 0.2 s.
    assert 4 <= delay(_limited("Slow down"), waits=2) <= 5 and delay(_limited("Slow down"), waits=9) <= 75
    assert delay(_limited(TPM.format(wait="20ms"))) >= 0.2 and delay(_limited(TPM.format(wait="6m0s"))) <= 75
    # Out of credit, and anything but a 429, is not waited out.
    assert delay(_limited("You exceeded your current quota", code="insufficient_quota")) is None
    assert rate_limit_delay(500, b"{}", {}, 0) is None


async def test_a_rate_limited_request_waits_and_is_sent_again(tmp_path):
    upstream = Upstream(_limited(TPM.format(wait="10ms")), _limited(TPM.format(wait="10ms")), lambda: _streamed())
    gateway = await _gateway(tmp_path, upstream)
    assert gateway.environment()["CLAUDE_STREAM_FIRST_BYTE_TIMEOUT_MS"] == "3600000"
    try:
        async with httpx.AsyncClient(base_url=gateway.environment()["ANTHROPIC_BASE_URL"]) as client:
            answer = await client.post("/v1/messages", **_request(gateway.token))
        assert answer.status_code == 200 and _events(answer.content)[-1][0] == "message_stop"
        assert len(upstream.requests) == 3 and gateway.rate_limited == 2 and gateway.last_error is None
    finally:
        await gateway.close()


async def test_a_rate_limit_longer_than_the_gateway_waits_reaches_claude_code(tmp_path):
    upstream = Upstream(_limited(TPM.format(wait="10ms")), _limited(TPM.format(wait="2s")))
    gateway = await _gateway(tmp_path, upstream, rate_wait_seconds=1.0)
    try:
        async with httpx.AsyncClient(base_url=gateway.environment()["ANTHROPIC_BASE_URL"]) as client:
            answer = await client.post("/v1/messages", **_request(gateway.token))
        assert answer.status_code == 429 and answer.json()["error"]["type"] == "rate_limit_error"
        assert len(upstream.requests) == 2 and "tokens per min" in gateway.last_error
    finally:
        await gateway.close()
