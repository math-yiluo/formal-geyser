"""A local Anthropic Messages endpoint that runs one Claude Code session's requests on OpenAI.

On a Claude profile named in ``claude.openai_profiles`` the bridge (claude_bridge) starts one
gateway for its session and points Claude Code at it (ANTHROPIC_BASE_URL). Claude Code stays the
harness: its tools, sandbox and permission rules are unchanged. The gateway turns each Messages
request into an OpenAI Responses request billed to the key in the profile's key file, which it
reads again for every request, so a key written while a conversation runs is used from its next
request. It sends each answer back as one Messages stream once OpenAI's has ended (Claude Code
reads a request's input counts from the stream's first event, and OpenAI reports them last), with
pings meanwhile, and answers OpenAI's errors in the wording Claude Code acts on: an organization out
of credit or a refused key sets the profile aside (or puts its next kept key in use: claude_keys),
a conversation past the model's window compacts. A request refused for the organization's requests
or tokens per minute waits here as long as OpenAI says and is sent again.

The gateway keeps no state at OpenAI (store false). What each response returned, its encrypted
reasoning included, is kept in a file beside the session record and given back verbatim when
Claude Code sends that answer again, as OpenAI asks of a client that keeps the conversation
itself. An answer the file does not hold (one Claude gave before the conversation moved to this
profile) is sent as its text and tool calls. If OpenAI cannot read reasoning kept under another
key's organization, the request is sent again without it.

Only Claude Code's requests are served: each must carry the session's random token, which Claude
Code reads from a file no sandboxed command can read (claude_bridge.settings_for).
"""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import math
import os
import random
import re
import secrets
import socket
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, AsyncIterator

import httpx

logger = logging.getLogger(__name__)

OPENAI_BASE_URL = "https://api.openai.com/v1"
# Claude Code's effort levels and the reasoning effort each one asks of an OpenAI model; the
# configuration may name others (claude.openai.efforts).
DEFAULT_EFFORTS = {"low": "low", "medium": "medium", "high": "high", "xhigh": "xhigh", "max": "xhigh"}
# While OpenAI sends nothing (a model thinking), Claude Code gets a ping this often: it abandons
# a stream that stays silent for longer than its idle limit.
PING_SECONDS = 10.0
# A request refused for the organization's requests or tokens per minute waits and is sent again,
# each wait at most RATE_WAIT_STEP seconds and all of one request's waits together at most
# RATE_WAIT_SECONDS; only then does Claude Code see the rate limit (and its turn fail).
RATE_WAIT_STEP = 60.0
RATE_WAIT_SECONDS = 900.0
# Claude Code (2.1.323) recognizes these wordings: a message holding the first is a billing error,
# which sets the profile aside (claude_bridge.API_KEY_ERRORS); one matching the second compacts the
# conversation.
CREDIT_TEXT = "Credit balance is too low"
TOO_LONG = "prompt is too long: {actual} tokens > {limit} maximum"
# OpenAI error codes for a conversation past the model's window.
TOO_LONG_CODES = frozenset({"context_length_exceeded", "string_above_max_length"})
# What Claude Code's system prompt starts with for Anthropic's own accounting; nothing for a model.
BILLING_HEADER = "x-anthropic-billing-header:"
# Claude Code's instructions address Claude; the model reads them as addressed to itself.
HARNESS_NOTE = ("You run inside Claude Code, a harness whose instructions were written for Claude: "
                "wherever they address Claude, they address you.")
# An answer replayed verbatim keeps these fields of each item (OpenAI's ids are not kept: nothing
# is stored there to find them by).
REPLAYED = {"reasoning": ("type", "summary", "encrypted_content"),
            "message": ("type", "role", "content", "phase"),
            "function_call": ("type", "call_id", "name", "arguments")}


@dataclass(frozen=True)
class ModelSpec:
    """What one OpenAI model accepts and what it costs, per million tokens (None: not priced)."""
    context_tokens: int | None = None
    max_output_tokens: int | None = None
    input_usd: float | None = None
    cached_input_usd: float | None = None
    output_usd: float | None = None

    def cost(self, usage: dict[str, int]) -> float:
        """The dollars of one response's usage; 0 for a model without prices."""
        rates = (self.input_usd, self.cached_input_usd if self.cached_input_usd is not None else self.input_usd,
                 self.output_usd)
        if any(rate is None for rate in rates):
            return 0.0
        fresh, cached, output = usage["input_tokens"], usage["cache_read_input_tokens"], usage["output_tokens"]
        return (fresh * rates[0] + cached * rates[1] + output * rates[2]) / 1_000_000  # type: ignore[operator]


@dataclass
class GatewaySettings:
    key_file: Path
    model: str
    session_id: str
    small_model: str | None = None
    base_url: str = OPENAI_BASE_URL
    efforts: dict[str, str] = field(default_factory=lambda: dict(DEFAULT_EFFORTS))
    models: dict[str, ModelSpec] = field(default_factory=dict)
    effort: str | None = None  # The session's Claude Code effort, when a request names none.
    store_path: Path | None = None

    @classmethod
    def from_params(cls, params: dict[str, Any], *, session_id: str, effort: str | None,
                    store_path: Path | None) -> GatewaySettings:
        """The bridge's `openai` parameters (runtime.claude.ClaudeHarness.open)."""
        key_file, model = params.get("keyFile"), params.get("model")
        if not isinstance(key_file, str) or not Path(key_file).is_absolute():
            raise ValueError("openai.keyFile must name the profile's key file by its absolute path")
        if not isinstance(model, str) or not model:
            raise ValueError("openai.model must name an OpenAI model")
        models = {}
        for name, spec in (params.get("models") or {}).items():
            spec = spec if isinstance(spec, dict) else {}
            models[str(name)] = ModelSpec(**{key: spec.get(key) for key in (
                "context_tokens", "max_output_tokens", "input_usd", "cached_input_usd", "output_usd")})
        efforts = {**DEFAULT_EFFORTS, **{str(key): str(value) for key, value in (params.get("efforts") or {}).items()}}
        return cls(key_file=Path(key_file), model=model, session_id=session_id,
                   small_model=params.get("smallModel") or None,
                   base_url=str(params.get("baseUrl") or OPENAI_BASE_URL).rstrip("/"),
                   efforts=efforts, models=models, effort=effort, store_path=store_path)

    def spec(self, model: str) -> ModelSpec:
        return self.models.get(model) or ModelSpec()

    def route(self, requested: Any) -> str:
        """The OpenAI model for a request: a configured one by name; Claude Code's small-model calls
        (titles, summaries) on the small model; anything else on the session's model."""
        name = str(requested or "")
        if name in self.models or name == self.model:
            return name
        if self.small_model and (name == self.small_model or "haiku" in name.lower()):
            return self.small_model
        return self.model


class OutputStore:
    """What each response returned, found again by the tool calls of an answer or, for an answer
    without any, by its text. Kept as JSON lines (only the owner may read them), so a resumed
    session finds what earlier activations kept."""

    def __init__(self, path: Path | None):
        self.path = path
        self.entries: dict[str, list[dict[str, Any]]] = {}
        if path is None:
            return
        try:
            lines = path.read_text(encoding="utf-8").splitlines()
        except OSError:
            return
        for line in lines:
            try:
                entry = json.loads(line)
                self.entries[entry["key"]] = entry["items"]
            except (ValueError, KeyError, TypeError):
                continue  # A line cut short by a crash; the rest stand.

    @staticmethod
    def key(calls: list[str], text: str) -> str | None:
        if calls:
            return "calls:" + "\n".join(sorted(calls))
        text = text.strip()
        return "text:" + hashlib.sha256(text.encode("utf-8")).hexdigest() if text else None

    def add(self, output: list[dict[str, Any]]) -> None:
        items = [kept for kept in map(replayable, output) if kept is not None]
        calls = [item["call_id"] for item in items if item["type"] == "function_call"]
        text = "".join(part.get("text", "") for item in items if item["type"] == "message"
                       for part in item.get("content") or [] if isinstance(part, dict))
        key = self.key(calls, text)
        if key is None or not items:
            return
        self.entries[key] = items
        if self.path is None:
            return
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            descriptor = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
            with os.fdopen(descriptor, "a", encoding="utf-8") as handle:
                handle.write(json.dumps({"key": key, "items": items}, ensure_ascii=False, separators=(",", ":")) + "\n")
        except OSError as error:
            # Kept in memory for this activation; a later one sends the answer as text.
            logger.warning("OpenAI outputs were not kept: %s", error)

    def find(self, calls: list[str], text: str) -> list[dict[str, Any]] | None:
        key = self.key(calls, text)
        return self.entries.get(key) if key is not None else None


def replayable(item: Any) -> dict[str, Any] | None:
    """An output item as it is given back: its kind's fields only; None for kinds not replayed."""
    if not isinstance(item, dict) or item.get("type") not in REPLAYED:
        return None
    if item["type"] == "reasoning" and not item.get("encrypted_content"):
        return None  # Nothing the model can use again.
    kept = {key: item[key] for key in REPLAYED[item["type"]] if item.get(key) is not None}
    if item["type"] == "message":
        kept["role"] = "assistant"
        kept["content"] = [{"type": "output_text", "text": part.get("text", "")} for part in item.get("content") or []
                           if isinstance(part, dict) and part.get("type") == "output_text"]
    return kept


# -- Messages request to Responses request ---------------------------------------------------

def _mapping(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _texts(content: Any) -> str:
    if isinstance(content, str):
        return content
    return "".join(block.get("text", "") for block in content or []
                   if isinstance(block, dict) and block.get("type") == "text")


def _media(block: dict[str, Any]) -> dict[str, Any] | None:
    """An image or a document as an input part; None for one OpenAI cannot take."""
    source = _mapping(block.get("source"))
    kind = source.get("type")
    if block.get("type") == "image":
        if kind == "base64":
            return {"type": "input_image", "image_url": f"data:{source.get('media_type')};base64,{source.get('data')}"}
        if kind == "url":
            return {"type": "input_image", "image_url": source.get("url")}
        return None
    if block.get("type") == "document":
        if kind == "base64":
            return {"type": "input_file", "filename": block.get("title") or "document.pdf",
                    "file_data": f"data:{source.get('media_type')};base64,{source.get('data')}"}
        if kind == "text":
            return {"type": "input_text", "text": str(source.get("data") or "")}
        if kind == "url":
            return {"type": "input_file", "file_url": source.get("url")}
    return None


def _schema(schema: Any) -> dict[str, Any]:
    if not isinstance(schema, dict):
        return {"type": "object", "properties": {}}
    return {key: value for key, value in schema.items() if key != "$schema"}


def _tool_choice(choice: Any) -> Any:
    kind = choice.get("type") if isinstance(choice, dict) else None
    if kind == "any":
        return "required"
    if kind == "tool":
        return {"type": "function", "name": choice.get("name")}
    if kind == "none":
        return "none"
    return "auto"


def build_request(body: dict[str, Any], settings: GatewaySettings, store: OutputStore, *,
                  model: str, stream: bool, reasoning: bool = True) -> dict[str, Any]:
    """The Responses request for a Messages request. System text becomes developer messages, in
    place (Claude Code also sends system messages within the conversation); answers kept in
    `store` are given back verbatim, the others as their text and tool calls; tool results become
    function call outputs, and their images a user message after them. `reasoning`: False leaves
    kept reasoning out (OpenAI could not read it)."""
    items: list[dict[str, Any]] = []
    system = body.get("system")
    blocks = [{"type": "text", "text": system}] if isinstance(system, str) else system or []
    instructions = "\n\n".join(block.get("text", "") for block in blocks if isinstance(block, dict)
                               and block.get("text") and not str(block.get("text")).startswith(BILLING_HEADER))
    if instructions:
        items.append({"role": "developer", "content": HARNESS_NOTE + "\n\n" + instructions})
    for message in body.get("messages") or []:
        role, content = message.get("role"), message.get("content")
        blocks = [{"type": "text", "text": content}] if isinstance(content, str) else content or []
        if role == "system":
            text = _texts(blocks)
            if text:
                items.append({"role": "developer", "content": text})
        elif role == "assistant":
            calls = [block for block in blocks if isinstance(block, dict) and block.get("type") == "tool_use"]
            text = _texts(blocks)
            kept = store.find([str(block.get("id")) for block in calls], text)
            if kept is not None:
                items.extend(item for item in kept if reasoning or item["type"] != "reasoning")
                continue
            if text:
                items.append({"type": "message", "role": "assistant",
                              "content": [{"type": "output_text", "text": text}]})
            items.extend({"type": "function_call", "call_id": str(block.get("id")), "name": str(block.get("name")),
                          "arguments": json.dumps(block.get("input") or {}, ensure_ascii=False)} for block in calls)
        else:
            parts: list[dict[str, Any]] = []
            images: list[dict[str, Any]] = []

            def flush() -> None:
                if parts:
                    items.append({"role": "user", "content": list(parts)})
                    parts.clear()
            for block in blocks:
                if not isinstance(block, dict):
                    continue
                kind = block.get("type")
                if kind == "text" and block.get("text"):
                    parts.append({"type": "input_text", "text": block["text"]})
                elif kind in {"image", "document"}:
                    media = _media(block)
                    if media is not None:
                        parts.append(media)
                elif kind == "tool_result":
                    flush()
                    result = block.get("content")
                    nested = result if isinstance(result, list) else []
                    images.extend(media for media in (_media(part) for part in nested if isinstance(part, dict))
                                  if media is not None)
                    output = _texts(result) or ("(no output)" if not nested else "(see the attached content)")
                    items.append({"type": "function_call_output", "call_id": str(block.get("tool_use_id")),
                                  "output": output})
            if images:
                parts[:0] = [{"type": "input_text", "text": "Content the tool results above returned:"}, *images]
            flush()
    tools = [{"type": "function", "name": tool["name"], "description": tool.get("description") or "",
              "parameters": _schema(tool.get("input_schema")), "strict": False}
             for tool in body.get("tools") or []
             if isinstance(tool, dict) and tool.get("name") and "input_schema" in tool and tool.get("type") in {None, "custom"}]
    request: dict[str, Any] = {"model": model, "input": items, "store": False, "stream": stream,
                               "include": ["reasoning.encrypted_content"], "prompt_cache_key": settings.session_id}
    if tools:
        choice = body.get("tool_choice")
        request.update(tools=tools, tool_choice=_tool_choice(choice),
                       parallel_tool_calls=not (isinstance(choice, dict) and choice.get("disable_parallel_tool_use")))
    output_config = _mapping(body.get("output_config"))
    level = output_config.get("effort") or settings.effort
    effort = settings.efforts.get(str(level)) if level else None
    if effort and effort != "none":
        request["reasoning"] = {"effort": effort}
    limit = settings.spec(model).max_output_tokens
    requested = body.get("max_tokens")
    if isinstance(requested, int) and requested > 0:
        request["max_output_tokens"] = min(requested, limit) if limit else requested
    elif limit:
        request["max_output_tokens"] = limit
    return request


# -- Responses output to Messages output -----------------------------------------------------

def anthropic_usage(usage: Any) -> dict[str, int]:
    """OpenAI's counts as Claude Code reads them: input less the part read from the cache, that
    part, and the output (reasoning included)."""
    usage = usage if isinstance(usage, dict) else {}

    def count(value: Any) -> int:
        return value if type(value) is int and value >= 0 else 0
    total = count(usage.get("input_tokens"))
    details = _mapping(usage.get("input_tokens_details"))
    cached = min(total, count(details.get("cached_tokens")))
    return {"input_tokens": total - cached, "cache_read_input_tokens": cached,
            "cache_creation_input_tokens": 0, "output_tokens": count(usage.get("output_tokens"))}


def stop_reason(response: dict[str, Any]) -> str:
    if any(isinstance(item, dict) and item.get("type") == "function_call" for item in response.get("output") or []):
        return "tool_use"
    if response.get("status") == "incomplete":
        reason = str(_mapping(response.get("incomplete_details")).get("reason"))
        return {"max_output_tokens": "max_tokens", "content_filter": "refusal"}.get(reason, "end_turn")
    return "end_turn"


def _arguments(item: dict[str, Any]) -> dict[str, Any]:
    try:
        value = json.loads(item.get("arguments") or "{}")
    except ValueError:
        return {}
    return value if isinstance(value, dict) else {}


def message_from_response(response: dict[str, Any], model: str) -> dict[str, Any]:
    """A whole Responses answer as a Messages answer (a request without streaming)."""
    content: list[dict[str, Any]] = []
    for item in response.get("output") or []:
        if not isinstance(item, dict):
            continue
        if item.get("type") == "message":
            text = "".join(part.get("text", "") or part.get("refusal", "") for part in item.get("content") or []
                           if isinstance(part, dict))
            if text:
                content.append({"type": "text", "text": text})
        elif item.get("type") == "function_call":
            content.append({"type": "tool_use", "id": item.get("call_id"), "name": item.get("name"),
                            "input": _arguments(item)})
    return {"id": "msg_" + uuid.uuid4().hex, "type": "message", "role": "assistant", "model": model,
            "content": content, "stop_reason": stop_reason(response), "stop_sequence": None,
            "usage": anthropic_usage(response.get("usage"))}


def sse(name: str, data: dict[str, Any]) -> bytes:
    return f"event: {name}\ndata: {json.dumps(data, ensure_ascii=False, separators=(',', ':'))}\n\n".encode()


PING = sse("ping", {"type": "ping"})


class EventTranslator:
    """Responses stream events in, one Messages stream out once the response has ended.

    Claude Code takes a request's input and cached tokens from its message_start event, which must
    come first, and OpenAI reports them only when the response ends: so nothing but pings is sent
    while the model works, and then the whole answer at once, its counts in message_start (the
    project's context rotation reads each request's input). Each output message becomes a text
    block and each function call a tool use block; reasoning is not shown."""

    def __init__(self, model: str):
        self.model = model
        self.items: dict[int, dict[str, Any]] = {}  # Output items that ended, by output index.
        self.response: dict[str, Any] | None = None  # The final response, once it ended.
        self.error: str | None = None

    def feed(self, event: dict[str, Any]) -> list[bytes]:
        kind = event.get("type")
        if kind == "response.output_item.done" and isinstance(event.get("output_index"), int) \
                and isinstance(event.get("item"), dict):
            self.items[event["output_index"]] = event["item"]
            return []
        if kind in {"response.completed", "response.incomplete"}:
            response = _mapping(event.get("response"))
            if not isinstance(response.get("output"), list) or not response["output"]:
                response = {**response, "output": [self.items[index] for index in sorted(self.items)]}
            self.response = response
            return self.answer(response)
        if kind in {"response.failed", "error"}:
            error = _mapping(_mapping(event.get("response")).get("error")) or event
            return self.fail(str(error.get("message") or "OpenAI could not finish the response"))
        return []

    def answer(self, response: dict[str, Any]) -> list[bytes]:
        message = message_from_response(response, self.model)
        usage = message["usage"]
        start: dict[str, Any] = {key: message[key] for key in ("id", "type", "role", "model")}
        start.update(content=[], stop_reason=None, stop_sequence=None, usage=usage)
        events = [sse("message_start", {"type": "message_start", "message": start})]
        for index, block in enumerate(message["content"]):
            if block["type"] == "text":
                start = {"type": "text", "text": ""}
                delta = {"type": "text_delta", "text": block["text"]}
            else:
                start = {**block, "input": {}}
                delta = {"type": "input_json_delta", "partial_json": json.dumps(block["input"], ensure_ascii=False)}
            events += [sse("content_block_start", {"type": "content_block_start", "index": index, "content_block": start}),
                       sse("content_block_delta", {"type": "content_block_delta", "index": index, "delta": delta}),
                       sse("content_block_stop", {"type": "content_block_stop", "index": index})]
        events += [sse("message_delta", {"type": "message_delta",
                                         "delta": {"stop_reason": message["stop_reason"], "stop_sequence": None},
                                         "usage": usage}),
                   sse("message_stop", {"type": "message_stop"})]
        return events

    def fail(self, message: str) -> list[bytes]:
        """An error in place of the answer; Claude Code tries the request again."""
        self.error = message
        return [sse("error", {"type": "error", "error": {"type": "overloaded_error", "message": message}})]


# -- Errors ----------------------------------------------------------------------------------

def _anthropic(status: int, kind: str, message: str) -> tuple[int, dict[str, Any]]:
    return status, {"type": "error", "error": {"type": kind, "message": message}}


def anthropic_error(status: int, content: bytes, limit: int | None) -> tuple[int, dict[str, Any]]:
    """OpenAI's error answer as the Messages error Claude Code acts on."""
    try:
        body = json.loads(content or b"{}")
    except ValueError:
        body = {}
    error = _mapping(_mapping(body).get("error"))
    message = str(error.get("message") or content[:500].decode("utf-8", "replace") or f"OpenAI answered {status}")
    code, kind = str(error.get("code") or ""), str(error.get("type") or "")
    if code == "insufficient_quota" or kind == "insufficient_quota":
        return _anthropic(400, "invalid_request_error", f"{CREDIT_TEXT} on this OpenAI key: {message}")
    if code in TOO_LONG_CODES:
        window = limit or 0
        return _anthropic(400, "invalid_request_error", TOO_LONG.format(actual=window + 1, limit=window) + f" ({message})")
    if status == 401:
        return _anthropic(401, "authentication_error", f"OpenAI refused the key: {message}")
    if status == 403:
        return _anthropic(403, "permission_error", f"OpenAI: {message}")
    if status == 404:
        return _anthropic(404, "not_found_error", f"OpenAI: {message}")
    if status == 429:
        return _anthropic(429, "rate_limit_error", f"OpenAI: {message}")
    if status >= 500:
        return _anthropic(529 if status == 503 else 500, "overloaded_error" if status == 503 else "api_error",
                          f"OpenAI: {message}")
    return _anthropic(400, "invalid_request_error", f"OpenAI: {message}")


def duration_seconds(text: str) -> float | None:
    """OpenAI's spelling of a wait ("1.432s", "20ms", "6m0s", "1h2m3s") in seconds; None if it is none."""
    parts = re.findall(r"(\d+(?:\.\d+)?)(ms|h|m|s)", text or "")
    if not parts:
        return None
    return sum(float(number) * {"ms": 0.001, "s": 1.0, "m": 60.0, "h": 3600.0}[unit] for number, unit in parts)


def rate_limit_delay(status: int, content: bytes, headers: Any, waits: int) -> float | None:
    """How long to wait before asking again after a rate limit (429 for requests or tokens per
    minute); None for any other answer, an organization out of credit included. The wait is what
    OpenAI names (retry-after-ms, retry-after, or "try again in ..." in its message), else 2^waits
    seconds; at most RATE_WAIT_STEP seconds, with up to a quarter more so that sessions that were
    refused together do not all ask again at once."""
    if status != 429:
        return None
    try:
        body = json.loads(content or b"{}")
    except ValueError:
        body = {}
    error = _mapping(_mapping(body).get("error"))
    if "insufficient_quota" in (str(error.get("code")), str(error.get("type"))):
        return None
    named: float | None = None
    try:
        if headers.get("retry-after-ms"):
            named = float(headers["retry-after-ms"]) / 1000
        elif headers.get("retry-after"):
            named = float(headers["retry-after"])
    except (TypeError, ValueError):
        named = None
    if named is None:
        found = re.search(r"try again in ((?:\d+(?:\.\d+)?(?:ms|h|m|s))+)", str(error.get("message") or ""))
        named = duration_seconds(found.group(1)) if found else None
    seconds = named if named is not None else float(2 ** min(waits, 6))
    seconds = min(max(seconds, 0.2), RATE_WAIT_STEP)
    return seconds * (1 + random.uniform(0, 0.25))


def unreadable_reasoning(status: int, content: bytes) -> bool:
    """Whether OpenAI refused a request for the reasoning given back, as for reasoning kept under
    another organization's key."""
    if status != 400:
        return False
    text = content.decode("utf-8", "replace").lower()
    return "encrypted" in text or "reasoning" in text


# -- The endpoint ----------------------------------------------------------------------------

class OpenAIGateway:
    """One session's endpoint, on 127.0.0.1 at a port of its own."""

    def __init__(self, settings: GatewaySettings, *, transport: httpx.AsyncBaseTransport | None = None,
                 ping_seconds: float | None = None, rate_wait_seconds: float | None = None):
        self.settings = settings
        self.token = secrets.token_urlsafe(32)
        self.store = OutputStore(settings.store_path)
        self.ping_seconds = ping_seconds if ping_seconds is not None else PING_SECONDS
        self.rate_wait_seconds = rate_wait_seconds if rate_wait_seconds is not None else RATE_WAIT_SECONDS
        self.rate_limited = 0  # Rate-limit refusals waited out.
        self.client = httpx.AsyncClient(
            base_url=settings.base_url, transport=transport,
            # A response may think for many minutes before its first byte; a connection that went
            # silent for half an hour is taken as lost.
            timeout=httpx.Timeout(connect=30.0, read=1800.0, write=120.0, pool=30.0))
        self.spent = 0.0  # Dollars not yet reported (take_spent).
        self.last_error: str | None = None  # OpenAI's own words for the last error it answered.
        self.port: int | None = None
        self._server: Any = None
        self._socket: socket.socket | None = None

    # Lifecycle

    async def start(self) -> int:
        import uvicorn

        self._socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._socket.bind(("127.0.0.1", 0))
        self.port = self._socket.getsockname()[1]
        # No logging configuration of its own (log_config None): the bridge's logging stays as it is.
        # A response still streaming when the session closes is cut after a few seconds.
        config = uvicorn.Config(self.app(), log_config=None, log_level="warning", lifespan="off",
                                access_log=False, timeout_graceful_shutdown=5)
        config.load()
        self._server = uvicorn.Server(config)
        # Server.serve's own steps, without its signal handlers and main loop: the bridge's signal
        # handling stays as it is, and the gateway lives as long as the session.
        self._server.lifespan = config.lifespan_class(config)
        await self._server.startup(sockets=[self._socket])
        return self.port

    async def close(self) -> None:
        if self._server is not None:
            try:
                await self._server.shutdown(sockets=[self._socket] if self._socket is not None else None)
            except Exception as error:
                logger.warning("The OpenAI gateway did not stop cleanly: %s", error)
            self._server = None
        if self._socket is not None:
            self._socket.close()
            self._socket = None
        await self.client.aclose()

    def take_spent(self) -> float:
        spent, self.spent = self.spent, 0.0
        return spent

    def environment(self) -> dict[str, str]:
        """What Claude Code needs to use this gateway (claude_bridge adds it to its environment)."""
        assert self.port is not None
        spec = self.settings.spec(self.settings.model)
        environment = {
            "ANTHROPIC_BASE_URL": f"http://127.0.0.1:{self.port}",
            # Its small-model calls go here too, on the configured small model (OpenAIGateway.route).
            "ANTHROPIC_DEFAULT_HAIKU_MODEL": self.settings.small_model or self.settings.model,
            # Pings keep the stream alive; these bound only a request that never starts streaming,
            # such as one waiting out a rate limit here (RATE_WAIT_SECONDS).
            "API_TIMEOUT_MS": "3600000",
            "CLAUDE_STREAM_FIRST_BYTE_TIMEOUT_MS": "3600000",
        }
        if spec.context_tokens:
            # Claude Code compacts the conversation before it passes the model's window.
            environment["CLAUDE_CODE_MAX_CONTEXT_TOKENS"] = str(spec.context_tokens)
        if spec.max_output_tokens:
            environment["CLAUDE_CODE_MAX_OUTPUT_TOKENS"] = str(spec.max_output_tokens)
        return environment

    # HTTP

    def app(self) -> Any:
        from starlette.applications import Starlette
        from starlette.routing import Route

        return Starlette(routes=[Route("/v1/messages", self._messages, methods=["POST"]),
                                 Route("/{path:path}", self._missing, methods=["GET", "POST"])])

    async def _missing(self, request: Any) -> Any:
        from starlette.responses import JSONResponse

        # count_tokens, model discovery and the rest: Claude Code estimates without them.
        status, body = _anthropic(404, "not_found_error", "Not served by the OpenAI gateway")
        return JSONResponse(body, status_code=status)

    def _authorized(self, request: Any) -> bool:
        offered = request.headers.get("x-api-key") or ""
        bearer = request.headers.get("authorization") or ""
        if not offered and bearer.lower().startswith("bearer "):
            offered = bearer[7:]
        return hmac.compare_digest(offered.strip().encode(), self.token.encode())

    def _key(self) -> str:
        try:
            return self.settings.key_file.read_text(encoding="utf-8").strip()
        except OSError:
            return ""

    async def _messages(self, request: Any) -> Any:
        from starlette.responses import JSONResponse, StreamingResponse

        if not self._authorized(request):
            status, body = _anthropic(401, "authentication_error", "Not this session's gateway token")
            return JSONResponse(body, status_code=status)
        try:
            payload = await request.json()
        except ValueError:
            status, body = _anthropic(400, "invalid_request_error", "Expected a JSON Messages request")
            return JSONResponse(body, status_code=status)
        key = self._key()
        if not key:
            # No key yet: a refused credential, which sets the profile aside until a key is written.
            self.last_error = "No OpenAI API key in the profile's key file"
            status, body = _anthropic(401, "authentication_error", self.last_error)
            return JSONResponse(body, status_code=status)
        stream = bool(payload.get("stream"))
        model = self.settings.route(payload.get("model"))
        shown = str(payload.get("model") or model)
        upstream = None
        reasoning, waits, waited = True, 0, 0.0
        while True:
            body = build_request(payload, self.settings, self.store, model=model, stream=stream, reasoning=reasoning)
            try:
                upstream = await self.client.send(self.client.build_request(
                    "POST", "/responses", json=body, headers={"Authorization": f"Bearer {key}"}), stream=True)
            except httpx.HTTPError as error:
                self.last_error = f"OpenAI could not be reached: {type(error).__name__}: {error}"
                status, answer = _anthropic(529, "overloaded_error", self.last_error)
                return JSONResponse(answer, status_code=status)
            if upstream.status_code == 200:
                break
            content = await upstream.aread()
            await upstream.aclose()
            if reasoning and unreadable_reasoning(upstream.status_code, content) and any(
                    item.get("type") == "reasoning" for item in body["input"]):
                logger.info("OpenAI could not read the reasoning given back; sending the request without it")
                reasoning = False
                continue
            delay = rate_limit_delay(upstream.status_code, content, upstream.headers, waits)
            if delay is not None and waited + delay <= self.rate_wait_seconds:
                # The organization's requests or tokens per minute: the request waits here, as long
                # as OpenAI says, instead of ending Claude Code's turn; Claude Code waits for its
                # answer (API_TIMEOUT_MS, CLAUDE_STREAM_FIRST_BYTE_TIMEOUT_MS).
                waits, waited = waits + 1, waited + delay
                self.rate_limited += 1
                await asyncio.sleep(delay)
                key = self._key() or key  # A key written meanwhile is used from now on.
                continue
            status, answer = anthropic_error(upstream.status_code, content, self.settings.spec(model).context_tokens)
            self.last_error = answer["error"]["message"]
            retry = upstream.headers.get("retry-after")
            return JSONResponse(answer, status_code=status, headers={"retry-after": retry} if retry else None)
        assert upstream is not None
        if not stream:
            try:
                response = json.loads(await upstream.aread())
            except (ValueError, httpx.HTTPError) as error:
                status, answer = _anthropic(529, "overloaded_error", f"OpenAI's answer could not be read: {error}")
                return JSONResponse(answer, status_code=status)
            finally:
                await upstream.aclose()
            self._record(response, model)
            return JSONResponse(message_from_response(response, shown))
        return StreamingResponse(self._relay(upstream, model, shown), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache"})

    async def _relay(self, upstream: httpx.Response, model: str, shown: str) -> AsyncIterator[bytes]:
        translator = EventTranslator(shown)
        queue: asyncio.Queue[Any] = asyncio.Queue()

        async def pump() -> None:
            try:
                async for line in upstream.aiter_lines():
                    await queue.put(line)
                await queue.put(None)
            except asyncio.CancelledError:
                raise
            except Exception as error:
                await queue.put(error)
        reader = asyncio.create_task(pump())
        try:
            yield PING  # The stream's first bytes at once; the answer follows when OpenAI's ends.
            while translator.response is None and translator.error is None:
                try:
                    line = await asyncio.wait_for(queue.get(), self.ping_seconds)
                except TimeoutError:
                    yield PING
                    continue
                if line is None or isinstance(line, Exception):
                    detail = f": {line}" if isinstance(line, Exception) else ""
                    yield b"".join(translator.fail("OpenAI's stream ended before the response did" + detail))
                    break
                if not line.startswith("data:"):
                    continue
                try:
                    event = json.loads(line[5:].strip())
                except ValueError:
                    continue
                if isinstance(event, dict):
                    events = translator.feed(event)
                    if events:
                        yield b"".join(events)
        finally:
            reader.cancel()
            await asyncio.gather(reader, return_exceptions=True)
            await upstream.aclose()
        if translator.response is not None:
            self._record(translator.response, model)
        elif translator.error is not None:
            self.last_error = translator.error

    def _record(self, response: dict[str, Any], model: str) -> None:
        """Keep what the response returned and count what it cost."""
        output = response.get("output")
        if isinstance(output, list):
            self.store.add(output)
        cost = self.settings.spec(model).cost(anthropic_usage(response.get("usage")))
        if math.isfinite(cost) and cost > 0:
            self.spent += cost
