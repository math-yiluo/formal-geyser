"""A model-free stand-in for claude_agent_sdk, driven by named scenarios.

Only the surface claude_bridge uses is modelled. A scenario receives the fake client and
the prompt message and yields SDK messages; it can call TaskHub tools through the real
PreToolUse hook and MCP handler the bridge registered.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any
from uuid import uuid4

__version__ = "0.2.181"


class _cli_version:  # noqa: N801 - stands in for the claude_agent_sdk._cli_version module
    __cli_version__ = "2.1.323"


@dataclass
class TextBlock:
    text: str


@dataclass
class ThinkingBlock:
    thinking: str
    signature: str = ""


@dataclass
class ToolUseBlock:
    id: str
    name: str
    input: dict[str, Any]


@dataclass
class ToolResultBlock:
    tool_use_id: str
    content: Any = None
    is_error: bool | None = None


@dataclass
class AssistantMessage:
    content: list[Any]
    model: str = "claude-test"
    parent_tool_use_id: str | None = None
    error: str | None = None
    usage: dict[str, Any] | None = None
    message_id: str | None = None
    stop_reason: str | None = None
    session_id: str | None = None
    uuid: str | None = None


@dataclass
class UserMessage:
    content: Any
    uuid: str | None = None
    parent_tool_use_id: str | None = None
    tool_use_result: dict[str, Any] | None = None


@dataclass
class SystemMessage:
    subtype: str
    data: dict[str, Any]


@dataclass
class ResultMessage:
    subtype: str = "success"
    duration_ms: int = 0
    duration_api_ms: int = 0
    is_error: bool = False
    num_turns: int = 1
    session_id: str = ""
    stop_reason: str | None = None
    total_cost_usd: float | None = None
    usage: dict[str, Any] | None = None
    result: str | None = None
    structured_output: Any = None
    model_usage: dict[str, Any] | None = None
    permission_denials: list[Any] | None = None
    deferred_tool_use: Any = None
    errors: list[str] | None = None
    api_error_status: int | None = None
    uuid: str | None = None
    terminal_reason: str | None = None


@dataclass
class RateLimitInfo:
    status: str
    resets_at: int | None = None
    rate_limit_type: str | None = None
    utilization: float | None = None
    overage_status: str | None = None
    overage_resets_at: int | None = None
    overage_disabled_reason: str | None = None
    raw: dict[str, Any] = field(default_factory=dict)


@dataclass
class RateLimitEvent:
    rate_limit_info: RateLimitInfo
    uuid: str = ""
    session_id: str = ""


@dataclass
class HookMatcher:
    matcher: str | None = None
    hooks: list[Any] = field(default_factory=list)
    timeout: float | None = None


@dataclass
class SdkMcpTool:
    name: str
    description: str
    input_schema: Any
    handler: Any
    annotations: Any = None


class ToolAnnotations:
    def __init__(self, **values: Any):
        self.__dict__.update(values)


def create_sdk_mcp_server(name: str, version: str = "1.0.0", tools: list[SdkMcpTool] | None = None):
    return {"type": "sdk", "name": name, "instance": {tool.name: tool for tool in tools or []}}


class ClaudeAgentOptions:
    def __init__(self, **values: Any):
        self.__dict__.update(values)


SUBSCRIPTION = {"subscriptionType": "max", "apiKeySource": "none", "tokenSource": "claude.ai"}
# What Claude Code reports with a Console key from apiKeyHelper: no subscription.
KEYED = {"apiKeySource": "apiKeyHelper"}
# "restored": what the "ledger" scenario's cost ledger held before its turn (None: a result without counts).
# "cost": the dollars the "priced" scenario's result reports for the session (total, per model).
STATE: dict[str, Any] = {"scenario": "complete", "account": dict(SUBSCRIPTION), "clients": [], "restored": {},
                         "cost": (0.75, {"claude-test": 0.5, "claude-haiku": 0.25})}


def select(name: str, account: dict[str, Any] | None = None) -> None:
    STATE.update(scenario=name, account=dict(SUBSCRIPTION) if account is None else account, clients=[],
                 restored={}, cost=(0.75, {"claude-test": 0.5, "claude-haiku": 0.25}))


class ClaudeSDKClient:
    def __init__(self, options: ClaudeAgentOptions):
        self.options = options
        self.prompts: list[dict[str, Any]] = []
        self.interrupted = asyncio.Event()
        self.disconnected = False
        self._queue: asyncio.Queue = asyncio.Queue()
        self._producer: asyncio.Task | None = None
        STATE["clients"].append(self)

    async def connect(self, prompt: Any = None) -> None:
        if STATE["scenario"] == "no_start":
            raise RuntimeError("Claude Code exited at startup")

    async def get_server_info(self) -> dict[str, Any]:
        return {"account": STATE["account"]}

    async def query(self, prompt: Any) -> None:
        async for message in prompt:
            self.prompts.append(message)
        scenario = SCENARIOS[STATE["scenario"]]

        async def produce():
            async for item in scenario(self, self.prompts[-1]):
                await self._queue.put(item)
        self._producer = asyncio.create_task(produce())

    async def receive_response(self):
        while True:
            message = await self._queue.get()
            yield message
            if isinstance(message, ResultMessage):
                return

    async def interrupt(self) -> None:
        self.interrupted.set()

    async def disconnect(self) -> None:
        self.disconnected = True
        if self._producer is not None and not self._producer.done():
            self._producer.cancel()

    async def pre_tool_use(self, name: str, tool_input: dict[str, Any], tool_use_id: str | None = None):
        tool_use_id = tool_use_id or "toolu_" + uuid4().hex
        outcome: dict[str, Any] = {}
        for matcher in self.options.hooks.get("PreToolUse", []):
            for hook in matcher.hooks:
                outcome = await hook({"tool_name": name, "tool_input": tool_input, "tool_use_id": tool_use_id},
                                     tool_use_id, None) or outcome
        return outcome

    async def call_tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        await self.pre_tool_use("mcp__taskhub__" + name, arguments)
        return await self.options.mcp_servers["taskhub"]["instance"][name].handler(arguments)


def _usage(input_tokens: int, output_tokens: int, cached: int = 0) -> dict[str, int]:
    return {"input_tokens": input_tokens, "output_tokens": output_tokens,
            "cache_read_input_tokens": cached, "cache_creation_input_tokens": 0}


def _init(**data: Any) -> SystemMessage:
    return SystemMessage("init", {"apiKeySource": "none", "claude_code_version": "2.1.323",
                                  "model": "claude-test", **data})


async def complete(client: ClaudeSDKClient, prompt: dict[str, Any]):
    yield _init()
    reply = await client.call_tool("taskhub_actions", {})
    yield AssistantMessage([ToolUseBlock("toolu_bash", "Bash", {"command": "cat Main.lean"})],
                           usage=_usage(100, 10, 50), message_id="msg_1", uuid=str(uuid4()))
    yield UserMessage([ToolResultBlock("toolu_bash", "ok", False)])
    yield AssistantMessage([TextBlock("Checked: " + reply["content"][0]["text"][:40])],
                           usage=_usage(120, 30, 60), message_id="msg_2", uuid=str(uuid4()))
    yield SystemMessage("compact_boundary", {"compact_metadata": {"trigger": "auto"}})
    yield ResultMessage(usage=_usage(220, 50, 110), result="done", uuid=str(uuid4()))


async def drain(client: ClaudeSDKClient, prompt: dict[str, Any]):
    yield _init()
    await client.call_tool("taskhub_call", {"operation": "wait", "arguments": {}})
    await asyncio.wait_for(client.interrupted.wait(), 10)
    yield ResultMessage(subtype="error_during_execution", is_error=True, usage=_usage(10, 1))


async def overage(client: ClaudeSDKClient, prompt: dict[str, Any]):
    yield _init()
    yield RateLimitEvent(RateLimitInfo("allowed", rate_limit_type="overage", resets_at=1790000000))
    await asyncio.wait_for(client.interrupted.wait(), 10)
    yield ResultMessage(subtype="error_during_execution", is_error=True)


async def warning(client: ClaudeSDKClient, prompt: dict[str, Any]):
    yield _init()
    yield RateLimitEvent(RateLimitInfo("allowed_warning", rate_limit_type="five_hour", utilization=0.8,
                                       resets_at=1790000000))
    yield ResultMessage(usage=_usage(10, 1), result="done", uuid=str(uuid4()))


async def api_key(client: ClaudeSDKClient, prompt: dict[str, Any]):
    yield _init(apiKeySource="ANTHROPIC_API_KEY")
    await asyncio.wait_for(client.interrupted.wait(), 10)
    yield ResultMessage(subtype="error_during_execution", is_error=True)


def _keyed_init() -> SystemMessage:
    """The init message with the credential source the selected account reports."""
    return _init(apiKeySource=STATE["account"].get("apiKeySource", "none"))


async def priced(client: ClaudeSDKClient, prompt: dict[str, Any]):
    """One request, and a result that reports the session's cost (STATE["cost"])."""
    yield _keyed_init()
    yield AssistantMessage([TextBlock("Done.")], usage=_usage(100, 10), message_id="msg_" + uuid4().hex,
                           uuid=str(uuid4()))
    total, models = STATE["cost"]
    yield ResultMessage(usage=_usage(100, 10), total_cost_usd=total, result="done", uuid=str(uuid4()),
                        model_usage={name: {"inputTokens": 50, "outputTokens": 5, "costUSD": cost}
                                     for name, cost in models.items()})


async def credit(client: ClaudeSDKClient, prompt: dict[str, Any]):
    """The Console organization has no credit left: how Claude Code 2.1.323 reports it."""
    yield _keyed_init()
    yield AssistantMessage([TextBlock("Credit balance is too low")], error="billing_error", uuid=str(uuid4()))
    yield ResultMessage(subtype="success", is_error=True, result="Credit balance is too low", api_error_status=400)


async def throttled(client: ClaudeSDKClient, prompt: dict[str, Any]):
    """Requests above the organization's rate, which Claude Code retried until it gave up."""
    yield _keyed_init()
    yield RateLimitEvent(RateLimitInfo("rejected", rate_limit_type="five_hour", resets_at=1790000000))
    yield AssistantMessage([TextBlock("Rate limited; try again later")], error="rate_limit", uuid=str(uuid4()))
    yield ResultMessage(subtype="success", is_error=True, result="Rate limited", api_error_status=429)


async def gateway(client: ClaudeSDKClient, prompt: dict[str, Any]):
    """On an OpenAI profile: one request to the session's gateway, as Claude Code makes it (the
    base URL from its environment, the token from its apiKeyHelper), whose answer it shows; the
    result prices the request as Claude Code would (wrongly, for a model it does not know)."""
    import json
    import shlex
    from pathlib import Path

    import httpx

    yield _keyed_init()
    token = Path(shlex.split(json.loads(client.options.settings)["apiKeyHelper"])[1]).read_text().strip()
    async with httpx.AsyncClient(base_url=client.options.env["ANTHROPIC_BASE_URL"]) as http:
        response = await http.post("/v1/messages?beta=true", headers={"x-api-key": token}, json={
            "model": client.options.model, "max_tokens": 1000, "stream": False,
            "messages": [{"role": "user", "content": prompt["message"]["content"]}]})
    STATE["gateway"] = response
    answer = response.json()
    if response.status_code != 200:
        yield AssistantMessage([TextBlock(answer["error"]["message"])], error="billing_error"
                               if "credit balance" in answer["error"]["message"].lower() else "unknown",
                               uuid=str(uuid4()))
        yield ResultMessage(subtype="success", is_error=True, result=answer["error"]["message"])
        return
    counts = answer["usage"]
    yield AssistantMessage([TextBlock(block["text"]) for block in answer["content"] if block["type"] == "text"],
                           usage=counts, message_id=answer["id"], uuid=str(uuid4()))
    yield ResultMessage(usage=counts, total_cost_usd=0.0013, result="done", uuid=str(uuid4()))


def _plus(*counts: dict[str, int]) -> dict[str, int]:
    return {key: sum(count.get(key, 0) for count in counts) for count in counts for key in count}


async def ledger(client: ClaudeSDKClient, prompt: dict[str, Any]):
    """One request (160 tokens). The result reports the cost ledger, as Claude Code does: what it
    restored (STATE["restored"]), the request, and 5 output tokens no message showed."""
    yield _init()
    own = _usage(100, 10, 50)
    yield AssistantMessage([TextBlock("Done.")], usage=own, message_id="msg_" + uuid4().hex, uuid=str(uuid4()))
    restored = STATE["restored"]
    if restored is None:
        yield ResultMessage(result="done", uuid=str(uuid4()))
        return
    reading = _plus(restored, own, _usage(0, 5))
    modeled = {"inputTokens": reading["input_tokens"], "outputTokens": reading["output_tokens"],
               "cacheReadInputTokens": reading["cache_read_input_tokens"],
               "cacheCreationInputTokens": reading["cache_creation_input_tokens"]}
    yield ResultMessage(usage=reading, model_usage={"claude-test": modeled}, result="done", uuid=str(uuid4()))


async def decision(client: ClaudeSDKClient, prompt: dict[str, Any]):
    """A decision's turn: the model writes a line, tries Bash and gives its answer through Claude
    Code's answer tool; the result carries the answer as structured output. What the bridge's
    hook said to each tool is kept in STATE["decision_hooks"]."""
    yield _init()
    STATE["decision_hooks"] = {"Bash": await client.pre_tool_use("Bash", {"command": "ls"}),
                               "StructuredOutput": await client.pre_tool_use("StructuredOutput",
                                                                             {"worker": "Worker 17"})}
    yield AssistantMessage([TextBlock("Worker 17 did this before."),
                            ToolUseBlock("toolu_answer", "StructuredOutput", {"worker": "Worker 17"})],
                           usage=_usage(40, 5), message_id="msg_1", uuid=str(uuid4()))
    yield UserMessage([ToolResultBlock("toolu_answer", "Structured output provided successfully", False)])
    yield ResultMessage(usage=_usage(40, 5), result="", structured_output={"worker": "Worker 17"}, uuid=str(uuid4()))


SCENARIOS = {"complete": complete, "drain": drain, "overage": overage, "warning": warning, "api_key": api_key,
             "ledger": ledger, "no_start": complete, "priced": priced, "credit": credit, "throttled": throttled,
             "gateway": gateway, "decision": decision}
