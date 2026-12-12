"""Claude backend: the bridge, its subscription-only policy, and the shared harness contract.

Nothing here starts a model or Claude Code: the bridge runs against fake_claude_sdk.
"""
from __future__ import annotations

import asyncio
import json
import shlex
import sys
from pathlib import Path

import pytest

from formal_geyser.coordination.models import ClaudeConfig
from formal_geyser.coordination.runtime import claude_bridge
from formal_geyser.coordination.runtime.claude import ClaudeHarness
from formal_geyser.coordination.runtime.claude_bridge import (
    Bridge,
    BridgeError,
    read_session,
    settings_for,
    subscription_environment,
    usage_totals,
)
from formal_geyser.coordination.runtime.rpc import RpcRemoteError
from formal_geyser.coordination.runtime.tools import dynamic_tools

from . import fake_claude_sdk as fake

LAUNCHER = """
import sys
sys.path.insert(0, {tests!r})
import fake_claude_sdk
fake_claude_sdk.select(sys.argv[1], None if sys.argv[2] == "-" else __import__("json").loads(sys.argv[2]))
sys.modules["claude_agent_sdk"] = fake_claude_sdk
from formal_geyser.coordination.runtime import claude_bridge
sys.exit(claude_bridge.main())
"""


def test_subscription_environment_removes_every_api_billing_source():
    environment = {"ANTHROPIC_API_KEY": "sk-x", "ANTHROPIC_AUTH_TOKEN": "t", "ANTHROPIC_BASE_URL": "u",
                   "anthropic_profile": "p", "CLAUDE_CODE_USE_BEDROCK": "1", "CLAUDE_CODE_USE_VERTEX": "1",
                   "AWS_BEARER_TOKEN_BEDROCK": "b", "CLAUDECODE": "1",
                   "CLAUDE_CODE_OAUTH_TOKEN": "subscription", "PATH": "/bin"}
    assert subscription_environment(environment) == {"CLAUDE_CODE_OAUTH_TOKEN": "subscription", "PATH": "/bin"}


def test_usage_counts_cache_reads_as_input_in_either_spelling():
    snake = usage_totals({"input_tokens": 3, "cache_read_input_tokens": 5, "cache_creation_input_tokens": 7,
                          "output_tokens": 11})
    camel = usage_totals({"inputTokens": 3, "cacheReadInputTokens": 5, "cacheCreationInputTokens": 7,
                          "outputTokens": 11})
    assert snake == camel == {"totalTokens": 26, "inputTokens": 15, "cachedInputTokens": 5,
                              "cacheCreationInputTokens": 7, "outputTokens": 11}


def test_settings_confine_writes_and_never_reach_local_services(tmp_path):
    workspace, home = tmp_path / "work", tmp_path / "home"
    worker = settings_for(workspace=workspace, home=home, allowed_domains=["*"])
    assert "Bash" in worker["permissions"]["allow"]
    assert f"Edit(//{workspace.as_posix().lstrip('/')}/**)" in worker["permissions"]["allow"]
    assert "WebFetch(domain:*)" in worker["permissions"]["allow"]
    assert worker["permissions"]["defaultMode"] == "dontAsk"
    assert f"Read(//{(home / '.credentials.json').as_posix().lstrip('/')})" in worker["permissions"]["deny"]
    sandbox = worker["sandbox"]
    assert sandbox["enabled"] and sandbox["failIfUnavailable"] and not sandbox["allowUnsandboxedCommands"]
    assert {"localhost", "127.0.0.1", "[::1]"} <= set(sandbox["network"]["deniedDomains"])
    named = settings_for(workspace=workspace, home=home, allowed_domains=["arxiv.org"])
    assert named["sandbox"]["network"]["allowedDomains"] == ["arxiv.org"]
    assert "WebFetch(domain:*)" not in named["permissions"]["allow"]


def test_a_long_command_output_is_saved_to_a_file_sooner_than_by_default(tmp_path):
    # Claude Code gives the path and a preview once the output passes this many characters
    # (30,000 when nothing is set; it accepts 4,000 to 128,000).
    worker = settings_for(workspace=tmp_path / "work", home=tmp_path / "home", allowed_domains=["*"])
    assert worker["bashOutputMaxChars"] == 20000


@pytest.mark.parametrize("release,interop,missing,expected", [
    ("4.4.0-19041-Microsoft", False, (), "WSL 2"),
    ("6.18.33.2-microsoft-standard-WSL2", True, (), "interop"),
    ("6.18.33.2-microsoft-standard-WSL2", False, ("socat",), "Install socat"),
    ("6.12.0-generic", False, ("bwrap", "socat"), "Install bwrap and socat"),
])
def test_claude_needs_a_full_sandbox(monkeypatch, release, interop, missing, expected):
    from formal_geyser.coordination import native_permissions
    from formal_geyser.coordination.runtime import claude

    monkeypatch.setattr(claude.platform, "release", lambda: release)
    monkeypatch.setattr(native_permissions, "wsl_interop", lambda: interop)
    monkeypatch.setattr(claude.shutil, "which", lambda name: None if name in missing else "/usr/bin/" + name)
    assert expected in claude.claude_unavailable(ClaudeConfig(home="/claude-home"))


def test_settings_keep_the_protected_paths_from_every_read(tmp_path):
    runtime, sign_in = tmp_path / "runtime", tmp_path / "codex" / "auth.json"
    runtime.mkdir()
    sign_in.parent.mkdir()
    sign_in.write_text("{}")
    worker = settings_for(workspace=tmp_path / "work", home=tmp_path / "home", allowed_domains=["*"],
                          protected=[str(runtime), str(sign_in)])
    assert set(worker["sandbox"]["filesystem"]["denyRead"]) == {
        str(tmp_path / "home" / ".credentials.json"), str(runtime), str(sign_in)}
    assert f"Read(//{runtime.as_posix().lstrip('/')}/**)" in worker["permissions"]["deny"]
    assert f"Read(//{sign_in.as_posix().lstrip('/')})" in worker["permissions"]["deny"]


def test_an_api_key_profile_has_claude_code_read_its_key_file_which_commands_cannot(tmp_path):
    key = tmp_path / "claude home" / "api-keys" / "console"
    key.parent.mkdir(parents=True)
    worker = settings_for(workspace=tmp_path / "work", home=tmp_path / "home", allowed_domains=["*"], api_key=key)
    # Claude Code runs the helper itself, through the shell: the path is quoted.
    assert worker["apiKeyHelper"] == "cat " + shlex.quote(str(key)) and "'" in worker["apiKeyHelper"]
    assert str(key.parent) in worker["sandbox"]["filesystem"]["denyRead"]
    assert f"Read(//{key.parent.as_posix().lstrip('/')}/**)" in worker["permissions"]["deny"]
    assert "apiKeyHelper" not in settings_for(workspace=tmp_path / "work", home=tmp_path / "home", allowed_domains=["*"])


def test_a_results_cost_is_the_larger_of_its_total_and_its_models_costs():
    from types import SimpleNamespace

    def result(total, models=None):
        return SimpleNamespace(total_cost_usd=total, model_usage=models)
    assert claude_bridge.cost_reading(result(0.5, {"a": {"costUSD": 0.25}, "b": {"costUSD": 0.5}})) == 0.75
    assert claude_bridge.cost_reading(result(1.0, {"a": {"costUSD": 0.25}})) == 1.0
    assert claude_bridge.cost_reading(result(None, {"a": {"inputTokens": 3}})) is None
    assert claude_bridge.cost_reading(result(float("nan"), {"a": {"costUSD": True}})) is None


class FakePeer:
    def __init__(self, reply=None):
        self.notifications: list[tuple[str, dict]] = []
        self.calls: list[dict] = []
        self.reply = reply or {"contentItems": [{"type": "inputText", "text": '{"ok":true}'}], "success": True}

    async def notify(self, method, params):
        self.notifications.append((method, params))

    async def request(self, method, params):
        assert method == "item/tool/call"
        self.calls.append(params)
        return self.reply

    def methods(self):
        return [method for method, _ in self.notifications]


async def _bridge(tmp_path, monkeypatch, scenario="complete", account=None, **params):
    fake.select(scenario, account)
    home = tmp_path / "claude-home"
    home.mkdir(exist_ok=True)
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(home))
    bridge = Bridge(fake)
    bridge.peer = FakePeer()
    assert bridge.handle is not None
    opened = await bridge.handle("thread/start", {
        "cwd": str(tmp_path / "work"), "instructions": "Work carefully.", "tools": dynamic_tools(),
        "allowedDomains": ["*"], "cliVersion": "2.1.323", **params})
    return bridge, home, opened


async def _turn(bridge, text="Do the task."):
    started = await bridge.handle("turn/start", {"threadId": bridge.session["id"],
                                                 "input": [{"type": "text", "text": text}]})
    await asyncio.wait_for(bridge.turn.task, 10)
    return started


async def test_a_turn_relays_tools_usage_and_compaction_in_the_harness_vocabulary(tmp_path, monkeypatch):
    (tmp_path / "work").mkdir()
    bridge, home, opened = await _bridge(tmp_path, monkeypatch)
    session_id = opened["thread"]["id"]
    client = fake.STATE["clients"][-1]
    options = client.options
    assert options.session_id == session_id and options.permission_mode == "dontAsk"
    assert options.setting_sources == [] and options.strict_mcp_config and options.verbatim_prompts
    assert options.env["CLAUDE_CODE_DISABLE_FAST_MODE"] == "1"
    assert options.env["CLAUDE_CODE_DISABLE_BACKGROUND_TASKS"] == "1"
    # Every Bash command's shell runs `exec 0</dev/null` first (test_claude_bash_stdin).
    assert options.env["CLAUDE_ENV_FILE"] == str(claude_bridge.BASH_ENV_FILE)
    assert set(options.mcp_servers["taskhub"]["instance"]) == {"taskhub_actions", "taskhub_call"}
    started = await _turn(bridge)
    turn_id = started["turn"]["id"]
    assert client.prompts[-1]["uuid"] == turn_id and client.prompts[-1]["message"]["content"] == "Do the task."
    call = bridge.peer.calls[0]
    assert call["turnId"] == turn_id and call["tool"] == "taskhub_actions" and call["callId"].startswith("toolu_")
    methods = bridge.peer.methods()
    assert methods[0] == "turn/started" and methods[-1] == "turn/completed"
    assert "thread/compacted" in methods
    actions = [params["item"] for method, params in bridge.peer.notifications
               if method in {"item/started", "item/completed"} and params["item"]["type"] == "commandExecution"]
    assert [item["status"] for item in actions] == ["inProgress", "completed"]
    usage = [params["tokenUsage"] for method, params in bridge.peer.notifications
             if method == "thread/tokenUsage/updated"]
    totals = [sample["total"]["totalTokens"] for sample in usage]
    # The result's total (380) exceeds the per-message sum (370), so it is the final sample.
    assert totals == [160, 370, 380]
    # Each sample's last is the latest request's own counts, as in Codex: its input is the
    # context, which the aggressive rotation and the context metrics read.
    assert [sample["last"]["inputTokens"] for sample in usage] == [150, 180, 180]
    terminal = bridge.peer.notifications[-1][1]["turn"]
    assert terminal == {"id": turn_id, "status": "completed", "error": None}
    record = read_session(home, session_id)
    assert record["usage"]["totalTokens"] == 380
    assert record["turns"][-1]["id"] == turn_id and record["turns"][-1]["status"] == "completed"
    assert [tool["name"] for tool in record["tools"]] == ["taskhub_actions", "taskhub_call"]
    await bridge.close()
    assert client.disconnected


async def test_no_prompt_is_sent_without_a_subscription_sign_in(tmp_path, monkeypatch):
    with pytest.raises(BridgeError) as missing:
        await _bridge(tmp_path, monkeypatch, account={})
    assert missing.value.code == "claudeSignInRequired"
    with pytest.raises(BridgeError) as keyed:
        await _bridge(tmp_path, monkeypatch, account={"subscriptionType": "max", "apiKeySource": "ANTHROPIC_API_KEY"})
    assert keyed.value.code == "claudeSubscriptionRequired"
    assert all(not client.prompts for client in fake.STATE["clients"])


async def test_a_usage_window_change_is_reported_and_the_turn_goes_on(tmp_path, monkeypatch):
    bridge, _, _ = await _bridge(tmp_path, monkeypatch, scenario="warning")
    await _turn(bridge)
    reports = [params for method, params in bridge.peer.notifications if method == "account/rateLimit"]
    assert [(report["status"], report["rateLimitType"], report["utilization"], report["resetsAt"])
            for report in reports] == [("allowed_warning", "five_hour", 0.8, 1790000000)]
    assert not [method for method, _ in bridge.peer.notifications if method == "error"]
    assert bridge.peer.notifications[-1][1]["turn"]["status"] == "completed"
    await bridge.close()


async def test_an_api_key_at_turn_start_or_paid_overage_stops_the_turn(tmp_path, monkeypatch):
    for scenario in ("api_key", "overage"):
        bridge, _, _ = await _bridge(tmp_path, monkeypatch, scenario=scenario)
        await _turn(bridge)
        errors = [params["error"]["code"] for method, params in bridge.peer.notifications if method == "error"]
        assert errors == ["claudeSubscriptionRequired" if scenario == "api_key" else "claudeUsageLimit"]
        assert fake.STATE["clients"][-1].interrupted.is_set()
        # The cause was reported once; the interrupted turn's own result adds no second error.
        assert bridge.peer.notifications[-1][1]["turn"] == {
            "id": bridge.peer.notifications[-1][1]["turn"]["id"], "status": "interrupted", "error": None}
        await bridge.close()


def _key(tmp_path) -> str:
    key = tmp_path / "claude-home" / "api-keys" / "console"
    key.parent.mkdir(parents=True, exist_ok=True)
    return str(key)


async def test_an_api_key_profile_bills_its_key_and_reports_what_each_activation_spent(tmp_path, monkeypatch):
    bridge, home, opened = await _bridge(tmp_path, monkeypatch, scenario="priced", account=fake.KEYED,
                                         apiKeyFile=_key(tmp_path))
    options = fake.STATE["clients"][-1].options
    assert options.env["CLAUDE_CODE_API_KEY_HELPER_TTL_MS"] == "60000"
    assert json.loads(options.settings)["apiKeyHelper"] == "cat " + shlex.quote(_key(tmp_path))
    await _turn(bridge)
    costs = [params["costUsd"] for method, params in bridge.peer.notifications if method == "account/cost"]
    # The session's first activation spent all the result reports: the larger of 0.75 and 0.5 + 0.25.
    assert costs == [0.75] and read_session(home, opened["thread"]["id"])["cost_usd"] == 0.75
    assert bridge.peer.notifications[-1][1]["turn"]["status"] == "completed"
    await bridge.close()
    # A later activation is charged the growth over the reading kept; a ledger that started afresh, all of it.
    for kept, expected in ((0.5, 0.25), (2.0, 0.75)):
        bridge, home, opened = await _bridge(tmp_path, monkeypatch, scenario="priced", account=fake.KEYED,
                                             apiKeyFile=_key(tmp_path))
        bridge.record["cost_usd"] = kept
        await _turn(bridge)
        assert [params["costUsd"] for method, params in bridge.peer.notifications if method == "account/cost"] == [expected]
        await bridge.close()
    # A subscription profile keeps the reading (so a conversation later moved onto a key is charged
    # from then on) but reports no spending; neither does a record without a kept reading.
    bridge, home, opened = await _bridge(tmp_path, monkeypatch, scenario="priced")
    await _turn(bridge)
    assert "account/cost" not in bridge.peer.methods() and bridge.record["cost_usd"] == 0.75
    await bridge.close()
    bridge, home, opened = await _bridge(tmp_path, monkeypatch, scenario="priced", account=fake.KEYED,
                                         apiKeyFile=_key(tmp_path))
    del bridge.record["cost_usd"]
    await _turn(bridge)
    assert "account/cost" not in bridge.peer.methods() and bridge.record["cost_usd"] == 0.75
    await bridge.close()


async def test_an_api_key_profile_sends_nothing_without_its_key(tmp_path, monkeypatch):
    # The subscription sign-in (or nothing) where the profile's key should be: no prompt is sent.
    for account in (None, {}):
        with pytest.raises(BridgeError) as unusable:
            await _bridge(tmp_path, monkeypatch, account=account, apiKeyFile=_key(tmp_path))
        assert unusable.value.code == "claudeApiKeyUnusable"
    with pytest.raises(BridgeError, match="absolute path"):
        await _bridge(tmp_path, monkeypatch, account=fake.KEYED, apiKeyFile="api-keys/console")
    # A key on a subscription profile is still refused.
    with pytest.raises(BridgeError) as keyed:
        await _bridge(tmp_path, monkeypatch, account={"subscriptionType": "max", **fake.KEYED})
    assert keyed.value.code == "claudeSubscriptionRequired"
    assert all(not client.prompts for client in fake.STATE["clients"])
    # A turn whose init reports another credential stops at once.
    bridge, _, _ = await _bridge(tmp_path, monkeypatch, scenario="priced", account=fake.KEYED, apiKeyFile=_key(tmp_path))
    fake.STATE["account"] = {"apiKeySource": "ANTHROPIC_API_KEY"}
    await _turn(bridge)
    assert [params["error"].get("code") for method, params in bridge.peer.notifications
            if method == "error"] == ["claudeApiKeyUnusable"]
    assert fake.STATE["clients"][-1].interrupted.is_set()
    await bridge.close()


async def test_on_an_api_key_profile_no_credit_sets_it_aside_and_a_rate_limit_ends_only_the_turn(tmp_path, monkeypatch):
    for scenario, expected in (("credit", ["claudeApiKeyUnusable"]), ("throttled", [None])):
        bridge, _, _ = await _bridge(tmp_path, monkeypatch, scenario=scenario, account=fake.KEYED,
                                     apiKeyFile=_key(tmp_path))
        await _turn(bridge)
        errors = [params["error"] for method, params in bridge.peer.notifications if method == "error"]
        assert [error.get("code") for error in errors] == expected
        # A rejected rate-limit event on a key interrupts nothing: Claude Code reports the failure.
        assert not fake.STATE["clients"][-1].interrupted.is_set()
        assert bridge.peer.notifications[-1][1]["turn"]["status"] == "failed"
        await bridge.close()
    # The same errors on a subscription profile hold Claude.
    bridge, _, _ = await _bridge(tmp_path, monkeypatch, scenario="credit")
    await _turn(bridge)
    assert [params["error"].get("code") for method, params in bridge.peer.notifications
            if method == "error"] == ["claudeUsageLimit"]
    await bridge.close()


def _openai(tmp_path) -> dict:
    """The bridge's `openai` parameters for a profile whose key file holds a key."""
    key = tmp_path / "claude-home" / "openai-keys" / "pro"
    key.parent.mkdir(parents=True, exist_ok=True)
    key.write_text("sk-test-key\n", encoding="ascii")
    return {"keyFile": str(key), "model": "gpt-test", "smallModel": None, "baseUrl": "https://api.openai.test/v1",
            "efforts": {}, "models": {"gpt-test": {"context_tokens": 400_000, "max_output_tokens": None,
                                                   "input_usd": 2.0, "cached_input_usd": 0.5, "output_usd": 10.0}}}


def _openai_answers(monkeypatch, *answers) -> list[dict]:
    """OpenAI, played for every gateway the bridge starts: the requests it gets, answered in turn."""
    import httpx

    from formal_geyser.coordination.runtime import openai_gateway

    requests: list[dict] = []

    async def handler(request):
        requests.append(json.loads(request.content))
        return answers[len(requests) - 1]

    class Played(openai_gateway.OpenAIGateway):
        def __init__(self, settings, **_):
            super().__init__(settings, transport=httpx.MockTransport(handler))
    monkeypatch.setattr(openai_gateway, "OpenAIGateway", Played)
    return requests


GPT_USAGE = {"input_tokens": 1000, "input_tokens_details": {"cached_tokens": 600}, "output_tokens": 50}


async def test_an_openai_profile_runs_claude_code_on_openai_through_a_gateway_of_its_own(tmp_path, monkeypatch):
    import httpx

    answer = {"status": "completed", "usage": GPT_USAGE, "output": [
        {"type": "reasoning", "id": "rs_1", "summary": [], "encrypted_content": "opaque"},
        {"type": "message", "id": "msg_1", "role": "assistant", "content": [{"type": "output_text", "text": "Done on GPT."}]}]}
    requests = _openai_answers(monkeypatch, httpx.Response(200, json=answer))
    bridge, home, opened = await _bridge(tmp_path, monkeypatch, scenario="gateway", account=fake.KEYED,
                                         openai=_openai(tmp_path), model="claude-opus-5-5", effort="high")
    assert opened["model"] == "gpt-test"
    options = fake.STATE["clients"][-1].options
    assert options.model == "gpt-test" and options.env["CLAUDE_CODE_MAX_CONTEXT_TOKENS"] == "400000"
    assert options.env["ANTHROPIC_BASE_URL"].startswith("http://127.0.0.1:")
    settings = json.loads(options.settings)
    token = Path(shlex.split(settings["apiKeyHelper"])[1])
    # Claude Code reads the session's token; no sandboxed command can, nor the OpenAI key.
    assert token.read_text().strip() == bridge.gateway.token and token.parent.name.startswith("tbg-")
    assert str(token.parent) in settings["sandbox"]["filesystem"]["denyRead"]
    if sys.platform != "win32":
        assert token.parent.stat().st_mode & 0o777 == 0o700
    await _turn(bridge, "Say done.")
    assert fake.STATE["gateway"].status_code == 200
    assert requests[0]["model"] == "gpt-test" and requests[0]["reasoning"] == {"effort": "high"}
    assert requests[0]["input"][-1] == {"role": "user", "content": [{"type": "input_text", "text": "Say done."}]}
    texts = [params["item"]["text"] for method, params in bridge.peer.notifications
             if method == "item/completed" and params["item"]["type"] == "agentMessage"]
    assert texts == ["Done on GPT."]
    # What OpenAI's response cost at the configured prices, not Claude Code's guess (0.0013).
    costs = [params["costUsd"] for method, params in bridge.peer.notifications if method == "account/cost"]
    assert costs == [pytest.approx((400 * 2.0 + 600 * 0.5 + 50 * 10.0) / 1e6)]
    assert (home / "task-based" / "sessions" / (opened["thread"]["id"] + ".openai.jsonl")).is_file()
    await bridge.close()
    assert not token.parent.exists()


async def test_an_openai_key_out_of_credit_sets_its_profile_aside_in_openais_words(tmp_path, monkeypatch):
    import httpx

    quota = {"error": {"message": "You exceeded your current quota", "type": "insufficient_quota",
                       "code": "insufficient_quota"}}
    _openai_answers(monkeypatch, httpx.Response(429, json=quota))
    bridge, _, _ = await _bridge(tmp_path, monkeypatch, scenario="gateway", account=fake.KEYED, openai=_openai(tmp_path))
    await _turn(bridge)
    errors = [params["error"] for method, params in bridge.peer.notifications if method == "error"]
    assert [error.get("code") for error in errors] == ["claudeApiKeyUnusable"]
    assert errors[0]["message"].startswith("OpenAI: ") and "exceeded your current quota" in errors[0]["message"]
    await bridge.close()
    # Claude Code without the gateway's token: nothing is sent; nor with a Console key besides.
    with pytest.raises(BridgeError) as unusable:
        await _bridge(tmp_path, monkeypatch, account={}, openai=_openai(tmp_path))
    assert unusable.value.code == "claudeApiKeyUnusable" and "OpenAI gateway" in str(unusable.value)
    with pytest.raises(BridgeError, match="not both"):
        await _bridge(tmp_path, monkeypatch, account=fake.KEYED, openai=_openai(tmp_path), apiKeyFile=_key(tmp_path))


def test_the_harness_gives_an_openai_profile_the_gateway_and_others_none(tmp_path):
    from formal_geyser.coordination.models import OpenAIGatewayConfig, OpenAIModelConfig

    config = ClaudeConfig(home=str(tmp_path), profiles=["main", "pro"], openai_profiles=["pro"],
                          openai=OpenAIGatewayConfig(model="gpt-test", models={
                              "gpt-test": OpenAIModelConfig(context_tokens=400_000, input_usd=2.0)}))
    harness = ClaudeHarness(config)
    assert harness._openai_params() is None
    harness.claude_provider, harness.claude_api_key = "openai", str(tmp_path / "openai-keys" / "pro")
    params = harness._openai_params()
    assert params is not None and params["keyFile"] == harness.claude_api_key and params["model"] == "gpt-test"
    assert params["models"]["gpt-test"]["context_tokens"] == 400_000 and params["baseUrl"] == "https://api.openai.com/v1"
    harness.claude_api_key = None
    with pytest.raises(ValueError, match="key file"):
        harness._openai_params()


async def test_the_hook_confines_writes_and_refuses_unsandboxed_commands(tmp_path, monkeypatch):
    work = tmp_path / "work"
    work.mkdir()
    bridge, _, _ = await _bridge(tmp_path, monkeypatch)
    client = fake.STATE["clients"][-1]
    allowed = await client.pre_tool_use("Write", {"file_path": str(work / "Main.lean")})
    outside = await client.pre_tool_use("Edit", {"file_path": str(tmp_path / "library" / "A.lean")})
    escape = await client.pre_tool_use("Write", {"file_path": str(work / ".." / "state.sqlite3")})
    unsandboxed = await client.pre_tool_use("Bash", {"command": "ls", "dangerouslyDisableSandbox": True})
    subagent = await client.pre_tool_use("Agent", {"prompt": "help"})
    assert allowed == {}
    for decision in (outside, escape, unsandboxed, subagent):
        assert decision["hookSpecificOutput"]["permissionDecision"] == "deny"
    await bridge.close()


async def test_claude_is_shown_a_lenient_taskhub_call_and_the_runner_gets_the_exact_shape(tmp_path, monkeypatch):
    bridge, home, opened = await _bridge(tmp_path, monkeypatch)
    client = fake.STATE["clients"][-1]
    shown = {name: tool.input_schema for name, tool in client.options.mcp_servers["taskhub"]["instance"].items()}
    exact = {tool["name"]: tool["inputSchema"] for tool in dynamic_tools()}
    assert shown["taskhub_actions"] == exact["taskhub_actions"]
    lenient = shown["taskhub_call"]
    assert lenient["required"] == ["operation"] and lenient["additionalProperties"] is True
    assert lenient["properties"]["arguments"]["type"] == ["object", "string"]
    assert lenient["properties"]["operation"] == exact["taskhub_call"]["properties"]["operation"]
    # The session record, which the runner's catalog check compares with its own tools, keeps the
    # exact definitions: no stored catalog changes, and the gateway's own schema is untouched.
    assert read_session(home, opened["thread"]["id"])["tools"] == dynamic_tools()
    assert exact["taskhub_call"]["required"] == ["operation", "arguments"]
    assert exact["taskhub_call"]["additionalProperties"] is False

    bridge.turn = claude_bridge.Turn("turn-1", {})
    calls = bridge.peer.calls
    text = {"recipient_id": "Worker 1", "text": "Hello"}
    # Claude may write the operation's fields beside operation, or arguments as JSON text.
    for written in ({"operation": "talk_send", **text}, {"operation": "talk_send", "arguments": json.dumps(text)},
                    {"operation": "talk_send", "arguments": {"text": "Hello"}, "recipient_id": "Worker 1"},
                    {"operation": "talk_send", "arguments": text}):
        reply = await client.call_tool("taskhub_call", written)
        assert reply["is_error"] is False
        assert calls[-1]["arguments"] == {"operation": "talk_send", "arguments": text}
        assert calls[-1]["callId"].startswith("toolu_")  # Still the call Claude Code made.
    await client.call_tool("taskhub_call", {"operation": "sync"})
    assert calls[-1]["arguments"] == {"operation": "sync", "arguments": {}}
    sent = len(calls)
    for written, detail in (({"operation": "talk_send", "arguments": "[1, 2]"}, "not as text"),
                            ({"operation": "talk_send", "arguments": "{not json"}, "not as text"),
                            ({"operation": "talk_send", "arguments": {"text": "Hello"}, "text": "Other"},
                             "give each field once, inside arguments: text")):
        reply = await client.call_tool("taskhub_call", written)
        body = json.loads(reply["content"][0]["text"])
        assert reply["is_error"] is True and body["code"] == "INVALID_ARGUMENTS" and detail in body["error"]
    assert len(calls) == sent
    await bridge.close()


async def test_resume_reopens_the_recorded_session_and_a_fork_is_refused(tmp_path, monkeypatch):
    bridge, home, opened = await _bridge(tmp_path, monkeypatch)
    source = opened["thread"]["id"]
    await _turn(bridge)
    first = read_session(home, source)["turns"][0]["id"]
    await bridge.close()
    # Claude Code saves a session's transcript once a turn has run.
    transcript = home / "projects" / claude_bridge.PROJECT_DIR_NAME / (source + ".jsonl")
    transcript.parent.mkdir(parents=True)
    lines = [{"uuid": first, "type": "user", "parentUuid": None, "message": {"content": "Do the task."}},
             {"uuid": "end-1", "type": "assistant", "parentUuid": first}]
    transcript.write_text("".join(json.dumps(line) + "\n" for line in lines), encoding="utf-8")

    resumed = Bridge(fake)
    resumed.peer = FakePeer()
    reply = await resumed.handle("thread/resume", {"cwd": str(tmp_path / "work"), "threadId": source,
                                                   "instructions": "", "allowedDomains": []})
    options = fake.STATE["clients"][-1].options
    # The session itself is reopened, not a copy of it.
    assert reply["thread"]["id"] == source and options.resume == source
    assert not getattr(options, "fork_session", False)
    await resumed.close()

    # Sessions are never forked: the request is refused before Claude Code starts or a record is written.
    sessions = sorted((home / "task-based" / "sessions").iterdir())
    clients = len(fake.STATE["clients"])
    with pytest.raises(BridgeError, match="Unsupported request: thread/fork"):
        await Bridge(fake).handle("thread/fork", {"cwd": str(tmp_path / "helper"), "threadId": source,
                                                  "lastTurnId": first, "instructions": ""})
    assert len(fake.STATE["clients"]) == clients
    assert sorted((home / "task-based" / "sessions").iterdir()) == sessions
    with pytest.raises(BridgeError):
        await Bridge(fake).handle("thread/resume", {"cwd": str(tmp_path), "threadId": "not-a-uuid"})


async def _resumed_turn(tmp_path, home, session_id, restored):
    """Resume the session and run one "ledger" turn whose cost ledger held `restored` before it."""
    fake.select("ledger")
    fake.STATE["restored"] = restored
    bridge = Bridge(fake)
    bridge.peer = FakePeer()
    await bridge.handle("thread/resume", {"cwd": str(tmp_path / "work"), "threadId": session_id,
                                          "instructions": "", "allowedDomains": []})
    await _turn(bridge)
    await bridge.close()
    totals = [params["tokenUsage"]["total"]["totalTokens"] for method, params in bridge.peer.notifications
              if method == "thread/tokenUsage/updated"]
    return totals, read_session(home, session_id)


async def _session_of_one_turn(tmp_path, monkeypatch):
    """A session whose one turn ran (380 tokens, the cost ledger's reading too) and was saved."""
    bridge, home, opened = await _bridge(tmp_path, monkeypatch)
    session_id = opened["thread"]["id"]
    await _turn(bridge)
    await bridge.close()
    transcript = home / "projects" / claude_bridge.PROJECT_DIR_NAME / (session_id + ".jsonl")
    transcript.parent.mkdir(parents=True)
    transcript.write_text(json.dumps({"uuid": "u-1", "type": "user", "parentUuid": None}) + "\n", encoding="utf-8")
    record = read_session(home, session_id)
    assert record["usage"]["totalTokens"] == record["ledger"]["totalTokens"] == 380
    return home, session_id


# What the first turn's ledger held, in Claude Code's spelling: restored on resume, it is 380 tokens.
FIRST_LEDGER = fake._usage(220, 50, 110)


@pytest.mark.parametrize("restored,charged", [
    # Claude Code restored the session's ledger: only its growth (the request and 5 unseen output tokens).
    (FIRST_LEDGER, 165),
    # The ledger started afresh: the whole reading is this turn's.
    ({}, 165),
])
async def test_a_resumed_turn_is_charged_its_own_tokens_not_the_restored_ledger(
        tmp_path, monkeypatch, restored, charged):
    home, session_id = await _session_of_one_turn(tmp_path, monkeypatch)
    totals, record = await _resumed_turn(tmp_path, home, session_id, restored)
    # The request (160) is reported as it is made; the result adds what no message showed.
    assert totals == [540, 380 + charged]
    assert record["usage"]["totalTokens"] == 380 + charged
    assert record["ledger"]["totalTokens"] == (545 if restored else 165) and "ledger_pending" not in record


async def test_a_record_without_a_kept_reading_charges_only_the_turns_messages(tmp_path, monkeypatch):
    home, session_id = await _session_of_one_turn(tmp_path, monkeypatch)
    record = read_session(home, session_id)
    del record["ledger"]  # A record without a kept reading.
    claude_bridge.write_session(home, record)
    totals, record = await _resumed_turn(tmp_path, home, session_id, FIRST_LEDGER)
    # The reading (545) cannot be split, so only the request counts; the reading is kept for the next turn.
    assert totals == [540] and record["usage"]["totalTokens"] == 540
    assert record["ledger"]["totalTokens"] == 545


async def test_a_turn_ended_without_counts_keeps_the_reading_and_the_next_result_covers_it(tmp_path, monkeypatch):
    home, session_id = await _session_of_one_turn(tmp_path, monkeypatch)
    totals, record = await _resumed_turn(tmp_path, home, session_id, None)
    assert totals == [540] and record["usage"]["totalTokens"] == 540
    assert record["ledger"]["totalTokens"] == 380 and record["ledger_pending"]["totalTokens"] == 160
    # Claude Code saved the counted turn too, and restores both: the next turn is charged its own 165.
    totals, record = await _resumed_turn(tmp_path, home, session_id, fake._usage(320, 60, 160))
    assert totals == [700, 705] and record["usage"]["totalTokens"] == 705
    assert record["ledger"]["totalTokens"] == 705 and "ledger_pending" not in record


def test_ledger_growth_falls_back_to_the_last_reading_and_then_to_a_fresh_ledger():
    reading = usage_totals(fake._usage(300, 20, 100))  # 420 tokens
    baseline = usage_totals(fake._usage(200, 10, 50))  # 260
    pending = usage_totals(fake._usage(150, 15))  # More output than the reading's growth: not restored
    # Restored with the pending tokens: their growth past both.
    assert claude_bridge.ledger_growth(reading, baseline, usage_totals(fake._usage(50, 5)))["totalTokens"] == 105
    # Restored as saved at the last result: the growth past it.
    assert claude_bridge.ledger_growth(reading, baseline, pending)["totalTokens"] == 160
    # Below the last reading: a fresh ledger, all of it this activation's.
    assert claude_bridge.ledger_growth(baseline, reading)["totalTokens"] == 260
    assert claude_bridge.ledger_growth(reading, None) is None


def _harness(tmp_path, scenario, account=None):
    launcher = tmp_path / "launch_bridge.py"
    launcher.write_text(LAUNCHER.format(tests=str(Path(__file__).parent)), encoding="utf-8")
    config = ClaudeConfig(home=str(tmp_path / "claude-home"), stop_grace_seconds=5)
    command = [sys.executable, "-u", str(launcher), scenario, "-" if account is None else json.dumps(account)]
    return ClaudeHarness(config, command=command)


async def test_harness_runs_a_turn_through_the_bridge_and_closes_quietly(tmp_path):
    harness = _harness(tmp_path, "complete")
    session = await harness.open(workspace=tmp_path / "work", thread_id=None,
                                 tools=dynamic_tools(), instructions="Work carefully.")
    started, calls, samples = [], [], []

    async def on_tool(name, arguments, call_id):
        calls.append((name, arguments, call_id))
        return {"actions": []}

    async def on_usage(sample):
        samples.append(sample)

    async def on_started(turn_id):
        started.append(turn_id)

    outcome = await harness.run_turn("Do the task.", on_tool=on_tool, on_usage=on_usage, on_started=on_started)
    assert outcome.status == "completed" and outcome.terminal_observed and outcome.error is None
    assert outcome.process_quiet and harness.process_quiet
    assert started == [outcome.turn_id] and calls[0][0] == "taskhub_actions"
    # The conversation's total, and the last request's own counts (the second message's 210).
    assert samples[-1]["totalTokens"] == 380 and samples[-1]["lastTokenUsage"]["totalTokens"] == 210
    assert "Checked:" in outcome.visible_output
    catalog = await ClaudeHarness(harness.config).stored_tool_catalog(session.thread_id, workspace=tmp_path)
    assert [tool["name"] for tool in catalog] == ["taskhub_actions", "taskhub_call"]


async def test_harness_drains_on_a_runtime_directive(tmp_path):
    harness = _harness(tmp_path, "drain")
    diagnostics = []

    async def diagnostic(record):
        diagnostics.append(record)
    harness.set_diagnostic_handler(diagnostic)
    await harness.open(workspace=tmp_path / "work", thread_id=None, tools=dynamic_tools(), instructions="")

    async def on_tool(name, arguments, call_id):
        return {"waiting": True, "runtime_directive": "drain_for_wait"}

    async def ignore(*_):
        return None

    outcome = await harness.run_turn("Wait.", on_tool=on_tool, on_usage=ignore, on_started=ignore)
    assert outcome.status == "interrupted" and outcome.directive == "drain_for_wait"
    # Claude Code ends the interrupted turn with error_during_execution: a drain, not an error.
    assert outcome.error is None and diagnostics == []
    assert outcome.process_quiet


async def test_harness_holds_claude_dispatch_when_the_subscription_is_missing(tmp_path):
    harness = _harness(tmp_path, "complete", account={})
    records = []

    async def control(record):
        records.append(record)
    harness.set_control_handler(control)
    with pytest.raises(RpcRemoteError):
        await harness.open(workspace=tmp_path / "work", thread_id=None, tools=dynamic_tools(), instructions="")
    assert [record["code"] for record in records] == ["claudeSignInRequired"]
    assert harness.process_quiet


async def test_harness_runs_an_api_key_profiles_turn_and_reports_its_spending(tmp_path):
    harness = _harness(tmp_path, "priced", account=fake.KEYED)
    harness.claude_api_key = _key(tmp_path)
    spent = []

    async def on_cost(info):
        spent.append(info["costUsd"])
    harness.set_cost_handler(on_cost)
    await harness.open(workspace=tmp_path / "work", thread_id=None, tools=dynamic_tools(), instructions="")

    async def ignore(*_):
        return None

    outcome = await harness.run_turn("Do the task.", on_tool=ignore, on_usage=ignore, on_started=ignore)
    assert outcome.status == "completed" and spent == [0.75]


async def test_harness_sets_an_api_key_profile_aside_when_its_key_is_missing(tmp_path):
    harness = _harness(tmp_path, "complete")  # The subscription's account, where the key should be.
    harness.claude_api_key = _key(tmp_path)
    records = []

    async def control(record):
        records.append(record)
    harness.set_control_handler(control)
    with pytest.raises(RpcRemoteError):
        await harness.open(workspace=tmp_path / "work", thread_id=None, tools=dynamic_tools(), instructions="")
    assert [record["code"] for record in records] == ["claudeApiKeyUnusable"]
    assert harness.process_quiet


async def test_harness_refuses_an_unaudited_sdk(tmp_path):
    harness = _harness(tmp_path, "complete")
    harness.config = harness.config.model_copy(update={"sdk_version": "0.0.1"})
    with pytest.raises(Exception, match="does not match the audited 0.0.1"):
        await harness.open(workspace=tmp_path / "work", thread_id=None, tools=dynamic_tools(), instructions="")
    assert harness.process_quiet


def test_steering_is_not_offered():
    assert not callable(getattr(ClaudeHarness(ClaudeConfig(home="/tmp/claude")), "steer", None))


DECISION_SCHEMA = {"type": "object", "additionalProperties": False, "required": ["worker"],
                   "properties": {"worker": {"type": ["string", "null"], "enum": ["Worker 3", "Worker 17", None]}}}


async def test_a_read_only_claude_session_is_a_decision_and_nothing_else_has_a_schema(tmp_path):
    # A decision is read-only, new, without tools, and has its answer's schema before it opens;
    # a worker's session is none of these. Nothing starts for any other combination.
    schema = DECISION_SCHEMA
    for options, chosen, expected in (
            ({"read_only": True, "thread_id": None, "tools": []}, None, "is a decision"),
            ({"read_only": True, "thread_id": "5b6b2cb3-64d6-4b0c-8d0b-3f8f2d8d6f11", "tools": []}, schema, "is a decision"),
            ({"read_only": True, "thread_id": None, "tools": dynamic_tools()}, schema, "is a decision"),
            ({"thread_id": None, "tools": dynamic_tools()}, schema, "Only a decision's")):
        harness = ClaudeHarness(ClaudeConfig(home=str(tmp_path / "claude")))
        if chosen is not None:
            harness.set_turn_options(output_schema=chosen)
        with pytest.raises(RuntimeError, match=expected):
            await harness.open(workspace=tmp_path / "work", instructions="", **options)
        assert harness.host is None


def test_a_decisions_settings_allow_its_answer_and_nothing_else(tmp_path):
    decision = settings_for(workspace=tmp_path / "work", home=tmp_path / "home", allowed_domains=["*"], decision=True)
    assert decision["permissions"]["allow"] == [claude_bridge.ANSWER_TOOL]
    assert decision["permissions"]["defaultMode"] == "dontAsk" and decision["sandbox"]["enabled"]
    assert f"Read(//{(tmp_path / 'home' / '.credentials.json').as_posix().lstrip('/')})" in decision["permissions"]["deny"]


async def test_the_bridge_starts_a_decision_without_tools_and_with_its_schema(tmp_path, monkeypatch):
    (tmp_path / "work").mkdir()
    bridge, home, opened = await _bridge(tmp_path, monkeypatch, scenario="decision", tools=[], decision=True,
                                         outputSchema=DECISION_SCHEMA, instructions="Decide.", model="claude-haiku-5-5")
    options = fake.STATE["clients"][-1].options
    # No built-in tool, no TaskHub tool, only the answer allowed; the instructions are the whole
    # system prompt, not an addition to Claude Code's own.
    assert (options.tools, options.allowed_tools, options.mcp_servers) == ([], [claude_bridge.ANSWER_TOOL], {})
    assert options.system_prompt == "Decide."
    assert options.output_format == {"type": "json_schema", "schema": DECISION_SCHEMA}
    assert json.loads(options.settings)["permissions"]["allow"] == [claude_bridge.ANSWER_TOOL]
    assert read_session(home, opened["thread"]["id"])["tools"] == []
    await _turn(bridge, "Who takes the task?")
    messages = [params["item"] for method, params in bridge.peer.notifications
                if method == "item/completed" and params["item"].get("type") == "agentMessage"]
    # What the model wrote beside its answer stays visible; the answer is the turn's final message.
    assert [message.get("phase") for message in messages] == [None, "finalAnswer"]
    assert json.loads(messages[-1]["text"]) == {"worker": "Worker 17"}
    methods = bridge.peer.methods()
    assert methods.index("turn/completed") > max(index for index, method in enumerate(methods)
                                                 if method == "item/completed")
    # The scenario asked for Bash too: the hook refused it, and let the answer through.
    assert fake.STATE["decision_hooks"]["Bash"]["hookSpecificOutput"]["permissionDecision"] == "deny"
    assert fake.STATE["decision_hooks"][claude_bridge.ANSWER_TOOL] == {}


@pytest.mark.parametrize("params,expected", [
    ({"decision": True, "tools": []}, "A decision is a new session"),  # No schema.
    ({"decision": True, "outputSchema": DECISION_SCHEMA}, "A decision is a new session"),  # With TaskHub's tools.
    ({"outputSchema": DECISION_SCHEMA}, "Only a decision's session"),
])
async def test_the_bridge_refuses_a_schema_or_tools_where_they_do_not_belong(tmp_path, monkeypatch, params, expected):
    with pytest.raises(BridgeError, match=expected):
        await _bridge(tmp_path, monkeypatch, **params)


async def test_a_decision_through_the_harness_ends_with_the_answer_alone(tmp_path):
    harness = _harness(tmp_path, "decision")
    harness.config = harness.config.model_copy(update={"model": "claude-haiku-5-5", "effort": "medium"})
    harness.set_turn_options(output_schema=DECISION_SCHEMA)
    session = await harness.open(workspace=tmp_path / "decision-workspace", thread_id=None, tools=[],
                                 instructions="Decide.", read_only=True)
    samples = []

    async def on_tool(name, arguments, call_id):
        raise AssertionError("A decision has no TaskHub tool")

    async def on_usage(sample):
        samples.append(sample)

    async def ignore(*_):
        return None
    harness.set_turn_options(output_schema=DECISION_SCHEMA, client_input_id="input-1")
    outcome = await harness.run_turn("Who takes the task?", on_tool=on_tool, on_usage=on_usage, on_started=ignore)
    assert outcome.status == "completed" and outcome.process_quiet and harness.process_quiet
    # The answer alone is the final output, whatever else the model wrote.
    assert json.loads(outcome.final_output) == {"worker": "Worker 17"}
    assert "Worker 17 did this before." in outcome.visible_output
    assert samples[-1]["totalTokens"] == 45
    assert read_session(Path(harness.config.home), session.thread_id)["tools"] == []
