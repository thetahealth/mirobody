"""Who sets a prompt-cache breakpoint for which model, and that it is set once.

The agent carried a 440-line middleware that chose a caching strategy for
every kind of client. Only one of its branches did work nothing else does:
Claude and Gemini reached through OpenRouter. A direct Anthropic model is
cached by the middleware deepagents adds to every agent, and Claude on Vertex
by the client's own `model_kwargs`, which the old middleware overrode even
when the entry said `prompt_cache: false`.
"""

from __future__ import annotations

import pytest

pytest.importorskip("deepagents", reason="the agent layer needs the [agent] extra")

from langchain.agents.middleware.types import ModelRequest
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage, ToolMessage

from mirobody.agent import harness
from mirobody.agent.middleware import OpenRouterPromptCachingMiddleware
from mirobody.agent.models import clients

_OPENROUTER = "https://openrouter.ai/api/v1"


def _client(name: str, base_url: str, *, kind: str = "ChatOpenAI", module: str = "langchain_openai.chat_models.base"):
    return type(kind, (), {"__module__": module, "model_name": name, "openai_api_base": base_url})()


def _sent(model, messages, system=None) -> ModelRequest:
    request = ModelRequest(model=model, messages=list(messages), system_message=system, tools=[], model_settings={})
    seen = []
    OpenRouterPromptCachingMiddleware().wrap_model_call(request, seen.append)
    return seen[0]


_THREAD = [HumanMessage("LDL?"), AIMessage("", tool_calls=[{"name": "q", "args": {}, "id": "1"}]),
           ToolMessage("rows", tool_call_id="1")]


def test_claude_on_openrouter_gets_the_prefix_and_the_tail_with_a_lifetime():
    sent = _sent(_client("anthropic/claude-sonnet-5.5", _OPENROUTER), _THREAD, SystemMessage("You are a health agent."))
    breakpoint_ = {"type": "ephemeral", "ttl": "5m"}
    assert sent.system_message.content[-1]["cache_control"] == breakpoint_
    assert sent.messages[-1].content[-1]["cache_control"] == breakpoint_
    assert isinstance(sent.messages[0].content, str), "only the prefix and the tail are tagged"
    assert sent.model_settings == {}


def test_gemini_on_openrouter_gets_breakpoints_without_a_lifetime():
    sent = _sent(_client("google/gemini-3.8-flash", _OPENROUTER), _THREAD, SystemMessage("x"))
    assert sent.system_message.content[-1]["cache_control"] == {"type": "ephemeral"}


def test_without_a_system_message_the_first_question_is_the_prefix():
    sent = _sent(_client("anthropic/claude-sonnet-5.5", _OPENROUTER), [HumanMessage("LDL?"), AIMessage("3.1")])
    assert "cache_control" in sent.messages[0].content[-1] and "cache_control" in sent.messages[-1].content[-1]


def test_the_callers_messages_are_not_changed():
    system, thread = SystemMessage("x"), [HumanMessage("LDL?")]
    _sent(_client("anthropic/claude-sonnet-5.5", _OPENROUTER), thread, system)
    assert system.content == "x" and thread[0].content == "LDL?"


@pytest.mark.parametrize("model", [
    _client("openai/gpt-6.2-sol", _OPENROUTER),              # caches unasked
    _client("deepseek/deepseek-flash", _OPENROUTER),         # caches unasked
    _client("qwen/qwen4-max", _OPENROUTER),                  # no breakpoint to give
    _client("claude-sonnet-5-5", "https://gateway.example/v1"),  # not OpenRouter
    _client("claude-sonnet-5-5", "", kind="ChatAnthropic", module="langchain_anthropic.chat_models"),
    _client("claude-sonnet-5-5", "", kind="ChatAnthropicVertex", module="langchain_google_vertexai.model_garden"),
], ids=["gpt", "deepseek", "qwen", "gateway", "anthropic", "vertex"])
def test_every_other_route_is_left_alone(model):
    request = ModelRequest(model=model, messages=list(_THREAD), system_message=SystemMessage("x"), tools=[],
                           model_settings={})
    seen = []
    OpenRouterPromptCachingMiddleware().wrap_model_call(request, seen.append)
    assert seen[0] is request


def test_a_direct_anthropic_model_is_cached_by_the_upstream_middleware():
    """Built through the harness with no caching middleware of ours: the
    request still carries the cache control, and the system prompt its tag."""
    from deepagents.backends import StateBackend
    from langchain_anthropic import ChatAnthropic
    from langchain_core.outputs import ChatGeneration, ChatResult

    seen: dict = {}

    class _Records(ChatAnthropic):
        def _generate(self, messages, stop=None, run_manager=None, **kwargs):
            seen["cache_control"] = kwargs.get("cache_control")
            seen["system"] = str([m.content for m in messages if m.type == "system"])
            return ChatResult(generations=[ChatGeneration(message=AIMessage(content="ok"))])

    graph = harness.assemble(model=_Records(model="claude-sonnet-5-5", api_key="not-a-key"), tools=[],
                             system_prompt="You are a test.", backend=StateBackend(),
                             middleware=harness.standard_middleware())
    graph.invoke({"messages": [{"role": "user", "content": "hi"}]})
    assert seen["cache_control"] == {"type": "ephemeral", "ttl": "5m"}
    assert "cache_control" in seen["system"]


def test_claude_on_vertex_takes_its_breakpoint_from_the_entry_and_can_decline_it():
    entry = {"model": "claude-sonnet-5-5", "project": "p", "location": "global"}
    resolve = {"p": "p"}.get
    assert clients._vertex_anthropic_kwargs("a", entry, None, resolve)["model_kwargs"]["cache_control"] == {
        "type": "ephemeral", "ttl": "5m"}
    declined = clients._vertex_anthropic_kwargs("a", {**entry, "prompt_cache": False}, None, resolve)
    assert "cache_control" not in (declined.get("model_kwargs") or {})
