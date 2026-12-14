"""Where the agent's requests ask to be cached.

Claude: `ChatAnthropic` sends the tail breakpoint as the request's top-level
`cache_control`, and a gateway may drop that field silently: through a new-api
relay to Bedrock (2026-12-14; Bedrock takes breakpoints on blocks only, and
new-api's Bedrock request has no top-level field) it wrote and read nothing on every Claude model, so history and tool
results were billed in full on every call. These tests build the request body
the way a turn does (the project's caching middleware outside deepagents'
Anthropic one) and read where the breakpoints land.

GPT on the Responses API: a `prompt_cache_key` routes repeats of a prefix to
where it is cached (5/5 hits with it, 1-2/5 without, same relay and day).
"""

import json

import pytest
from langchain.agents.middleware.types import ModelRequest
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage, ToolMessage
from langchain_core.tools import tool

pytest.importorskip("langchain_anthropic")
from langchain_anthropic import ChatAnthropic
from langchain_anthropic.middleware import AnthropicPromptCachingMiddleware

from mirobody.agent.middleware import UniversalPromptCachingMiddleware

FIVE_MIN = {"type": "ephemeral", "ttl": "5m"}


@tool
def query_health_indicators(indicator: str) -> str:
    """Read the stored readings for one indicator."""
    return ""


def _payload(model, messages):
    """The request body after both caching middlewares, in the agent's order."""
    request = ModelRequest(model=model, messages=messages, system_message=SystemMessage("You are a health assistant."),
                           tools=[query_health_indicators], model_settings={})
    seen = {}

    def model_call(req):
        seen["request"] = req
        return req

    upstream = AnthropicPromptCachingMiddleware(unsupported_model_behavior="ignore")
    UniversalPromptCachingMiddleware(ttl="5m").wrap_model_call(
        request, lambda req: upstream.wrap_model_call(req, model_call))
    req = seen["request"]
    bound_tools = model.bind_tools(req.tools).kwargs["tools"]
    return req, model._get_request_payload([req.system_message, *req.messages], tools=bound_tools,
                                           **req.model_settings)


def _breakpoints(payload) -> int:
    return json.dumps(payload).count('"cache_control"')


@pytest.fixture
def claude():
    return ChatAnthropic(model="claude-sonnet-5-5", api_key="test", base_url="https://gateway.example")


def test_a_tool_result_at_the_tail_carries_its_own_breakpoint(claude):
    messages = [HumanMessage("Latest LDL?"),
                AIMessage("", tool_calls=[{"name": "query_health_indicators", "args": {"indicator": "LDL"},
                                           "id": "toolu_1"}]),
                ToolMessage("| 2026-12-01 | LDL-C | 2.9 | mmol/L |", tool_call_id="toolu_1")]
    _, payload = _payload(claude, messages)
    tail = payload["messages"][-1]["content"][-1]
    assert tail["type"] == "tool_result"
    assert tail["cache_control"] == FIVE_MIN
    # Same TTL as the top-level field, so on the direct API that one is a no-op
    # rather than a 400; and within Anthropic's four breakpoints.
    assert payload["cache_control"] == FIVE_MIN
    assert _breakpoints(payload) <= 4


def test_a_question_ends_on_its_last_non_empty_block(claude):
    question = HumanMessage([{"type": "text", "text": "Latest HbA1c?"},
                             {"type": "text", "text": "[System note: it is now Monday.]"},
                             {"type": "text", "text": "  "}])
    _, payload = _payload(claude, [question])
    # The blank block is dropped on the way out, so a breakpoint put there
    # would have gone with it.
    blocks = payload["messages"][-1]["content"]
    assert [b.get("cache_control") for b in blocks] == [None, FIVE_MIN]


def test_the_stored_history_is_not_edited(claude):
    pdf = HumanMessage([{"type": "text", "text": "Read this."},
                        {"type": "file", "base64": "JVBERi0=", "mime_type": "application/pdf"}])
    last = HumanMessage("And HbA1c?")
    req, _ = _payload(claude, [pdf, AIMessage("2.9 mmol/L."), last])
    assert req.messages[0] is pdf                # block content is not copied
    assert last.content == "And HbA1c?"          # the stored message is not edited
    assert req.messages[-1].content[-1]["cache_control"] == FIVE_MIN


def _without_breakpoints(message: dict) -> dict:
    content = message["content"]
    if isinstance(content, list):
        content = [{k: v for k, v in b.items() if k != "cache_control"} for b in content]
    return {**message, "content": content}


def test_a_tool_result_is_sent_the_same_after_it_stops_being_last(claude):
    """The prefix a call cached must be the prefix the next turn sends."""
    call = AIMessage("", tool_calls=[{"name": "query_health_indicators", "args": {"indicator": "LDL"},
                                      "id": "toolu_1"}])
    result = ToolMessage("| 2026-12-01 | LDL-C | 2.9 | mmol/L |", tool_call_id="toolu_1")
    turn_one = [HumanMessage("Latest LDL?"), call, result]
    _, while_last = _payload(claude, turn_one)
    _, next_turn = _payload(claude, [*turn_one, AIMessage("2.9 mmol/L."), HumanMessage("And HbA1c?")])
    assert [_without_breakpoints(m) for m in while_last["messages"]] == \
        [_without_breakpoints(m) for m in next_turn["messages"][:3]]


def test_an_empty_tool_result_at_the_tail_changes_nothing_before_it(claude):
    """A tail that takes no breakpoint must not change how the rest is sent.

    It did: that call went out with every earlier human and tool message as a
    string, not the blocks the call before had cached, and with no block
    breakpoint at all, the only kind a relay to Bedrock honours. Through one
    (2026-12-14) it was billed 12,424 input tokens in full. The breakpoint now
    falls back to the last message that takes one, which is where the previous
    call wrote the cache, and the same call read 12,371 of them.
    """
    call = AIMessage("", tool_calls=[{"name": "query_health_indicators", "args": {"indicator": "LDL"},
                                      "id": "toolu_1"}])
    result = ToolMessage("| 2026-12-01 | LDL-C | 2.9 | mmol/L |", tool_call_id="toolu_1")
    again = AIMessage("", tool_calls=[{"name": "query_health_indicators", "args": {"indicator": "ApoB"},
                                       "id": "toolu_2"}])
    turn = [HumanMessage("Latest LDL?"), call, result]
    _, before = _payload(claude, turn)
    _, at_empty = _payload(claude, [*turn, again, ToolMessage("", tool_call_id="toolu_2")])
    assert [_without_breakpoints(m) for m in before["messages"]] == \
        [_without_breakpoints(m) for m in at_empty["messages"][:3]]
    assert at_empty["messages"][2]["content"][-1]["cache_control"] == FIVE_MIN
    assert "cache_control" not in json.dumps(at_empty["messages"][3:])
    # On the direct API the top-level field is then a breakpoint of its own:
    # system, tools, this one and that one, Anthropic's four.
    assert _breakpoints(at_empty) <= 4


def test_an_empty_question_at_the_tail_leaves_the_breakpoint_on_the_one_before(claude):
    req, payload = _payload(claude, [HumanMessage("Hi"), AIMessage("Hello."), HumanMessage("")])
    assert req.messages[-1].content == ""
    assert req.messages[0].content == [{"type": "text", "text": "Hi", "cache_control": FIVE_MIN}]
    assert payload["cache_control"] == FIVE_MIN


def test_an_openai_compatible_client_is_not_tagged():
    pytest.importorskip("langchain_openai")
    from langchain_openai import ChatOpenAI

    model = ChatOpenAI(model="gpt-6-luna", api_key="test", base_url="https://gateway.example/v1")
    request = ModelRequest(model=model, messages=[HumanMessage("Hi")], model_settings={})
    seen = {}
    UniversalPromptCachingMiddleware(ttl="5m").wrap_model_call(request, lambda req: seen.setdefault("r", req))
    assert seen["r"].messages[-1].content == "Hi"
    assert "cache_control" not in seen["r"].model_settings


@pytest.fixture
def fresh_reports(monkeypatch):
    from mirobody.agent.middleware import prompt_caching

    monkeypatch.setattr(prompt_caching, "_UNCACHED_CLAUDE_REPORTED", set())


def _uncached_warnings(caplog, model, calls=1):
    caplog.clear()
    middleware = UniversalPromptCachingMiddleware(ttl="5m")
    for _ in range(calls):
        request = ModelRequest(model=model, messages=[HumanMessage("Hi")], model_settings={})
        middleware.wrap_model_call(request, lambda req: req)
    return [r for r in caplog.records if r.levelname == "WARNING" and "prompt caching is off" in r.getMessage()]


def test_claude_that_cannot_be_cached_is_reported_once(caplog, fresh_reports):
    # A Claude behind a gateway's OpenAI-compatible endpoint ran uncached
    # without a word; the warning names the model and the way out, once.
    model = _chat_openai("claude-sonnet-5-5", "https://gateway.example/v1")
    warnings = _uncached_warnings(caplog, model, calls=3)
    assert len(warnings) == 1
    assert "claude-sonnet-5-5" in warnings[0].getMessage()
    assert "llm_type: anthropic" in warnings[0].getMessage()


@pytest.mark.parametrize("where", ["openrouter", "anthropic", "gpt"])
def test_nothing_is_reported_where_caching_applies(caplog, fresh_reports, claude, where):
    model = {
        "openrouter": lambda: _chat_openai("anthropic/claude-sonnet-5-5", "https://openrouter.ai/api/v1"),
        "anthropic": lambda: claude,
        "gpt": lambda: _chat_openai("gpt-6-luna", "https://gateway.example/v1"),
    }[where]()
    assert _uncached_warnings(caplog, model) == []


def _chat_openai(model_name, base_url):
    pytest.importorskip("langchain_openai")
    from langchain_openai import ChatOpenAI

    return ChatOpenAI(model=model_name, api_key="test", base_url=base_url)


def _openai_wire(model, messages):
    request = ModelRequest(model=model, messages=messages, system_message=SystemMessage("You are a health assistant."),
                           tools=[query_health_indicators], model_settings={})
    seen = {}
    UniversalPromptCachingMiddleware(ttl="5m").wrap_model_call(request, lambda req: seen.setdefault("r", req))
    req = seen["r"]
    return model._get_request_payload([req.system_message, *req.messages], **req.model_settings)["messages"]


def _marks(message: dict) -> list:
    content = message["content"]
    return [b.get("cache_control") for b in content] if isinstance(content, list) else []


_LDL_CALL = AIMessage("", tool_calls=[{"name": "query_health_indicators", "args": {"indicator": "LDL"}, "id": "c1"}])
_LDL_ROWS = ToolMessage("| 2026-12-01 | LDL-C | 2.9 | mmol/L |", tool_call_id="c1")


def test_langchain_openai_drops_a_breakpoint_on_a_tool_block():
    """Why an OpenAI-compatible request carries its breakpoint on the question.
    If this starts failing, a tool result can carry one again."""
    model = _chat_openai("anthropic/claude-sonnet-5.5", "https://openrouter.ai/api/v1")
    tagged = ToolMessage([{"type": "text", "text": "rows", "cache_control": FIVE_MIN}], tool_call_id="c1")
    wire = model._get_request_payload([HumanMessage("Latest LDL?"), _LDL_CALL, tagged])["messages"]
    assert "cache_control" not in json.dumps(wire[-1])


def test_in_a_tool_loop_an_openai_compatible_request_keeps_its_breakpoints():
    model = _chat_openai("anthropic/claude-sonnet-5.5", "https://openrouter.ai/api/v1")
    wire = _openai_wire(model, [HumanMessage("Latest LDL?"), _LDL_CALL, _LDL_ROWS])
    assert [m["role"] for m in wire] == ["system", "user", "assistant", "tool"]
    assert _marks(wire[0]) == [FIVE_MIN]
    assert _marks(wire[1]) == [FIVE_MIN]      # the question, not the tool result
    assert json.dumps(wire).count('"cache_control"') == 2


def test_an_openai_compatible_question_is_sent_the_same_after_it_stops_being_latest():
    model = _chat_openai("anthropic/claude-sonnet-5.5", "https://openrouter.ai/api/v1")
    first = _openai_wire(model, [HumanMessage("Latest LDL?")])
    later = _openai_wire(model, [HumanMessage("Latest LDL?"), AIMessage("2.9 mmol/L."), HumanMessage("And HbA1c?")])
    assert _without_breakpoints(first[1]) == _without_breakpoints(later[1])
    assert _marks(later[1]) == [None] and _marks(later[3]) == [FIVE_MIN]


def test_an_openai_compatible_question_that_takes_no_breakpoint_changes_nothing_before_it():
    model = _chat_openai("anthropic/claude-sonnet-5.5", "https://openrouter.ai/api/v1")
    first = _openai_wire(model, [HumanMessage("Latest LDL?")])
    later = _openai_wire(model, [HumanMessage("Latest LDL?"), AIMessage("2.9 mmol/L."), HumanMessage("")])
    assert _without_breakpoints(first[1]) == _without_breakpoints(later[1])
    assert _marks(later[1]) == [FIVE_MIN]


def _settings_after(model, system="You are a health assistant. Profile: LDL 2.9.", **settings):
    request = ModelRequest(model=model, messages=[HumanMessage("Hi")], system_message=SystemMessage(system),
                           model_settings=settings)
    seen = {}
    UniversalPromptCachingMiddleware(ttl="5m").wrap_model_call(request, lambda req: seen.setdefault("r", req))
    return seen["r"].model_settings


def _openai(model_name, responses=True, **kw):
    pytest.importorskip("langchain_openai")
    from mirobody.agent.models.clients import reasoning_chat_openai

    return reasoning_chat_openai()(model=model_name, api_key="test", base_url="https://gateway.example/v1",
                                   use_responses_api=responses, **kw)


def test_a_gpt_on_the_responses_api_is_routed_by_its_system_prompt():
    model = _openai("gpt-6-luna")
    key = _settings_after(model)["prompt_cache_key"]
    assert key == _settings_after(model)["prompt_cache_key"]          # stable across calls
    assert key != _settings_after(model, system="Another profile.")["prompt_cache_key"]
    assert "LDL" not in key and len(key) <= 64                         # a hash, not the prompt
    # It reaches the wire.
    assert model._get_request_payload([HumanMessage("Hi")], prompt_cache_key=key)["prompt_cache_key"] == key


@pytest.mark.parametrize(("name", "responses"), [
    ("gpt-6-luna", False),      # chat completions: no measured gain, not sent
    ("qwen4-max", True),           # not an OpenAI model
])
def test_no_key_where_it_was_not_measured(name, responses):
    assert "prompt_cache_key" not in _settings_after(_openai(name, responses=responses))


def test_a_key_the_caller_set_wins():
    assert _settings_after(_openai("gpt-6-luna"), prompt_cache_key="mine")["prompt_cache_key"] == "mine"
    model = _openai("gpt-6-luna", model_kwargs={"prompt_cache_key": "entry"})
    assert "prompt_cache_key" not in _settings_after(model)
