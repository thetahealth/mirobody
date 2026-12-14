"""`thinking_replay: false`: an entry whose endpoint rejects the thinking blocks
it issued sends none back.

Through a new-api relay to Bedrock (2026-12-14) Claude Fable 5.2 answered
``400 Invalid `signature` in `thinking` block`` to its own block, returned
unchanged, in 6 of 8 requests whose first call carried a system prompt, and an
agent turn failed at its second call. The same request without the block was
accepted. These tests read the request body the client would send.
"""

import logging

import pytest
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage, ToolMessage

pytest.importorskip("langchain_anthropic")

from mirobody.agent.models.clients import build_chat_model, without_thinking_blocks

THOUGHT = {"type": "thinking", "thinking": "B reads low, so add one.", "signature": "c2lnbmF0dXJl"}
CALL = {"type": "tool_use", "id": "toolu_1", "name": "query_health_indicators", "input": {"indicator": "LDL"}}
TURN = [
    SystemMessage("You are a health assistant."),
    HumanMessage("Latest LDL?"),
    AIMessage([THOUGHT, CALL], tool_calls=[{"name": CALL["name"], "args": CALL["input"], "id": CALL["id"]}]),
    ToolMessage("| 2026-12-01 | LDL-C | 2.9 | mmol/L |", tool_call_id="toolu_1"),
]


def _client(**entry):
    return build_chat_model({"llm_type": "anthropic", "model": "claude-fable-5-2", "api_key": "GATEWAY_API_KEY",
                             "base_url": "https://gateway.example", **entry},
                            alias="claude", resolve=lambda name: "test" if name == "GATEWAY_API_KEY" else None)


def _block_types(payload) -> list[list[str]]:
    return [[b["type"] for b in m["content"]] if isinstance(m["content"], list) else ["text"]
            for m in payload["messages"]]


def test_an_entry_sends_its_thinking_back_unless_told_not_to():
    payload = _client()._get_request_payload(TURN)
    assert _block_types(payload)[1] == ["thinking", "tool_use"]


def test_thinking_replay_false_sends_the_call_without_its_thinking():
    payload = _client(thinking_replay=False)._get_request_payload(TURN)
    assert _block_types(payload) == [["text"], ["tool_use"], ["tool_result"]]
    assert "signature" not in str(payload["messages"])
    # The stored message keeps its block: only the request leaves it out.
    assert TURN[2].content[0] == THOUGHT


def test_a_turn_that_was_only_thinking_is_left_out():
    # An empty assistant turn is a 400; the two user turns around it are
    # accepted as they are.
    wire = [{"role": "user", "content": "Latest LDL?"}, {"role": "assistant", "content": [THOUGHT]},
            {"role": "user", "content": "And HbA1c?"}]
    assert [m["role"] for m in without_thinking_blocks(wire)] == ["user", "user"]
    assert wire[1]["content"] == [THOUGHT]            # the input is not edited


def test_the_key_is_not_sent_to_the_provider_and_is_a_known_entry_key():
    from mirobody.utils.config.llm import KNOWN_ENTRY_KEYS

    client = _client(thinking_replay=False)
    assert "thinking_replay" not in client._get_request_payload(TURN)
    assert "thinking_replay" not in (client.model_kwargs or {})
    assert "thinking_replay" in KNOWN_ENTRY_KEYS


def test_the_caching_middleware_still_reads_it_as_claude_on_the_anthropic_format():
    """The tail breakpoint and deepagents' system and tool breakpoints are
    decided by what the client is; this one must still be `ChatAnthropic`."""
    from langchain.agents.middleware.types import ModelRequest
    from langchain_anthropic import ChatAnthropic

    from mirobody.agent import harness
    from mirobody.agent.middleware import UniversalPromptCachingMiddleware

    client = _client(thinking_replay=False)
    assert isinstance(client, ChatAnthropic) and client._llm_type == "anthropic-chat"
    assert harness.provider_key(client) == harness.provider_key(_client())
    seen = {}
    UniversalPromptCachingMiddleware(ttl="5m").wrap_model_call(
        ModelRequest(model=client, messages=TURN[1:], system_message=TURN[0], model_settings={}),
        lambda request: seen.setdefault("request", request))
    mark = {"type": "ephemeral", "ttl": "5m"}
    assert seen["request"].model_settings["cache_control"] == mark
    assert seen["request"].messages[-1].content[-1]["cache_control"] == mark


def test_the_key_on_another_format_is_reported_not_obeyed(caplog):
    pytest.importorskip("langchain_openai")
    with caplog.at_level(logging.WARNING, logger="mirobody.agent.models.clients"):
        client = build_chat_model({"llm_type": "openai", "model": "gpt-6-luna", "api_key": "GATEWAY_API_KEY",
                                   "base_url": "https://gateway.example/v1", "thinking_replay": False},
                                  alias="gpt", resolve=lambda name: "test" if name == "GATEWAY_API_KEY" else None)
    assert any("thinking_replay applies to llm_type anthropic only" in r.getMessage() for r in caplog.records)
    assert "thinking_replay" not in str(client._get_request_payload([HumanMessage("Hi")]))
