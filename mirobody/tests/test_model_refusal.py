"""A model that declines answers in its own words; the turn does not fail.

langchain's `ModelRefusalMiddleware` raises `ModelRefusalError` when the
model's reply is a refusal block. deepagents 0.7.48 has it in its default
stack and 0.7.31 does not, so the same reply ended a turn two ways: as "The
service hit an internal error (ModelRefusalError). Please try again", or with
no answer at all. Raised, it also left the graph before a reply was stored,
so the next turn did not see it. The harness's own middleware takes that
place and answers with what the model said, inside the graph.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

pytest.importorskip("deepagents", reason="the agent layer needs the [agent] extra")

from langchain_core.exceptions import ModelRefusalError

from mirobody.agent.agent import MirobodyAgent
from mirobody.agent.errors import refusal_text
from mirobody.agent.wire.blocks import ERROR, TEXT


def _declined(words: str) -> ModelRefusalError:
    error = ModelRefusalError("declined")
    error.raw_message = SimpleNamespace(content_blocks=[{"type": "refusal", "refusal": words}])
    return error


class _Declines:
    """A compiled graph whose model step ends in a refusal."""

    def __init__(self, error: Exception) -> None:
        self._error = error

    async def astream(self, *_args, **_kwargs):
        raise self._error
        yield  # pragma: no cover - makes this an async generator


def _turn(error: Exception, language: str = "en") -> list[dict]:
    async def run() -> list[dict]:
        stream = MirobodyAgent._stream_agent_response(
            None, agent=_Declines(error), messages=[{"role": "user", "content": "hi"}], config={}, language=language,
        )
        return [block async for block in stream]

    return asyncio.run(run())


def test_a_refusal_is_shown_as_the_models_words():
    blocks = _turn(_declined("I can't help with that request."))
    assert [b["type"] for b in blocks] == [TEXT]
    assert blocks[0]["text"] == "I can't help with that request."


def test_a_refusal_without_words_gets_a_sentence_in_the_askers_language():
    assert refusal_text(_declined("")) == ""
    assert "declined" in _turn(_declined(""))[0]["text"]
    assert "拒绝" in _turn(_declined(""), language="zh")[0]["text"]


def test_any_other_failure_is_still_an_error_without_its_text():
    blocks = _turn(RuntimeError("provider body with a prompt in it"))
    assert [b["type"] for b in blocks] == [ERROR]
    assert "provider body" not in blocks[0]["message"]


def test_a_refusal_block_reaches_the_person_through_the_built_agent():
    """End to end, on every supported deepagents: the harness's own graph, a
    model that answers with a refusal block, and the words arrive as text."""
    from deepagents.backends import StateBackend
    from langchain_core.language_models.chat_models import BaseChatModel
    from langchain_core.messages import AIMessage
    from langchain_core.outputs import ChatGeneration, ChatResult

    from mirobody.agent import harness

    class _Model(BaseChatModel):
        @property
        def _llm_type(self) -> str:
            return "declines"

        def _generate(self, messages, stop=None, run_manager=None, **kwargs):
            reply = AIMessage(content=[{"type": "refusal", "refusal": "I can't help with that request."}])
            return ChatResult(generations=[ChatGeneration(message=reply)])

        def bind_tools(self, tools, **kwargs):
            return self

    graph = harness.assemble(model=_Model(), tools=[], system_prompt="x",
                             backend=StateBackend(), middleware=harness.standard_middleware())

    async def run() -> list[dict]:
        stream = MirobodyAgent._stream_agent_response(
            None, agent=graph, messages=[{"role": "user", "content": "hi"}], config={})
        return [block async for block in stream]

    blocks = asyncio.run(run())
    assert ERROR not in [b["type"] for b in blocks]
    assert "".join(b.get("text", "") for b in blocks if b["type"] == TEXT) == "I can't help with that request."


def test_a_refusal_is_in_the_thread_the_next_turn_reads():
    """Raised out of the graph, the refusal was shown and never stored: the
    next turn's model saw two questions in a row (`human`, `human`)."""
    from deepagents.backends import StateBackend
    from langchain_core.language_models.chat_models import BaseChatModel
    from langchain_core.messages import AIMessage
    from langchain_core.outputs import ChatGeneration, ChatResult
    from langgraph.checkpoint.memory import InMemorySaver

    from mirobody.agent import harness

    seen: list[list[str]] = []

    class _Model(BaseChatModel):
        @property
        def _llm_type(self) -> str:
            return "declines-once"

        def _generate(self, messages, stop=None, run_manager=None, **kwargs):
            seen.append([m.type for m in messages if m.type != "system"])
            reply = [{"type": "refusal", "refusal": "I decline."}] if len(seen) == 1 else "ok"
            return ChatResult(generations=[ChatGeneration(message=AIMessage(content=reply))])

        def bind_tools(self, tools, **kwargs):
            return self

    graph = harness.assemble(model=_Model(), tools=[], system_prompt="x", backend=StateBackend(),
                             middleware=harness.standard_middleware(), checkpointer=InMemorySaver())

    async def turn(question: str) -> str:
        stream = MirobodyAgent._stream_agent_response(
            None, agent=graph, messages=[{"role": "user", "content": question}],
            config={"configurable": {"thread_id": "synthetic"}})
        return "".join(b.get("text", "") for b in [block async for block in stream] if b["type"] == TEXT)

    assert asyncio.run(turn("hello")) == "I decline."
    asyncio.run(turn("why?"))
    assert seen[1] == ["human", "ai", "human"]
