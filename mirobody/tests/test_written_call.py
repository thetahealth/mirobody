"""A tool call the model wrote into its answer text is never the answer.

On 2026-12-08 MiniCPM5-15B, its tool calls switched off for the turn's last
call after four refused repeats of the same `code_exec` and a ninth call over
its cap, answered a sleep question with `<function name="code_exec"><param
name="code">…`; that markup was shown and saved as the answer.
"""

import pytest
from langchain_core.messages import AIMessage, AIMessageChunk, ToolMessage

from mirobody.agent.models.messages import without_written_calls
from mirobody.agent.wire.blocks import answer_text
from mirobody.agent.wire.stream import TurnStream

MINICPM = '<function name="code_exec"><param name="code"><![CDATA[console.log(1)]]></param></function>'
NAMES = frozenset({"code_exec", "query_health_indicators"})


@pytest.mark.parametrize(("text", "kept", "cut"), [
    (MINICPM, "", 1),
    # Cut off before it closed.
    ('<function name="code_exec"><param name="code"><![CDATA[const rows = [', "", 1),
    ("<function=code_exec>\n<parameter=code>\nconsole.log(1)\n</parameter>\n</function>", "", 1),
    ('<tool_call>{"name": "query_health_indicators", "arguments": {}}</tool_call>', "", 1),
    (f"The mean was 7.51 h.\n\n{MINICPM}", "The mean was 7.51 h.", 1),
    # A tool this agent does not have is not a call to cut.
    ('Write <function name="plot"> in your notebook.', 'Write <function name="plot"> in your notebook.', 0),
    ("The function of the liver is to filter blood.", "The function of the liver is to filter blood.", 0),
])
def test_a_written_call_to_a_declared_tool_is_cut(text, kept, cut):
    assert without_written_calls(text, NAMES) == (kept, cut)


def test_the_stream_never_publishes_a_written_call_as_the_answer():
    stream = TurnStream()
    message = AIMessageChunk(content=MINICPM, id="m1")
    assert list(stream.blocks("messages", (message, {"langgraph_node": "model"}))) == []
    blocks = list(stream.blocks("updates", {"model": {"messages": [AIMessage(content="", id="m1")]}}))
    assert answer_text(blocks) == ""


async def test_a_reply_of_written_calls_alone_is_asked_again_without_tools():
    from langchain_core.language_models import BaseChatModel
    from langchain_core.outputs import ChatGeneration, ChatGenerationChunk, ChatResult
    from langchain_core.tools import tool

    from mirobody.agent import harness

    @tool
    def code_exec(code: str) -> str:
        """Run invented code for the written-call contract."""
        return "mean: 7.51"

    asked: list[bool] = []

    class WritesItsCall(BaseChatModel):
        @property
        def _llm_type(self):
            return "synthetic-written-call"

        def bind_tools(self, tools, **kwargs):
            return self.bind(declared=bool(tools))

        def response(self, messages, declared):
            if not any(isinstance(m, ToolMessage) for m in messages):
                return AIMessage("", id="call", tool_calls=[{"name": "code_exec", "args": {"code": "x"}, "id": "c1"}])
            asked.append(declared)
            if declared:
                return AIMessage(MINICPM, id="written")
            return AIMessage("Your mean sleep was 7.51 h.", id="answer")

        def _generate(self, messages, stop=None, run_manager=None, declared=False, **kwargs):
            return ChatResult(generations=[ChatGeneration(message=self.response(messages, declared))])

        def _stream(self, messages, stop=None, run_manager=None, declared=False, **kwargs):
            response = self.response(messages, declared)
            yield ChatGenerationChunk(message=AIMessageChunk(content=response.content, id=response.id))
            if response.tool_calls:
                yield ChatGenerationChunk(message=AIMessageChunk(content="", id=response.id, tool_call_chunks=[
                    {"name": "code_exec", "args": '{"code": "x"}', "id": "c1", "index": 0}]))

    backend, permissions = harness.read_only_mounts({})
    graph = harness.assemble(model=WritesItsCall(), tools=[code_exec], system_prompt="Compute, then answer.",
                             backend=backend, permissions=permissions,
                             middleware=harness.standard_middleware(model_call_limit=6), model_call_limit=6)
    presentation, blocks = TurnStream(), []
    async for kind, item in graph.astream({"messages": [{"role": "user", "content": "Mean sleep?"}]},
                                          stream_mode=["messages", "updates"]):
        blocks.extend(presentation.blocks(kind, item))
    assert answer_text(blocks) == "Your mean sleep was 7.51 h."
    assert asked == [True, False]
    assert not any("<function" in (b.get("text") or "") for b in blocks)
