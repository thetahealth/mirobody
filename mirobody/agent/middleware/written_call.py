"""A tool call written as answer text is never the answer.

On the 2026-12-08 evaluation MiniCPM5-15B, asked for a sleep average, ran
`code_exec` four times, had the same code refused as a repeat four more, and
called it a ninth time, over its cap of eight. Five failed calls in a row make
the turn's last call with tool calls switched off (`ModelCallBudgetMiddleware`),
and the model wrote its next call into the answer instead:
`<function name="code_exec"><param name="code">…`. The chat template still
teaches that syntax and, with tool calls off, llama.cpp does not parse it, so
after 522 s it was the answer the person saw and the one saved.

Inside the model call, before the reply reaches the stream: in a reply that
carries no parsed call, a written call to a declared tool is cut and the prose
around it stays the answer. When nothing is left, the model is asked once
more in the same call, with no tool declared, so the template does not teach
the syntax again. A second reply of calls alone comes back empty, for
`EmptyAnswerRepairMiddleware`.

The repeat leaves the declared tools of the turn's next call unchanged: it is
local to this call, and the reply it answers with is the one kept.
"""

from __future__ import annotations

import dataclasses
import logging
from collections.abc import Awaitable, Callable
from typing import Any

from langchain.agents.middleware.types import AgentMiddleware, ModelRequest, ModelResponse
from langchain_core.messages import AIMessage, HumanMessage

from mirobody.agent.models.messages import NUDGE_NAME, message_text, without_written_calls

logger = logging.getLogger(__name__)

_ANSWER_IN_WORDS = (
    "Your last reply was a tool call written as text, and no tool can run now. "
    "Write the answer to the person in words, from the tool results above."
)


def _names(request: ModelRequest) -> frozenset[str]:
    return frozenset(name for tool in request.tools or []
                     if (name := tool.get("name") if isinstance(tool, dict) else getattr(tool, "name", None)))


def _reply(response: Any) -> AIMessage | None:
    messages = response.result if isinstance(response, ModelResponse) else [response]
    last = messages[-1] if messages else None
    return last if isinstance(last, AIMessage) else None


def _with_text(response: Any, message: AIMessage, text: str) -> Any:
    content: Any = text
    if isinstance(message.content, list):
        # Reasoning blocks stay where they were; the text blocks become one.
        kept = [b for b in message.content if isinstance(b, dict) and b.get("type") not in ("text", None)]
        content = [*kept, *([{"type": "text", "text": text}] if text else [])]
    replaced = message.model_copy(update={"content": content})
    if isinstance(response, ModelResponse):
        return dataclasses.replace(response, result=[*response.result[:-1], replaced])
    return replaced


def _written(request: ModelRequest, response: Any) -> tuple[AIMessage, str, int] | None:
    message = _reply(response)
    if message is None or message.tool_calls or message.invalid_tool_calls:
        return None
    kept, cut = without_written_calls(message_text(message), _names(request))
    return (message, kept, cut) if cut else None


class WrittenCallMiddleware(AgentMiddleware):
    """Cuts tool calls written into a reply's text; asks once for words when
    nothing else was written."""

    def wrap_model_call(self, request: ModelRequest, handler: Callable[[ModelRequest], Any]) -> Any:
        response = handler(request)
        written = _written(request, response)
        if written is None:
            return response
        message, kept, call_count = written
        logger.warning("tool call written as answer text: call_count=%d kept_length=%d", call_count, len(kept))
        if kept:
            return _with_text(response, message, kept)
        again = handler(self._in_words(request))
        written = _written(request, again)
        return _with_text(again, written[0], written[1]) if written else again

    async def awrap_model_call(self, request: ModelRequest,
                               handler: Callable[[ModelRequest], Awaitable[Any]]) -> Any:
        response = await handler(request)
        written = _written(request, response)
        if written is None:
            return response
        message, kept, call_count = written
        logger.warning("tool call written as answer text: call_count=%d kept_length=%d", call_count, len(kept))
        if kept:
            return _with_text(response, message, kept)
        again = await handler(self._in_words(request))
        written = _written(request, again)
        return _with_text(again, written[0], written[1]) if written else again

    @staticmethod
    def _in_words(request: ModelRequest) -> ModelRequest:
        return request.override(messages=[*request.messages, HumanMessage(content=_ANSWER_IN_WORDS, name=NUDGE_NAME)],
                                tools=[], tool_choice=None)
