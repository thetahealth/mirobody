"""A model that declines answers in its own words, and the thread keeps them.

langchain's `ModelRefusalMiddleware` raises `ModelRefusalError` on a reply
that is a refusal block, out of the graph: the turn showed the words, but the
graph never stored a reply, so the next turn's model saw two questions in a
row and none of what it had said (a scripted model under `InMemorySaver`: the
thread held two human messages). Here the refusal becomes the turn's answer,
an `AIMessage` of the model's words, inside the graph.

Named `ModelRefusalMiddleware`, it takes the place of the one deepagents adds
to its own stack (0.7.48 on; `_apply_custom_middleware` replaces by name),
and on an older deepagents it is the only one.
"""

from __future__ import annotations

import logging
from typing import Any

from langchain.agents.middleware import AgentMiddleware, ModelResponse
from langchain_core.messages import AIMessage

from mirobody.kernel.i18n import localize

logger = logging.getLogger(__name__)


def _refusal(message: Any) -> str | None:
    """The words of a refusal block in `message`, "" when it gave none, None
    when the message is not a refusal."""
    for block in getattr(message, "content_blocks", None) or ():
        if isinstance(block, dict) and block.get("type") == "refusal":
            return str(block.get("refusal") or "").strip()
    return None


class RefusalAnswerMiddleware(AgentMiddleware):
    """A refusal block becomes a plain answer of the model's words, or a
    sentence in the asker's language when it gave none."""

    def __init__(self, language: str = "") -> None:
        super().__init__()
        self._language = language or "en"

    @property
    def name(self) -> str:
        return "ModelRefusalMiddleware"

    def _answer(self, response: ModelResponse) -> ModelResponse:
        result = list(response.result)
        for ix, message in enumerate(result):
            words = _refusal(message)
            if words is None:
                continue
            logger.info("the model declined to answer")
            text = words or localize("model_declined", self._language, module="chat")
            result[ix] = AIMessage(content=text, id=getattr(message, "id", None),
                                   response_metadata=getattr(message, "response_metadata", None) or {})
        return ModelResponse(result=result, structured_response=response.structured_response)

    def wrap_model_call(self, request, handler):
        return self._answer(handler(request))

    async def awrap_model_call(self, request, handler):
        return self._answer(await handler(request))
