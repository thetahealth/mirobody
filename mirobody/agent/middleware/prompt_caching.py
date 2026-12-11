"""Prompt-cache breakpoints for Claude and Gemini reached through OpenRouter.

This is the one route where a breakpoint has to be written into the messages
and nothing upstream writes it. The others need no code here:

* a direct Anthropic model: `AnthropicPromptCachingMiddleware`, which
  deepagents adds to every agent, sets the cache control and tags the system
  prompt and the tools;
* Claude on Vertex: `models.clients` puts the breakpoint in the client's
  `model_kwargs`, where the entry's `prompt_cache: false` can turn it off;
* OpenAI, DeepSeek and Gemini's own API cache a repeated prefix unasked.

OpenRouter's endpoint is OpenAI-shaped, so the client is a `ChatOpenAI` and
neither of the first two applies; it forwards a `cache_control` found on a
content block to the provider (openrouter.ai/docs/guides/best-practices/prompt-caching).
"""

from __future__ import annotations

import copy
from collections.abc import Awaitable, Callable
from typing import Any

from langchain.agents.middleware.types import AgentMiddleware, ModelCallResult, ModelRequest, ModelResponse

#: Model-name fragments that want an explicit breakpoint, and whether the
#: provider behind them takes a lifetime with it (Anthropic does, Gemini not).
_WANTS_BREAKPOINT = {"claude": True, "gemini": False}
#: Fragments of models that cache unasked. Checked first, so a name carrying
#: one of these never gets a breakpoint.
_CACHES_UNASKED = ("deepseek", "gpt", "openai", "o1", "o3")


def _model_name(model: Any) -> str:
    for attr in ("model_name", "model", "name"):
        value = getattr(model, attr, None)
        if isinstance(value, str):
            return value.lower()
    return ""


def _through_openrouter(model: Any) -> bool:
    """An OpenAI-shaped client whose base URL is OpenRouter's."""
    kind = type(model)
    if "openai" not in f"{kind.__module__}.{kind.__name__}".lower():
        return False
    urls = [getattr(model, attr, None) for attr in ("base_url", "openai_api_base", "api_base")]
    urls.append(getattr(getattr(model, "client", None), "base_url", None))
    return any(url and "openrouter" in str(url).lower() for url in urls)


def _blocks(content: Any) -> list[dict]:
    """A message's content as content blocks, which is where a breakpoint goes."""
    if isinstance(content, str):
        return [{"type": "text", "text": content}]
    if isinstance(content, list):
        return [{"type": "text", "text": item} if isinstance(item, str) else item
                for item in content if isinstance(item, str | dict)]
    return [{"type": "text", "text": str(content)}]


def _tag_last_block(message: Any, cache_control: dict) -> bool:
    blocks = _blocks(getattr(message, "content", None)) if hasattr(message, "content") else []
    if not blocks:
        return False
    blocks[-1] = {**blocks[-1], "cache_control": cache_control}
    message.content = blocks
    return True


class OpenRouterPromptCachingMiddleware(AgentMiddleware):
    """Tag two breakpoints on a request bound for Claude or Gemini on OpenRouter.

    The static prefix: the last block of the system message, which caches the
    prompt and, by prefix, the tool schemas; the first user message when there
    is no system message. The conversation tail: the last block of the last
    message, which is what caches the growing prefix, a document returned by
    `read_file` included. Without the second, every turn re-reads the same
    report at the full input price.
    """

    def __init__(self, ttl: str | None = "5m") -> None:
        self.ttl = ttl

    def _tagged(self, request: ModelRequest) -> ModelRequest:
        name = _model_name(request.model)
        if any(fragment in name for fragment in _CACHES_UNASKED) or not _through_openrouter(request.model):
            return request
        takes_ttl = next((ttl for fragment, ttl in _WANTS_BREAKPOINT.items() if fragment in name), None)
        if takes_ttl is None:
            return request
        cache_control = {"type": "ephemeral", "ttl": self.ttl} if takes_ttl and self.ttl else {"type": "ephemeral"}

        messages = copy.deepcopy(request.messages)
        system = copy.deepcopy(request.system_message) if request.system_message else None
        tagged = bool(system) and _tag_last_block(system, cache_control)
        if not tagged:
            tagged = any(_tag_last_block(m, cache_control) for m in messages if getattr(m, "type", None) == "human")
        if messages and _tag_last_block(messages[-1], cache_control):
            tagged = True
        if not tagged:
            return request
        return request.override(messages=messages, system_message=system) if system else request.override(messages=messages)

    def wrap_model_call(self, request: ModelRequest, handler: Callable[[ModelRequest], ModelResponse]) -> ModelCallResult:
        return handler(self._tagged(request))

    async def awrap_model_call(
        self, request: ModelRequest, handler: Callable[[ModelRequest], Awaitable[ModelResponse]],
    ) -> ModelCallResult:
        return await handler(self._tagged(request))


__all__ = ["OpenRouterPromptCachingMiddleware"]
