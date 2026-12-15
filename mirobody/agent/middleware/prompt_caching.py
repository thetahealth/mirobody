"""Universal Prompt Caching Middleware.

Supports prompt caching for multiple providers including:
- Anthropic Claude (direct API or via OpenRouter)
- Google Gemini (via OpenRouter or native)
- OpenAI (automatic caching; a `prompt_cache_key` on the Responses API)
- DeepSeek, Qwen, GLM, Kimi, Doubao (automatic caching)

This middleware detects model support based on model name and client type,
applying the appropriate caching strategy for each provider.

References:
- Anthropic: https://docs.anthropic.com/en/docs/build-with-claude/prompt-caching
- OpenRouter: https://openrouter.ai/docs/guides/best-practices/prompt-caching
- OpenAI: https://platform.openai.com/docs/guides/prompt-caching
- Gemini: https://ai.google.dev/gemini-api/docs/caching
"""

import hashlib
import json
import logging
import re
from collections.abc import Awaitable, Callable
from typing import Any, Literal

from langchain.agents.middleware.types import (
    AgentMiddleware,
    ModelCallResult,
    ModelRequest,
    ModelResponse,
)

logger = logging.getLogger(__name__)


# Caching strategies for different providers
class CacheStrategy:
    """Enum-like class for caching strategies."""

    NONE = "none"  # No caching or automatic caching (no action needed)
    MODEL_SETTINGS = "model_settings"  # Native Anthropic SDK style
    MESSAGE_CONTENT = "message_content"  # OpenRouter style (in message blocks)


# Models that require manual cache_control configuration
MANUAL_CACHE_MODELS = {
    # Anthropic Claude models - require manual cache_control
    "claude": {"min_tokens": 1024, "supports_ttl": True},
    # Google Gemini models - require manual cache_control via OpenRouter
    "gemini": {"min_tokens": 1024, "supports_ttl": False},
}

# Models the provider caches by itself: no breakpoint helps them over an
# OpenAI-compatible client. Measured 2026-12-14 through the agent, three turns
# each: DeepSeek, GLM, Kimi and Doubao read the same share of input from cache
# with breakpoints as without (within five points), and Qwen read less with
# them (48-49% against 63-73%): Alibaba's explicit cache replaces the implicit
# one for the request, and langchain-openai drops the breakpoint a tool result
# would need.
AUTO_CACHE_MODELS = {"gpt", "openai", "deepseek", "qwen", "glm", "kimi", "doubao"}

#: OpenAI's own model names, bare or behind a gateway's `openai/` prefix: the
#: models whose Responses API takes `prompt_cache_key`. No o-series: OpenAI's
#: API shut down `o1`, `o3-mini` and `o4-mini` on 2026-10-23 and `o3` and
#: `o3-pro` on 2026-12-11 (developers.openai.com/api/docs/deprecations).
_OPENAI_FAMILY = re.compile(r"(^|/)gpt-")

#: Claude models already reported as running uncached, so a process says so
#: once per model rather than on every call of every turn.
_UNCACHED_CLAUDE_REPORTED: set[str] = set()


class UniversalPromptCachingMiddleware(AgentMiddleware):
    """Universal Prompt Caching Middleware.

    Optimizes API usage by enabling caching for supported models.
    Automatically detects the appropriate caching strategy based on
    the model and client type.

    Caching Strategies:
    - Native Anthropic SDK: Uses model_settings with cache_control, plus a
      block-level breakpoint on the conversation tail
    - OpenRouter + Claude/Gemini: Adds cache_control to message content blocks
    - OpenAI/DeepSeek: Automatic caching, no configuration needed

    Learn more about prompt caching:
    - Anthropic: https://docs.anthropic.com/en/docs/build-with-claude/prompt-caching
    - OpenRouter: https://openrouter.ai/docs/guides/best-practices/prompt-caching
    - OpenAI: https://platform.openai.com/docs/guides/prompt-caching
    """

    def __init__(
        self,
        type: Literal["ephemeral"] = "ephemeral",
        ttl: Literal["5m", "1h"] | None = "5m",
        min_messages_to_cache: int = 0,
        unsupported_model_behavior: Literal["ignore", "warn", "raise"] = "ignore",
    ) -> None:
        """Initialize the middleware with cache control settings.

        Args:
            type: The type of cache to use, only `'ephemeral'` is supported.
            ttl: The time to live for the cache. Only `'5m'` and `'1h'` are
                supported. Only applicable to Anthropic models.
            min_messages_to_cache: The minimum number of messages until the
                cache is used.
            unsupported_model_behavior: The behavior to take when an
                unsupported model is used.

                `'ignore'` will ignore the unsupported model and continue without
                caching (default).

                `'warn'` will warn the user and continue without caching.

                `'raise'` will raise an error and stop the agent.
        """
        self.type = type
        self.ttl = ttl
        self.min_messages_to_cache = min_messages_to_cache
        self.unsupported_model_behavior = unsupported_model_behavior

    def _get_model_name(self, model: Any) -> str:
        """Extract model name from various client types."""
        for attr in ("model_name", "model", "name"):
            if hasattr(model, attr):
                value = getattr(model, attr)
                if isinstance(value, str):
                    return value.lower()
        return ""

    def _get_client_type(self, model: Any) -> str:
        """Detect the client type (anthropic, openai, google-genai, etc.)."""
        model_class = type(model).__name__.lower()
        module_name = (
            type(model).__module__.lower()
            if hasattr(type(model), "__module__")
            else ""
        )

        # Vertex AI. Anthropic (Claude) models on Vertex DO support prompt
        # caching: ChatAnthropicVertex translates a top-level `cache_control`
        # kwarg into a block-level breakpoint on the last message
        # (langchain_google_vertexai/model_garden.py), exactly like ChatAnthropic.
        # Only plain Gemini-on-Vertex (ChatVertexAI) lacks the param.
        if "vertexai" in module_name or "model_garden" in module_name:
            if "anthropic" in model_class:
                return "anthropic-vertex"
            return "google-vertexai"

        # Check for native Anthropic client (direct API only)
        if "anthropic" in model_class or "anthropic" in module_name:
            if "openai" not in model_class and "openai" not in module_name:
                return "anthropic"

        # Check for Google GenAI client
        if "google" in module_name or "genai" in module_name:
            return "google-genai"

        # Check for OpenAI-compatible client (includes OpenRouter)
        if "openai" in model_class or "openai" in module_name:
            return "openai"

        return "unknown"

    def _is_openrouter(self, model: Any) -> bool:
        """Check if the model is using OpenRouter."""
        # Check for base_url attribute pointing to OpenRouter
        for attr in ("base_url", "openai_api_base", "api_base"):
            if hasattr(model, attr):
                value = getattr(model, attr)
                if value and isinstance(value, str) and "openrouter" in value.lower():
                    return True

        # Check client's base_url if available
        if hasattr(model, "client"):
            client = model.client
            if hasattr(client, "base_url"):
                base_url = str(client.base_url) if client.base_url else ""
                if "openrouter" in base_url.lower():
                    return True

        return False

    def _get_model_config(self, model_name: str) -> dict | None:
        """Get caching config for a model that requires manual configuration."""
        for pattern, config in MANUAL_CACHE_MODELS.items():
            if pattern in model_name:
                return config
        return None

    def _has_auto_cache(self, model_name: str) -> bool:
        """Check if model has automatic caching (no manual config needed)."""
        return any(pattern in model_name for pattern in AUTO_CACHE_MODELS)

    def _determine_cache_strategy(
        self, model: Any, model_name: str
    ) -> tuple[str, dict | None]:
        """Determine the appropriate caching strategy.

        Returns:
            Tuple of (strategy, model_config)
        """
        client_type = self._get_client_type(model)
        model_config = self._get_model_config(model_name)
        is_openrouter = self._is_openrouter(model)

        # Models with automatic caching - no action needed
        if self._has_auto_cache(model_name):
            logger.debug(
                f"Model '{model_name}' has automatic caching, no manual config needed"
            )
            return CacheStrategy.NONE, None

        # No manual config available for this model. Not even on an
        # Anthropic-format endpoint: through one (2026-12-14, three turns),
        # DeepSeek, GLM and Qwen read 78/44/44% of input from cache without a
        # tail breakpoint and 81/44/39% with it; they cache by themselves.
        if not model_config:
            return CacheStrategy.NONE, None

        # Native Anthropic SDK - use model_settings
        if client_type == "anthropic":
            return CacheStrategy.MODEL_SETTINGS, model_config

        # Anthropic (Claude) on Vertex AI: same top-level cache_control kwarg as
        # native Anthropic. ChatAnthropicVertex pops it and places a breakpoint on
        # the last message block, caching the full prefix (system + tools + all
        # messages, including large tool results such as PDF file blocks) across
        # turns.
        if client_type == "anthropic-vertex":
            return CacheStrategy.MODEL_SETTINGS, model_config

        # OpenRouter with Claude/Gemini - use message content blocks
        if client_type == "openai" and is_openrouter:
            return CacheStrategy.MESSAGE_CONTENT, model_config

        # Gemini on Vertex AI (ChatVertexAI): no cache_control parameter
        if client_type == "google-vertexai":
            logger.debug(
                f"Model '{model_name}' using Google Vertex AI, "
                "cache_control not supported"
            )
            return CacheStrategy.NONE, None

        # Native Google GenAI - relies on implicit caching
        # Explicit caching requires separate CachedContent API which is
        # beyond the scope of this middleware
        if client_type == "google-genai":
            logger.debug(
                f"Model '{model_name}' using Google GenAI SDK, "
                "relying on implicit caching"
            )
            return CacheStrategy.NONE, None

        # Native OpenAI - automatic caching
        if client_type == "openai" and not is_openrouter:
            logger.debug(
                f"Model '{model_name}' using native OpenAI SDK, automatic caching"
            )
            return CacheStrategy.NONE, None

        return CacheStrategy.NONE, None

    def _should_apply_caching(
        self, request: ModelRequest
    ) -> tuple[str, dict | None]:
        """Check if and how caching should be applied to the request.

        Args:
            request: The model request to check.

        Returns:
            Tuple of (strategy, model_config)

        Raises:
            ValueError: If model is unsupported and behavior is set to `'raise'`.
        """
        model_name = self._get_model_name(request.model)
        strategy, config = self._determine_cache_strategy(request.model, model_name)
        if strategy == CacheStrategy.NONE and "claude" in model_name:
            self._report_uncached_claude(model_name)

        if strategy == CacheStrategy.NONE and not self._has_auto_cache(model_name):
            model_config = self._get_model_config(model_name)
            if not model_config:
                msg = (
                    f"UniversalPromptCachingMiddleware: Model '{model_name}' does not "
                    f"match any known cacheable patterns"
                )
                if self.unsupported_model_behavior == "raise":
                    raise ValueError(msg)
                if self.unsupported_model_behavior == "warn":
                    logger.warning(msg)

        if strategy == CacheStrategy.NONE:
            return strategy, None

        # Check minimum messages requirement
        messages_count = (
            len(request.messages) + 1 if request.system_message else len(request.messages)
        )
        if messages_count < self.min_messages_to_cache:
            return CacheStrategy.NONE, None

        return strategy, config

    @staticmethod
    def _report_uncached_claude(model_name: str) -> None:
        """Warn, once per model, that a Claude model runs with no cache.

        Claude caches nothing without a breakpoint, and through an
        OpenAI-compatible endpoint other than OpenRouter's this middleware has
        none it knows will arrive: langchain-openai strips the marker from tool
        and assistant blocks, and a gateway may drop the rest. Through one
        relaying to Bedrock (2026-12-14) Claude read 0 of 73k input tokens from
        cache over a three-turn session, with markers and without. That was
        silent, so every call billed the whole conversation at full price for
        as long as nobody read the usage.
        """
        if model_name in _UNCACHED_CLAUDE_REPORTED:
            return
        _UNCACHED_CLAUDE_REPORTED.add(model_name)
        logger.warning(
            "prompt caching is off for %s: a Claude model caches only through an Anthropic-format "
            "endpoint, Vertex or OpenRouter, and this client is none of them, so every call is billed "
            "in full; point the entry at the gateway's Anthropic endpoint (llm_type: anthropic) or at "
            "OpenRouter",
            model_name,
        )

    def _build_cache_control(self, model_config: dict) -> dict:
        """Build cache control dict based on model capabilities."""
        cache_control = {"type": self.type}

        # Only add TTL for models that support it (Anthropic)
        if model_config.get("supports_ttl") and self.ttl:
            cache_control["ttl"] = self.ttl

        return cache_control

    def _apply_model_settings_cache(
        self, request: ModelRequest, model_config: dict
    ) -> ModelRequest:
        """Apply caching via model_settings (for native Anthropic SDK).

        For `ChatAnthropic` the conversation tail ALSO gets a block-level
        breakpoint. `ChatAnthropic` sends the `cache_control` kwarg as the
        request's top-level field, and a gateway in front of Anthropic may
        drop that field without an error: through a new-api relay to Bedrock
        (2026-12-14; Bedrock takes breakpoints on blocks only, and new-api's
        Bedrock request struct has no top-level field) a top-level
        `cache_control` wrote and read nothing on all four Claude
        models, while the same breakpoint on a block wrote 10,850 tokens and
        read them back on every later call. So history and tool results were
        billed in full on every call, and only the system prompt and tools
        (tagged as blocks upstream) were read. With this breakpoint a
        three-turn, six-call agent session went from 55% to 81% of input read
        from cache (Opus 5.5: 54% to 81%), its last call from 43% to 83%.

        On the direct API the two coincide: an explicit marker on the last
        block with the same TTL makes the top-level one a no-op. That holds
        while this TTL equals the 5m deepagents' caching middleware sends
        (a different TTL there is a 400). When the last message takes no
        breakpoint and an earlier one carries it (`_tag_last`), the top-level
        field is a breakpoint of its own there: with the system prompt's and
        the tools', Anthropic's limit of four, so a stack that tags a second
        system block has none to spare.
        """
        cache_control = self._build_cache_control(model_config)
        overrides: dict[str, Any] = {
            "model_settings": {**request.model_settings, "cache_control": cache_control},
        }
        if self._get_client_type(request.model) == "anthropic":
            overrides["messages"] = self._tag_conversation_tail(request.messages, cache_control)

        model_name = self._get_model_name(request.model)
        logger.debug(f"Applying model_settings cache for model: {model_name}")

        return request.override(**overrides)

    @staticmethod
    def _as_text_blocks(messages: list, roles: tuple[str, ...]) -> list:
        """`messages` with the string content of every message of `roles` as
        one text block, so a message is sent the same on every call.

        A breakpoint needs a block, so the message carrying one is in blocks;
        converting only that message made it a string again on the next call,
        a different prefix, and the cache missed from there on (measured
        2026-12-14 through a relay to Bedrock: each new turn read only up to
        the previous turn's question). Messages already in blocks are not
        copied: they may hold whole PDFs as base64.
        """
        return [
            m.model_copy(update={"content": [{"type": "text", "text": m.content}]})
            if getattr(m, "type", None) in roles and isinstance(m.content, str) and m.content.strip()
            else m
            for m in messages
        ]

    @staticmethod
    def _with_breakpoint(message: Any, cache_control: dict) -> Any | None:
        """`message` with `cache_control` on its last block that takes one, or
        None. A thinking block takes none, nor does empty text (a 400)."""
        if not isinstance(message.content, list):
            return None
        blocks = list(message.content)
        for i in range(len(blocks) - 1, -1, -1):
            block = blocks[i]
            if isinstance(block, str):
                block = {"type": "text", "text": block}
            if not isinstance(block, dict) or block.get("type") in ("thinking", "redacted_thinking"):
                continue
            if block.get("type") == "text" and not str(block.get("text") or "").strip():
                continue
            blocks[i] = {**block, "cache_control": cache_control}
            return message.model_copy(update={"content": blocks})
        return None

    @classmethod
    def _tag_last(cls, messages: list, roles: tuple[str, ...], cache_control: dict) -> list:
        """`messages` with every message of `roles` in blocks, and a breakpoint
        on the last of them that takes one.

        The block form is returned whether or not the last message took the
        breakpoint; when it takes none (an empty tool result, an empty
        question) the last message that does carries it. Returning the
        messages untouched there sent that call with no block breakpoint and
        its earlier messages as strings, not the blocks the call before had
        cached. Through a relay to Bedrock (2026-12-14, Sonnet 5.5) a call
        ending on an empty tool result was billed 12,424 input tokens in
        full; with the breakpoint on the tool result before it, it read
        12,371 of them from the cache the previous call wrote.
        """
        out = cls._as_text_blocks(messages, roles)
        for i in range(len(out) - 1, -1, -1):
            if getattr(out[i], "type", None) not in roles:
                continue
            tagged = cls._with_breakpoint(out[i], cache_control)
            if tagged is not None:
                out[i] = tagged
                break
        return out

    @classmethod
    def _tag_conversation_tail(cls, messages: list, cache_control: dict) -> list:
        """`messages` with a breakpoint on the conversation's tail, for a
        client that speaks Anthropic's format.

        Only a human or tool message is tagged, the two a request ends with;
        an assistant message can end in a thinking block.
        """
        return cls._tag_last(messages, ("human", "tool"), cache_control)

    @classmethod
    def _tag_latest_question(cls, messages: list, cache_control: dict) -> list:
        """`messages` with a breakpoint on the latest human message, for an
        OpenAI-compatible client.

        Not on the last message: langchain-openai keeps `cache_control` on
        system and user text blocks only and rebuilds a tool or assistant text
        block as bare type and text (`_sanitize_chat_completions_content`, in
        1.7.4 and 1.8.9), so a breakpoint on a tool result never reached the
        wire and a call made in a tool loop carried none at all. On the latest
        question it does, and caches everything before the current turn.
        """
        return cls._tag_last(messages, ("human",), cache_control)

    def _convert_to_content_blocks(self, content: Any) -> list[dict]:
        """Convert message content to content blocks format."""
        if isinstance(content, str):
            return [{"type": "text", "text": content}]
        if isinstance(content, list):
            blocks = []
            for item in content:
                if isinstance(item, str):
                    blocks.append({"type": "text", "text": item})
                elif isinstance(item, dict):
                    blocks.append(item)
            return blocks
        return [{"type": "text", "text": str(content)}]

    def _apply_message_content_cache(
        self, request: ModelRequest, model_config: dict
    ) -> ModelRequest:
        """Apply caching via message content blocks (OpenAI-compatible clients).

        Two breakpoints, on blocks that survive langchain-openai's conversion:

        1. **Static prefix**: the last block of the system message (caches the
           system prompt and, by prefix, the tool schemas).
        2. **Conversation**: the last block of the latest human message
           (`_tag_latest_question`), so earlier turns, their tool results and
           any PDF or image blocks in them are read at the cache price.
        """
        cache_control = self._build_cache_control(model_config)
        overrides: dict[str, Any] = {"messages": self._tag_latest_question(request.messages, cache_control)}
        system_message = request.system_message
        if system_message is not None:
            tagged = self._with_breakpoint(
                system_message.model_copy(update={"content": self._convert_to_content_blocks(system_message.content)}),
                cache_control)
            if tagged is not None:
                overrides["system_message"] = tagged
        return request.override(**overrides)

    def _with_prompt_cache_key(self, request: ModelRequest) -> ModelRequest:
        """A GPT model on the Responses API gets a `prompt_cache_key` derived
        from the system prompt, unless the request or the entry set one.

        OpenAI's automatic cache hits only when a request lands where its
        prefix was cached, and the key is what routes it there. Through a
        relay gateway (2026-12-14, ~9k-token prefix, 5 repeats) the Responses
        API hit 5/5 with a key on gpt-6-luna and gpt-6.1-terra, against 1/5
        and 2/5 without, and a three-turn agent session went from 28% to 76%
        of input read from cache. Chat completions showed no consistent
        difference, so this stays with the API it was measured on. Requests
        that share a system prompt share a prefix, so the prompt's hash is the
        natural key; a hash, never the prompt, since the prompt holds the
        health profile.
        """
        model = request.model
        if not getattr(model, "use_responses_api", False) or self._get_client_type(model) != "openai":
            return request
        if not _OPENAI_FAMILY.search(self._get_model_name(model)) or request.system_message is None:
            return request
        if "prompt_cache_key" in request.model_settings or "prompt_cache_key" in (getattr(model, "model_kwargs", None) or {}):
            return request
        content = request.system_message.content
        text = content if isinstance(content, str) else json.dumps(content, sort_keys=True, ensure_ascii=False)
        key = "mirobody-" + hashlib.sha256(text.encode()).hexdigest()[:24]
        return request.override(model_settings={**request.model_settings, "prompt_cache_key": key})

    def _apply_caching(
        self, request: ModelRequest, strategy: str, model_config: dict
    ) -> ModelRequest:
        """Apply the appropriate caching strategy to the request."""
        if strategy == CacheStrategy.MODEL_SETTINGS:
            return self._apply_model_settings_cache(request, model_config)
        if strategy == CacheStrategy.MESSAGE_CONTENT:
            return self._apply_message_content_cache(request, model_config)
        return request

    def wrap_model_call(
        self,
        request: ModelRequest,
        handler: Callable[[ModelRequest], ModelResponse],
    ) -> ModelCallResult:
        """Modify the model request to add cache control blocks.

        Args:
            request: The model request to potentially modify.
            handler: The handler to execute the model request.

        Returns:
            The model response from the handler.
        """
        request = self._with_prompt_cache_key(request)
        strategy, model_config = self._should_apply_caching(request)
        if strategy == CacheStrategy.NONE:
            return handler(request)

        modified_request = self._apply_caching(request, strategy, model_config)
        return handler(modified_request)

    async def awrap_model_call(
        self,
        request: ModelRequest,
        handler: Callable[[ModelRequest], Awaitable[ModelResponse]],
    ) -> ModelCallResult:
        """Modify the model request to add cache control blocks (async version).

        Args:
            request: The model request to potentially modify.
            handler: The async handler to execute the model request.

        Returns:
            The model response from the handler.
        """
        request = self._with_prompt_cache_key(request)
        strategy, model_config = self._should_apply_caching(request)
        if strategy == CacheStrategy.NONE:
            return await handler(request)

        modified_request = self._apply_caching(request, strategy, model_config)
        return await handler(modified_request)
