"""Reading a LangChain message across provider shapes.

Every provider family puts the same two things somewhere different. The
visible answer is a plain string on OpenAI-compatible models and a LIST of
content blocks on Anthropic and Gemini; the reasoning is
``additional_kwargs.reasoning_content`` on DashScope/DeepSeek, a ``thinking``
or ``reasoning`` block on Anthropic/Gemini, and (on some qwen models) an
inline ``<think>…</think>`` inside the text itself. These two functions are
the one place that knows all of that, so a chat surface, an OpenAI-compatible
relay and a background summariser read a message the same way. Never
``str(msg.content)`` on a list: that is a Python repr, not text.
"""

from __future__ import annotations

import re

_THINK_RE = re.compile(r"(?s)<think\b[^>]*>.*?(?:</think>|\Z)")
_REASONING_BLOCKS = ("thinking", "reasoning")

# These messages are appended by the harness, not by the person. Keeping their
# names beside the boundary rule prevents a repair from dropping tool evidence
# or the reasoning that the endpoint requires back with that evidence.
NUDGE_NAME = "__empty_answer__"
LAST_CALL_NAME = "__last_model_call__"


def user_turn_start(messages: list) -> int:
    """Index after the last actual user message, ignoring named harness nudges."""
    return next((i + 1 for i in range(len(messages) - 1, -1, -1)
                 if getattr(messages[i], "type", None) == "human"
                 and getattr(messages[i], "name", None) not in (NUDGE_NAME, LAST_CALL_NAME)), 0)


def message_reasoning(msg) -> str:
    """The reasoning/thinking text of a message or streaming chunk, or ``""``."""
    extra = getattr(msg, "additional_kwargs", None) or {}
    reasoning = extra.get("reasoning_content")
    if reasoning:
        return reasoning if isinstance(reasoning, str) else str(reasoning)
    content = getattr(msg, "content", None)
    if isinstance(content, list):
        return "".join(
            block.get("thinking") or block.get("reasoning") or block.get("text") or "".join(
                item.get("text", "") for item in (block.get("summary") or [])
                if isinstance(item, dict) and item.get("type") == "summary_text"
            )
            for block in content
            if isinstance(block, dict) and block.get("type") in _REASONING_BLOCKS
        )
    return ""


def message_text(msg) -> str:
    """The VISIBLE answer text of a message or chunk: the string content, or the
    text blocks of a block list (reasoning blocks skipped), with any inline
    ``<think>…</think>`` (balanced or dangling) removed."""
    content = getattr(msg, "content", None)
    if isinstance(content, str):
        raw = content
    elif isinstance(content, list):
        # LangChain allows plain strings in a block list; Gemini answers
        # `["a", "b"]` when not streaming, and that was read as no text.
        raw = "".join(
            block if isinstance(block, str) else block.get("text") or ""
            for block in content
            if isinstance(block, str) or (isinstance(block, dict) and block.get("type") not in _REASONING_BLOCKS)
        )
    else:
        raw = "" if content is None else str(content)
    raw = _THINK_RE.sub("", raw)
    if "<think>" in raw or "</think>" in raw:  # unbalanced or dangling tag
        raw = raw.replace("<think>", "").replace("</think>", "")
    return raw


#: A tool call written into the answer text instead of the call channel: the
#: syntax the chat templates teach (MiniCPM5's `<function name="…"><param …>`,
#: Qwen's `<function=…>`, Hermes' `<tool_call>{…}</tool_call>`), cut short or
#: closed. On 2026-12-08 MiniCPM5-15B, its tool calls switched off for the
#: turn's last call, wrote `<function name="code_exec">` as its answer.
_WRITTEN_CALL = re.compile(
    r"<tool_call>.*?(?:</tool_call>|\Z)"
    r"|<function(?:=|\s+name\s*=\s*[\"']?)([\w.-]+).*?(?:</function>|\Z)",
    re.S)


def without_written_calls(text: str, names: frozenset[str] | None = None) -> tuple[str, int]:
    """`text` with every tool call written into it cut, and how many were cut.
    With `names`, only a call that names one of them counts as one."""
    cut = 0

    def drop(match: re.Match) -> str:
        nonlocal cut
        named = match.group(1) or match.group(0)
        if names is not None and not any(name in named for name in names):
            return match.group(0)
        cut += 1
        return ""

    kept = _WRITTEN_CALL.sub(drop, text)
    return (kept.strip() if cut else text), cut

