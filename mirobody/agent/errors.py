"""The agent's own exceptions, and the one safe way to show an exception to a client."""


class AgentError(Exception):
    """Base error for the agent loop: its message is ours and safe to show."""


class ConfigError(AgentError):
    """Configuration errors (API keys, database, provider config, etc)."""


try:
    from langchain_core.exceptions import ModelRefusalError
except ImportError:
    # langchain-core before 1.7.5 has no such error, and no middleware of that
    # era raises on a refusal. The stand-in lets the turn name one exception.
    class ModelRefusalError(Exception):  # type: ignore[no-redef]
        """Never raised on a stack this old."""


def refusal_text(e: BaseException) -> str:
    """The model's own words from a refusal, or "" when it gave none."""
    message = getattr(e, "raw_message", None)
    for block in getattr(message, "content_blocks", None) or ():
        if isinstance(block, dict) and block.get("type") == "refusal":
            return str(block.get("refusal") or "").strip()
    return ""


def client_safe_error(e: BaseException) -> str:
    """Exception → message safe to stream to the client and into chat history.

    Exception TYPE only: the same threat model `ToolFaultMiddleware` already
    enforces for tool faults. Streaming `str(e)` sent provider error bodies,
    URLs and internal identifiers to the browser AND persisted them in chat
    history via `chat.turn._save_answer`, where they outlive the incident.
    The full text belongs in the server log (callers log it with exc_info
    before calling this), not in the answer.
    """
    from mirobody.kernel.req_ctx import get_req_ctx

    # The request id finds this failure's log lines; without it a report of
    # "it said internal error" matched every error that day.
    trace_id = get_req_ctx("trace_id")
    reference = f" (reference: {trace_id})" if trace_id else ""
    return (f"⚠️ The service hit an internal error ({type(e).__name__}). "
            f"Please try again — the details have been logged{reference}.")
