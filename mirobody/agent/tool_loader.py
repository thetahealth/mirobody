"""The MCP tools (`mirobody.mcp.tool`'s registry) as LangChain tools for the
agent, each bound to the record the turn reads."""

import asyncio
import inspect
import logging

from langchain_core.tools import StructuredTool

from mirobody.kernel import meds, query
from mirobody.kernel.ops import is_driver_exception

# The genetics tool's contract lives with its service (there is one query
# shape and one table, so no kernel module), and this needs its name at LOAD
# time to wire `response_format`.
from .tools import genetic_service as genetics
from .tools import pharmacogenomics_service as pharmacogenomics

logger = logging.getLogger(__name__)

# Tool names reserved by the native deepagents harness, filtered out here: the
# agent gets them from FilesystemMiddleware, over the CompositeBackend, so a
# same-named global MCP tool would shadow or collide with the native one.
# `write_todos` is deliberately absent: deepagents 0.7 dropped
# TodoListMiddleware from its default stack and the agent does not add it back,
# so nothing provides that name. Re-add it if TodoListMiddleware is ever wired
# back into `agent.MirobodyAgent._build_agent`.
_NATIVE_TOOL_BLOCKLIST = frozenset({
    "ls", "read_file", "write_file", "edit_file", "glob", "grep",  # FilesystemMiddleware
})

# Health queries already resolve indicator names; vocabulary lookup stays MCP-only.
# Conversion utilities also serve chat comparisons and charts across recorded units.
_MCP_ONLY_TOOLS = frozenset({"resolve_indicator"})


def mcp_args_schema(input_schema: dict) -> dict:
    """The tool's JSON schema for the model: the MCP ``inputSchema`` minus the
    injected ``user_info`` parameter, everything else verbatim."""
    props = {k: v for k, v in input_schema.get("properties", {}).items() if k != "user_info"}
    schema = {k: v for k, v in input_schema.items() if k not in ("properties", "required")}
    schema["properties"] = props
    required = [r for r in input_schema.get("required", []) if r != "user_info"]
    if required:
        schema["required"] = required
    return schema


def _accepted_params(func) -> tuple[set[str], bool]:
    """`(named parameters, does it take **kwargs)`, read once at load time.

    The second half is load-bearing: a tool whose parameters are a declared
    schema takes them as ``**kwargs``, so its only named parameter is the
    catch-all itself. Filtering against that name alone dropped every real
    argument and the tool ran on its defaults: a confident, wrong answer the
    model had no way to attribute to the wrapper.
    """
    try:
        params = inspect.signature(func).parameters
    except (ValueError, TypeError):
        return set(), True
    named = {n for n, p in params.items() if p.kind is not inspect.Parameter.VAR_KEYWORD}
    takes_kwargs = any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values())
    return named, takes_kwargs


def _filtered(kwargs: dict, valid: set[str], takes_kwargs: bool) -> dict:
    """Drop what the tool cannot accept (LangGraph passes extras such as
    ``context``); pass everything when the tool accepts ``**kwargs`` or when
    the signature could not be read."""
    if takes_kwargs or not valid:
        return kwargs
    return {k: v for k, v in kwargs.items() if k in valid}


#: Tools that answer with a `mirobody.kernel.tools.Envelope` and are therefore wired as
#: `content_and_artifact`. A name, not a duck-type check, because the decision
#: has to be made at LOAD time: `response_format` is a constructor argument.
_ENVELOPE_TOOLS = frozenset({query.TOOL_NAME, meds.TOOL_NAME, genetics.TOOL_NAME,
                            pharmacogenomics.TOOL_NAME})


def _as_coroutine(func, is_async: bool, injected: dict | None = None):
    """Any tool as one coroutine that drops what it cannot accept (LangGraph
    passes extras such as ``context``). A sync tool, which only a plugin can
    ship (the seven shipped tools are async), runs in a thread, as LangChain
    ran a ``func=`` tool: it must not block the event loop.

    ``injected`` is what the server supplies (``user_info``), written over the
    model's arguments, as `mcp.tool.call_tool` writes it. Bound with
    ``functools.partial`` it was only a default: a plugin's tool loaded for
    account 1 and called with a ``user_info`` naming account 2 ran as account 2
    (2026-12-23, `mirobody/tests/test_tool_caller_identity.py`)."""
    valid, takes_kwargs = _accepted_params(func)

    async def run(**kwargs):
        # Dropped even with nothing to inject: a tool whose `user_info` has no
        # annotation is not marked as needing the caller, and still accepts it.
        kwargs.pop("user_info", None)
        kwargs = {**_filtered(kwargs, valid, takes_kwargs), **(injected or {})}
        if is_async:
            return await func(**kwargs)
        return await asyncio.to_thread(func, **kwargs)

    return run


def _envelope_wrapper(bound_method, user_info: dict, result_note: str = ""):
    """An envelope-returning tool as LangChain's `(text, artifact)` pair.

    `bound_method` is the loaded MCP tool: a bound method of the service
    instance the registry already built, so the same object answers both
    surfaces. The MCP path keeps the plain dict (an MCP client has no artifact
    channel); the split lives here, in the chat adapter.

    Returns `None` when the service does not offer an envelope, so a tool named
    in `_ENVELOPE_TOOLS` that has been reimplemented without one degrades to the
    ordinary string path instead of failing at load.
    """
    service = getattr(bound_method, "__self__", None)
    if service is None or not hasattr(service, "envelope"):
        return None

    from .tools._render import render_compact

    # Which columns the rendering shows is the service's call, not the
    # adapter's: medications name them per view and genetics has one fixed
    # set, while a readings answer derives them from its row shape. A service
    # that says nothing (`columns` absent) gets that derivation.
    columns_of = getattr(service, "columns", None)

    async def wrapper(**kwargs):
        envelope = await service.envelope(user_info, **kwargs)
        text = render_compact(envelope, columns_of(kwargs) if columns_of else None)
        if result_note and envelope.status != "error" and envelope.data:
            text += "\n" + result_note
        return text, envelope

    return wrapper


async def load_global_tools(
    user_id: str,
    allowed_tools: list[str] | None = None,
    disallowed_tools: list[str] | None = None,
    session_id: str = "",
    result_note: str = "",
) -> list[StructuredTool]:
    """
    Load global tools and properly handle async functions.

    Args:
        user_id: whose record the tools read, injected as `user_info`
        session_id: the conversation, so a record tool numbers its rows for citing
        allowed_tools: List of allowed tool names (whitelist)
        disallowed_tools: List of disallowed tool names (blacklist)

    Returns:
        List of LangChain StructuredTool instances
    """
    from mirobody.mcp.tool import get_global_tools

    existing_tools = get_global_tools()

    # Prepare user_info for tools that require authentication
    user_info = {"user_id": user_id, **({"session_id": session_id} if session_id else {})}
    
    # Convert to LangChain tools
    langchain_tools = []
    tool_names = []
    
    if existing_tools:
        for tool_name, tool_info in existing_tools.items():
            try:
                tool_func = tool_info.get("instance")
                tool_description = tool_info.get("description", {})
                requires_auth = tool_info.get("auth", False)
                
                # Check if tool is allowed or disallowed
                if not tool_func:
                    continue
                
                if allowed_tools and tool_name not in allowed_tools:
                    continue

                if disallowed_tools and tool_name in disallowed_tools:
                    continue

                if tool_name in _NATIVE_TOOL_BLOCKLIST:
                    logger.debug(f"Tool {tool_name} blocked — provided by native deepagents middleware")
                    continue

                if tool_name in _MCP_ONLY_TOOLS:
                    continue

                available = tool_info.get("available")
                if callable(available) and not available():
                    continue

                # The loaded function before it is wrapped: the envelope adapter
                # below needs the bound method itself.
                original_func = tool_func

                # The caller is written over the model's arguments, not bound
                # as a default the model can replace (`_as_coroutine`).
                injected = {"user_info": user_info} if requires_auth else None
                tool_func = _as_coroutine(tool_func, inspect.iscoroutinefunction(original_func), injected)
                
                # The MCP schema (enums, bounds, defaults) reaches the chat model
                # as-is (langchain-core accepts a JSON-Schema dict as args_schema).
                # Rebuilding it as `Any | None` fields erased every enum, which is
                # why the model sent `aggregate: none` and a repair middleware had
                # to guess. Only `user_info` is removed: it is injected, not asked.
                args_schema = None
                input_schema = tool_description.get("inputSchema", {})
                if input_schema and "properties" in input_schema:
                    args_schema = mcp_args_schema(input_schema)

                # A tool that answers with a `tools.Envelope` returns
                # `(rendered text, envelope)` and is declared
                # `content_and_artifact`, so LangChain puts the text in the
                # ToolMessage and the envelope in its `artifact`. That is what
                # `RetryGovernanceMiddleware` reads: whether a retry can help is
                # a fact about the call, and parsing it back out of prose a
                # harness may truncate is not a way to know it.
                envelope_tool = False
                if tool_name in _ENVELOPE_TOOLS:
                    wrapped = _envelope_wrapper(original_func, user_info, result_note)
                    if wrapped is not None:
                        tool_func, envelope_tool = wrapped, True

                lc_tool = StructuredTool.from_function(
                    coroutine=tool_func,
                    name=tool_description.get("name", tool_name),
                    description=tool_description.get("description", ""),
                    args_schema=args_schema,
                    **({"response_format": "content_and_artifact"} if envelope_tool else {}),
                )
                
                langchain_tools.append(lc_tool)
                tool_names.append(tool_name)
            except Exception as e:
                logger.warning("Failed to load tool %s: error_type=%s", tool_name, type(e).__name__, exc_info=not is_driver_exception(e))
    
    tool_names_str = ", ".join(tool_names)
    logger.info(f"Loaded {len(langchain_tools)} global tools, tool names: {tool_names_str}")
    return langchain_tools
