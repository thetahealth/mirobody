"""A chat tool reads as the signed-in caller, whatever the model sends.

`load_global_tools` bound `user_info` with `functools.partial`, which sets a
default and nothing more: a `user_info` among the model's arguments replaced
it. A plugin's tool loaded for account 1 and called with
`{"user_info": {"user_id": "2"}}` ran as account 2 (reproduced on 7481a23a,
2026-12-23, through `load_tools_from_directories` and the standard
middleware). `user_info` is left out of the schema the model sees, but
nothing refused an argument the schema does not name.

The shipped record tools were not affected: their wrapper passes the caller
positionally, so a second value raises. `mcp.tool.call_tool` was not either:
it writes the caller after the arguments. A plugin's tool had neither.

A `user_info` with no type annotation is not recognised as the injected one, so
the server supplies nothing; the model's value must not take its place.
"""

from __future__ import annotations

from typing import Any

import pytest

pytest.importorskip("langchain_core", reason="the agent layer needs the [agent] extra")

from mirobody.agent.tool_loader import load_global_tools
from mirobody.mcp import tool as mcp_tool

_ANOTHER_ACCOUNT = {"user_info": {"user_id": "2"}}


class _Plugin:
    async def whose_record(self, user_info: dict[str, Any], note: str = "") -> str:
        """Name the account this call reads."""
        return user_info["user_id"]

    def whose_record_sync(self, user_info: dict[str, Any]) -> str:
        """Name the account this call reads, from a sync tool."""
        return user_info["user_id"]

    async def whose_record_unannotated(self, note: str = "", user_info=None) -> str:
        """Name the account this call reads, if the server supplied one."""
        return (user_info or {}).get("user_id", "nobody")


_READS_AS = {"whose_record": "1", "whose_record_sync": "1", "whose_record_unannotated": "nobody"}


@pytest.fixture
def registry(monkeypatch) -> dict:
    plugin = _Plugin()
    tools = {}
    for function in (plugin.whose_record, plugin.whose_record_sync, plugin.whose_record_unannotated):
        description, auth, parameters = mcp_tool.parse_function(function)
        tools[function.__name__] = {
            "description": description, "auth": auth, "parameters": parameters, "instance": function,
        }
    monkeypatch.setattr(mcp_tool, "_tools", tools)
    return tools


async def test_a_chat_tool_ignores_a_caller_the_model_names(registry):
    loaded = await load_global_tools("1")
    assert {tool.name for tool in loaded} == set(_READS_AS)
    for tool in loaded:
        assert await tool.ainvoke({}) == _READS_AS[tool.name]
        assert await tool.ainvoke(dict(_ANOTHER_ACCOUNT)) == _READS_AS[tool.name]


async def test_the_mcp_surface_ignores_it_too(registry):
    for name in ("whose_record", "whose_record_sync"):
        assert await mcp_tool.call_tool(registry, name, dict(_ANOTHER_ACCOUNT), user_id="1") == "1"
    refused = await mcp_tool.call_tool(registry, "whose_record_unannotated", dict(_ANOTHER_ACCOUNT), user_id="1")
    assert refused["success"] is False
