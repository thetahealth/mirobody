"""An argument the MCP call leaves out takes the tool's own default.

`call_tool` started each call from the `{name: None}` allowlist that
`parse_function` builds, so every parameter was passed explicitly and a `None`
replaced the function's default: a tool declared `limit: int = 200` and called
without `limit` ran with `limit=None` and failed on `limit + 1`. Only a
parameter with no default, and a name a declared `input_schema` names behind
`**kwargs`, may still arrive as `None`.
"""

from __future__ import annotations

from typing import Any

import pytest

pytest.importorskip("mcp")

from mirobody.mcp import tool as mcp_tool


class _Plugin:
    def find_rows(self, keyword: str, limit: int = 200) -> dict[str, Any]:
        """Rows whose name contains the keyword, a page at a time.

        Args:
            keyword: Text the row's name must contain.
            limit: Rows per page.
        """
        return {"keyword": keyword, "limit_used": limit}

    def no_default(self, keyword: str, limit: int) -> dict[str, Any]:
        """A parameter with no default still arrives as None when omitted.

        Args:
            keyword: Text the row's name must contain.
            limit: Rows per page.
        """
        return {"keyword": keyword, "limit_used": limit}


class _Contract:
    input_schema = {
        "type": "object",
        "properties": {"keyword": {"type": "string"}, "limit": {"type": "integer"}},
    }

    def declared(self, **kwargs: Any) -> dict[str, Any]:
        """Take the parameters a declared schema names."""
        return dict(kwargs)


def _load(function) -> dict:
    description, auth, parameters = mcp_tool.parse_function(function)
    return {
        "description": description, "auth": auth, "parameters": parameters, "instance": function,
    }


async def test_an_omitted_argument_takes_the_function_default():
    plugin = _Plugin()
    tools = {
        "find_rows": _load(plugin.find_rows),
        "no_default": _load(plugin.no_default),
    }

    left_out = await mcp_tool.call_tool(tools, "find_rows", {"keyword": "ferritin"}, user_id="1")
    assert left_out == {"keyword": "ferritin", "limit_used": 200}

    given = await mcp_tool.call_tool(tools, "find_rows", {"keyword": "ferritin", "limit": 5}, user_id="1")
    assert given == {"keyword": "ferritin", "limit_used": 5}

    # No default of its own: the function still receives None, as before.
    unset = await mcp_tool.call_tool(tools, "no_default", {"keyword": "ferritin"}, user_id="1")
    assert unset == {"keyword": "ferritin", "limit_used": None}


async def test_a_declared_contract_still_seeds_none_for_omitted_names():
    contract = _Contract()
    tools = {"declared": _load(contract.declared)}
    tools["declared"]["parameters"] = dict.fromkeys(contract.input_schema["properties"])

    result = await mcp_tool.call_tool(tools, "declared", {"keyword": "ferritin"}, user_id="1")
    assert result == {"keyword": "ferritin", "limit": None}
