"""The MCP endpoint's method table and the shape of a tool's answer.

`McpService.mcp_handler` was one 350-line method; it is a request reader, one
method per JSON-RPC method and `_tool_result`. These cases hold the table to
the methods that exist and the result shaping to what clients read.
"""

from __future__ import annotations

import asyncio
import inspect
from datetime import datetime

import pytest

pytest.importorskip("mcp")

from mirobody.mcp import service


def test_every_method_in_the_table_is_answered_by_a_coroutine_of_the_service():
    assert set(service._ANSWERS) == {"tools/list", "tools/call", "initialize", "server/discover", "ping"}
    for name in service._ANSWERS.values():
        assert inspect.iscoroutinefunction(getattr(service.McpService, name)), name


@pytest.mark.parametrize("result, text, is_error, structured", [
    ({"success": True, "data": {"a": 1}}, '{"a":1}', False, {"a": 1}),
    ({"success": True, "data": [1, 2]}, "[1,2]", False, {"data": [1, 2]}),
    # Prose is sent as itself, not as a JSON string of it.
    ({"success": True, "data": "plain words"}, "plain words", False, None),
    ({"success": False, "error": "nope"}, "nope", True, None),
    # A record tool's envelope says `status`, not `success`.
    ({"status": "error", "message": "denied"}, '{"status":"error","message":"denied"}', True, None),
    ({"rows": 3}, '{"rows":3}', False, {"rows": 3}),
    ({"success": True, "data": {"at": datetime(2026, 12, 11, 9, 30)}}, '{"at":"2026-12-11T09:30:00"}', False,
     {"at": datetime(2026, 12, 11, 9, 30)}),
])
def test_a_tool_answer_becomes_text_an_error_flag_and_structured_content(result, text, is_error, structured):
    answer = service._tool_result(result)
    assert answer["content"] == [{"type": "text", "text": text}]
    assert answer["isError"] is is_error
    assert answer.get("structuredContent") == structured


def test_a_method_outside_the_table_is_not_found_and_does_not_log_its_name(monkeypatch):
    logged = []
    monkeypatch.setattr(service, "jsonrpc_error", lambda **kwargs: logged.append(kwargs) or "refused")

    class Request:
        method = "POST"
        path_params: dict = {}
        headers: dict = {}

        async def body(self):
            return b'{"jsonrpc": "2.0", "id": 3, "method": "prompts/list"}'

    svc = service.McpService.__new__(service.McpService)
    assert asyncio.run(svc.mcp_handler(Request())) == "refused"
    assert (logged[0]["code"], logged[0]["method"]) == (service.CODE_METHOD_NOT_FOUND, "")
