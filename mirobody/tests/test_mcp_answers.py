"""The MCP endpoint's method table and the shape of a tool's answer.

`McpService.mcp_handler` was one 350-line method; it is a request reader, one
method per JSON-RPC method and `_tool_result`. These cases hold the table to
the methods that exist and the result shaping to what clients read.
"""

from __future__ import annotations

import asyncio
import inspect
import json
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
    # Structured content is what the text says, so it is JSON too: a
    # `datetime` left as an object stopped the HTTP response's `json.dumps`.
    ({"success": True, "data": {"at": datetime(2026, 12, 11, 9, 30)}}, '{"at":"2026-12-11T09:30:00"}', False,
     {"at": "2026-12-11T09:30:00"}),
    ({"success": True, "data": [datetime(2026, 12, 11)]}, '["2026-12-11T00:00:00"]', False,
     {"data": ["2026-12-11T00:00:00"]}),
])
def test_a_tool_answer_becomes_text_an_error_flag_and_structured_content(result, text, is_error, structured):
    answer = service._tool_result(result)
    assert answer["content"] == [{"type": "text", "text": text}]
    assert answer["isError"] is is_error
    assert answer.get("structuredContent") == structured


def test_a_dict_with_more_than_data_goes_out_whole():
    """A tool's `data` is the whole answer only in the `{"success", "data"}`
    wrapper. With `status`, `next_cursor` or `assumptions` beside it, the
    client read `data` alone: a partial page as complete, and an empty `data`
    with its reason as `[]`."""
    answer = {"status": "partial", "data": [{"name": "ferritin"}], "assumptions": ["1 of 3 rows shown"],
              "next_cursor": "o:1"}
    result = service._tool_result(answer)
    assert result["isError"] is False
    assert result["structuredContent"] == answer
    assert json.loads(result["content"][0]["text"]) == answer

    empty = service._tool_result({"status": "empty", "data": [], "assumptions": ["no genetic rows"]})
    assert json.loads(empty["content"][0]["text"]) == {"status": "empty", "data": [], "assumptions": ["no genetic rows"]}


def test_a_tool_answer_with_a_datetime_reaches_the_client_as_json():
    from mirobody.kernel.infra.http import jsonrpc_result

    response = jsonrpc_result(id=1, result=service._tool_result({"success": True, "data": {"at": datetime(2026, 12, 11)}}),
                              method="tools/call", disable_log=True)
    body = json.loads(response.body)
    assert body["result"]["structuredContent"] == {"at": "2026-12-11T00:00:00"}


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


def test_a_tool_list_asks_each_data_question_once(monkeypatch):
    """The two genotype tools hide on one probe; a list asked it twice, four
    queries for three questions. A failed probe still hides nothing."""
    from mirobody.kernel import infra

    asked: list[str] = []

    async def execute_query(sql, params, log_sql=True):
        asked.append(sql)
        if "v_observation" in sql:
            raise RuntimeError("the database is down")
        return [] if "th_genotype_set" in sql else [{"?column?": 1}]

    monkeypatch.setattr(infra, "execute_query", execute_query)
    svc = service.McpService.__new__(service.McpService)
    svc._callable = {name: {} for name in service.McpService._DATA_GATED}

    hidden = asyncio.run(svc._data_gated_tools("1"))

    assert hidden == {"query_genetic_data", "query_pharmacogenomics"}
    assert len(asked) == len(set(asked)) == 3
