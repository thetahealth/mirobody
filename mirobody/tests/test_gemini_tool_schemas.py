"""A Gemini model on an OpenAI-compatible endpoint is sent tool schemas it accepts (#475).

deepagents' `glob` and `grep` have optional parameters, which Pydantic writes
as `anyOf: [{type: string}, {type: null}]` with no `type` of their own.
Through an OpenAI-compatible gateway, gemini-4-argon, -neon and -hydrogen
refused every agent request carrying them: streaming, which is how the agent
calls, got a bare `400 openai_error`, and the same body sent non-streaming
named the cause ("`glob` functionDeclaration ... schema didn't specify the
schema type field"). gemini-3.8-flash accepted it. Probed again on 2026-12-18
for this change, on the same gateway: the parameter written as `type: string`
+ `nullable: true` was accepted by all four, an `anyOf` with no null member
was accepted as it was, and a null member inside `items` was refused as well.

These tests stop at the request payload; they need no key and no network.
"""

from __future__ import annotations

import json
from copy import deepcopy

import pytest

pytest.importorskip("deepagents", reason="the agent layer needs the [agent] extra")
pytest.importorskip("langchain_openai", reason="the agent layer needs the [agent] extra")

from deepagents.middleware.filesystem import FilesystemMiddleware
from langchain_core.messages import HumanMessage

from mirobody.agent.models.clients import build_chat_model, gemini_tools

NULL = {"type": "null"}


def _payload_tools(model: str, *, llm_type: str = "openai", base_url: str = "https://gateway.invalid/v1") -> list:
    """The `tools` a request to ``model`` carries with every tool deepagents offers bound."""
    entry = {"model": model, "llm_type": llm_type, "base_url": base_url, "api_key": "GATEWAY_KEY"}
    client = build_chat_model(entry, alias="probe", resolve=lambda name: "sk-test" if name == "GATEWAY_KEY" else None)
    bound = client.bind_tools(FilesystemMiddleware().tools)
    payload = client._get_request_payload([HumanMessage("List the .csv files under /data")], **bound.kwargs)
    return payload["tools"]


def _null_anyofs(node, path: str = "$") -> list[str]:
    """Where in ``node`` an `anyOf` lists a null member."""
    found = []
    if isinstance(node, dict):
        members = node.get("anyOf")
        if isinstance(members, list) and NULL in members:
            found.append(path)
        for key, value in node.items():
            found += _null_anyofs(value, f"{path}.{key}")
    elif isinstance(node, list):
        for i, value in enumerate(node):
            found += _null_anyofs(value, f"{path}[{i}]")
    return found


def _parameters(tools: list, name: str) -> dict:
    return next(t["function"]["parameters"] for t in tools if t["function"]["name"] == name)


def test_the_native_tools_still_carry_the_shape_gemini_refuses():
    """The premise: if deepagents stops emitting it, this fix is dead code."""
    assert _null_anyofs(_payload_tools("gpt-6-luna")), "deepagents no longer sends anyOf with a null member"


@pytest.mark.parametrize(("model", "llm_type", "base_url"), [
    ("gemini-4-argon", "openai", "https://gateway.invalid/v1"),
    ("Gemini-4-Hydrogen-th", "openai", "https://gateway.invalid/v1"),
    # `thinking_dialect` answers "openrouter" for this one before it looks at
    # the model, which is why the rewrite is keyed on the model name.
    ("google/gemini-4-neon", "openrouter", "https://openrouter.ai/api/v1"),
])
def test_a_gemini_model_gets_no_null_member_in_any_anyof(model, llm_type, base_url):
    tools = _payload_tools(model, llm_type=llm_type, base_url=base_url)
    assert _null_anyofs(tools) == []
    path = _parameters(tools, "glob")["properties"]["path"]
    assert path["type"] == "string" and path["nullable"] is True
    assert "description" in path and path["default"] is None
    max_count = _parameters(tools, "grep")["properties"]["max_count"]
    assert max_count["type"] == "integer" and max_count["nullable"] is True
    assert {t["function"]["name"] for t in tools} >= {"glob", "grep", "ls", "read_file"}


@pytest.mark.parametrize("model", ["gpt-6-luna", "deepseek-v4-pro", "qwen4-max", "claude-sonnet-5-5"])
def test_any_other_model_gets_the_schema_as_bound(model):
    """`nullable` is not JSON Schema; a model that never refused `anyOf` is not sent it."""
    tools = _payload_tools(model)
    assert _null_anyofs(tools)
    assert "nullable" not in json.dumps(tools)


def _tool(prop: dict) -> dict:
    return {"type": "function", "function": {"name": "t", "parameters": {
        "type": "object", "properties": {"p": prop}}}}


def _rewritten(prop: dict) -> dict:
    return gemini_tools([_tool(prop)])[0]["function"]["parameters"]["properties"]["p"]


@pytest.mark.parametrize(("before", "after"), [
    pytest.param(
        {"anyOf": [{"type": "string"}, NULL], "default": None, "description": "d"},
        {"type": "string", "default": None, "description": "d", "nullable": True},
        id="optional-scalar"),
    pytest.param(
        {"anyOf": [NULL, {"type": "integer", "exclusiveMinimum": 0}]},
        {"type": "integer", "exclusiveMinimum": 0, "nullable": True},
        id="null-listed-first"),
    pytest.param(
        {"anyOf": [{"type": "string"}, {"type": "integer"}, NULL]},
        {"anyOf": [{"type": "string"}, {"type": "integer"}], "nullable": True},
        id="two-types-and-null"),
    pytest.param(
        {"type": "array", "items": {"anyOf": [{"type": "string"}, NULL]}},
        {"type": "array", "items": {"type": "string", "nullable": True}},
        id="inside-items"),
    pytest.param(
        {"type": "object", "properties": {"q": {"anyOf": [{"type": "number"}, NULL]}}},
        {"type": "object", "properties": {"q": {"type": "number", "nullable": True}}},
        id="nested-property"),
    pytest.param(
        {"anyOf": [{"type": "object", "properties": {"k": {"anyOf": [{"type": "string"}, NULL]}}}, NULL],
         "description": "outer"},
        {"type": "object", "properties": {"k": {"type": "string", "nullable": True}},
         "description": "outer", "nullable": True},
        id="optional-object-with-optional-field"),
    pytest.param(
        {"anyOf": [{"type": "string"}, {"type": "integer"}]},
        {"anyOf": [{"type": "string"}, {"type": "integer"}]},
        id="anyof-without-null-is-left"),
    pytest.param(
        {"type": "object", "default": {"anyOf": [{"type": "string"}, NULL]}},
        {"type": "object", "default": {"anyOf": [{"type": "string"}, NULL]}},
        id="data-is-not-a-schema"),
    pytest.param(
        {"type": "object", "properties": {"anyOf": {"type": "string"}}},
        {"type": "object", "properties": {"anyOf": {"type": "string"}}},
        id="a-property-named-anyOf"),
])
def test_the_rewrite(before, after):
    assert _rewritten(before) == after


def test_the_responses_api_shape_is_rewritten_too():
    tool = {"type": "function", "name": "t", "parameters": {
        "type": "object", "properties": {"p": {"anyOf": [{"type": "string"}, NULL]}}}}
    assert gemini_tools([tool])[0]["parameters"]["properties"]["p"] == {"type": "string", "nullable": True}


def test_the_bound_schema_is_not_changed():
    """The payload's copy is rewritten; the tool bound to the model, which the
    next request formats again, keeps what it was given."""
    tools = [_tool({"anyOf": [{"type": "string"}, NULL]}), {"type": "web_search"}]
    before = deepcopy(tools)
    out = gemini_tools(tools)
    assert tools == before
    assert out[1] == {"type": "web_search"}
