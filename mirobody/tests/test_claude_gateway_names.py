"""A Claude model under a gateway's name keeps its limits, and a gateway's
usage is read.

langchain-anthropic finds a model's limits by its exact name and gives a name
it does not know `max_tokens` 4096 and no profile. Through a relay to Bedrock
(2026-12-14) the relay's `claude-sonnet-5-5-th` was sent 4096 where
`claude-sonnet-5-5` is sent 128000, and a long answer stopped at 4096 output
tokens, thinking included, with `stop_reason: max_tokens`.

The same relay's usage names one cache-write lifetime and leaves the other
out, in the last event of every streamed answer and in some whole ones
(`"cache_creation": {"ephemeral_5m_input_tokens": 11731}`). langchain-anthropic
before 1.7.8 added the missing one as None, so every turn of the agent on an
`llm_type: anthropic` entry raised TypeError instead of answering.
"""

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

pytest.importorskip("langchain_anthropic")
from langchain_anthropic import ChatAnthropic

from mirobody.agent.models.clients import _claude_spellings, build_chat_model

KNOWN = "claude-sonnet-5-5"


def _client(model, **entry):
    return build_chat_model({"llm_type": "anthropic", "model": model, "api_key": "K", **entry},
                            alias="m", resolve=lambda name: "test" if name == "K" else None)


def _sent(client):
    return client._get_request_payload([("human", "hi")])["max_tokens"]


@pytest.fixture(scope="module")
def known():
    client = ChatAnthropic(model=KNOWN, api_key="test")
    if not client.profile:
        pytest.skip(f"this langchain-anthropic has no profile for {KNOWN}")
    return client


@pytest.mark.parametrize("name", ["claude-sonnet-5-5-th", "claude-sonnet-5.5-th", "anthropic/claude-sonnet-5-5",
                                  "us.anthropic.claude-sonnet-5-5-v1:0"])
def test_a_gateway_name_is_sent_the_limit_of_the_model_it_names(known, name):
    client = _client(name)
    assert _sent(client) == _sent(known) > 4096
    assert client.profile["max_input_tokens"] == known.profile["max_input_tokens"]
    assert client.model == name, "the gateway is still asked for its own name"


def test_a_name_the_package_knows_is_left_alone(known):
    client = _client(KNOWN)
    assert _sent(client) == _sent(known)
    assert client.profile == known.profile


def test_an_entry_that_states_its_limit_keeps_it(known):
    client = _client("claude-sonnet-5-5-th", max_tokens=6000, profile={"max_input_tokens": 50000})
    assert _sent(client) == 6000
    assert client.profile["max_input_tokens"] == 50000
    assert client.profile["max_output_tokens"] == known.profile["max_output_tokens"]


def test_a_name_with_no_known_model_in_it_changes_nothing():
    client = _client("claude-nosuchfamily-9-th")
    assert _sent(client) == _sent(ChatAnthropic(model="claude-nosuchfamily-9-th", api_key="test"))
    assert not client.profile


@pytest.mark.parametrize("name, spellings", [
    ("claude-fable-5.2-th", ["claude-fable-5-2-th", "claude-fable-5-2", "claude-fable-5"]),
    ("us.anthropic.claude-opus-5-5-v1:0", ["claude-opus-5-5-v1", "claude-opus-5-5", "claude-opus-5"]),
    ("gpt-6-luna", []),
])
def test_the_spellings_tried_stop_at_family_and_generation(name, spellings):
    assert _claude_spellings(name) == spellings


#: What the relay answered on 2026-12-14 for a call that wrote 11,731 tokens to
#: the five-minute cache: no `ephemeral_1h_input_tokens` beside it.
_USAGE = {"input_tokens": 16, "cache_creation_input_tokens": 11731, "cache_read_input_tokens": 0,
          "cache_creation": {"ephemeral_5m_input_tokens": 11731}, "output_tokens": 4}
_MESSAGE = {"id": "msg_1", "type": "message", "role": "assistant", "model": "claude-sonnet-5-5-th",
            "stop_sequence": None}


def _events():
    """The streamed answer, as the relay sent it: both lifetimes when the
    message starts, one when it ends."""
    started = {**_USAGE, "cache_creation": {**_USAGE["cache_creation"], "ephemeral_1h_input_tokens": 0}, "output_tokens": 1}
    yield "message_start", {"message": {**_MESSAGE, "content": [], "stop_reason": None, "usage": started}}
    yield "content_block_start", {"index": 0, "content_block": {"type": "text", "text": ""}}
    yield "content_block_delta", {"index": 0, "delta": {"type": "text_delta", "text": "ok"}}
    yield "content_block_stop", {"index": 0}
    yield "message_delta", {"delta": {"stop_reason": "end_turn", "stop_sequence": None}, "usage": _USAGE}
    yield "message_stop", {}


class _Relay(BaseHTTPRequestHandler):
    def do_POST(self):
        asked = json.loads(self.rfile.read(int(self.headers.get("content-length") or 0)))
        if asked.get("stream"):
            kind = "text/event-stream"
            body = "".join(f"event: {name}\ndata: {json.dumps({'type': name, **data})}\n\n" for name, data in _events())
        else:
            kind = "application/json"
            body = json.dumps({**_MESSAGE, "content": [{"type": "text", "text": "ok"}], "stop_reason": "end_turn",
                               "usage": _USAGE})
        self.send_response(200)
        self.send_header("content-type", kind)
        self.send_header("content-length", str(len(body.encode())))
        self.end_headers()
        self.wfile.write(body.encode())

    def log_message(self, *args):
        pass


@pytest.mark.parametrize("streamed", [True, False])
def test_a_usage_that_names_one_cache_lifetime_is_read(monkeypatch, streamed):
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        monkeypatch.delenv(name, raising=False)
    server = HTTPServer(("127.0.0.1", 0), _Relay)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        client = _client("claude-sonnet-5-5-th", base_url=f"http://127.0.0.1:{server.server_port}", streaming=streamed)
        answer = client.invoke("hi")
    finally:
        server.shutdown()
        server.server_close()
    assert answer.text == "ok"
    assert answer.usage_metadata["input_tokens"] == 16 + 11731
    assert answer.usage_metadata["input_token_details"]["ephemeral_5m_input_tokens"] == 11731
