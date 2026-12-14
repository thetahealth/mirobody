"""A local model server started with `--api-key` is sent that key (#409).

Found by an external newcomer review (2026-10-07), and on the roadmap until
this change: the Mac and Windows guides run `llama-server` on the host,
where it answers without a key and allows every CORS origin, so any web page
the person opens can call `localhost:8080`, load a 14.5 GB model or unload
the running one. Starting it with `--api-key` refused Mirobody too: the
`local` entries named no key, so chat and extraction sent `Bearer -`, and
the questions that ask the server what it serves (`served.py`, the setup
page, `doctor --probe`) sent no header at all.

The server below answers as llama.cpp's does when started with `--api-key`
(tools/server/server-http.cpp, `middleware_validate_api_key`): 401 on every
path but `/health` unless `Authorization: Bearer <key>` matches.
"""

from __future__ import annotations

import asyncio
import json
import threading
import urllib.error
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

# `mirobody.kernel.infra.config` imports dotenv, which arrives with `[parse]`; on a
# `[test]` install the import below would abort collection of the whole run.
pytest.importorskip("dotenv")

from mirobody.kernel.infra.config import config, llm, served

ROOT = Path(__file__).resolve().parents[2]
KEY = "local-server-key"
LOCAL_ENTRIES = ("local", "local-utils", "local-ocr")
#: A router's rows: the reader still loading, launched with its mmproj, and
#: a text-only answering model it has loaded.
ROWS = [
    {"id": "glm-ocr", "status": {"value": "loading",
                                 "args": ["llama-server", "--ctx-size", "16384", "--mmproj", "glm-ocr-mmproj.gguf"]}},
    {"id": "minicpm5-2b", "status": {"value": "loaded", "args": ["llama-server", "--ctx-size", "32768"]}},
]


class _KeyedServer(BaseHTTPRequestHandler):
    answers = {"/health": {"status": "ok"}, "/props": {"role": "router"}, "/models": {"data": ROWS},
               "/v1/models": {"object": "list", "data": ROWS}, "/models/load": {"success": True},
               "/models/unload": {"success": True}}

    def do_GET(self) -> None:
        self._answer()

    def do_POST(self) -> None:
        self._answer()

    def log_message(self, *args) -> None:
        pass

    def _answer(self) -> None:
        url = urllib.parse.urlsplit(self.path)
        path = url.path
        self.server.seen.append((path, self.headers.get("Authorization")))
        if path not in ("/health", "/v1/health") and self.headers.get("Authorization") != f"Bearer {KEY}":
            self._send(401, {"error": {"message": "Invalid API Key", "type": "authentication_error", "code": 401}})
        elif path == "/props" and url.query:
            # `/props?model=<id>` of a loaded model: what it takes as input.
            self._send(200, {"modalities": {"vision": False}})
        elif path in self.answers:
            self._send(200, self.answers[path])
        else:
            self._send(404, {"error": {"message": "File Not Found", "code": 404}})

    def _send(self, status: int, body: dict) -> None:
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


@pytest.fixture
def server():
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), _KeyedServer)
    httpd.seen = []
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        yield httpd
    finally:
        httpd.shutdown()
        httpd.server_close()


class _ModelsConfig:
    """The shipped local entries and nothing else; no route keys in the file."""

    def __init__(self, providers: dict) -> None:
        self._providers = providers

    def get_agent_settings(self) -> dict:
        return {"providers": self._providers}

    def get(self, key: str, default=None):
        return default


def _shipped_local_entries() -> dict[str, dict]:
    yaml = pytest.importorskip("ruamel.yaml")
    models = yaml.YAML(typ="safe").load((ROOT / "config.llm.yaml").read_text(encoding="utf-8"))["MODELS"]
    return {name: dict(models[name]) for name in LOCAL_ENTRIES}


@pytest.fixture
def local(monkeypatch, server):
    """The shipped local entries pointed at `server`, with no key set yet."""
    base = f"http://127.0.0.1:{server.server_port}/v1"
    monkeypatch.setattr(config, "global_config", lambda: _ModelsConfig(_shipped_local_entries()))
    for name in ("LOCAL_API_KEY", "LOCAL_MODEL", "LOCAL_OCR_MODEL", "DEFAULT_MODEL"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("LOCAL_BASE_URL", base)
    # Another address than LOCAL_BASE_URL, so a key that redirected the
    # entry (`<PREFIX>_BASE_URL`, the vendor-key rule) would show.
    monkeypatch.setenv("LOCAL_OCR_BASE_URL", base.replace("127.0.0.1", "localhost"))
    for cache in ("_cache", "_status_cache", "_context_cache"):
        monkeypatch.setattr(served, cache, {})
    return base


def test_the_shipped_local_entries_name_LOCAL_API_KEY_as_their_server_key():
    for name, entry in _shipped_local_entries().items():
        assert entry.get("server_key") == "LOCAL_API_KEY", name
        assert "api_key" not in entry, f"{name}: an unset api_key would turn the entry off"
    assert "server_key" in llm.KNOWN_ENTRY_KEYS, "unread_entry_keys would call it a misspelling"


def test_an_unset_key_leaves_the_local_entries_on_and_sends_none(local):
    for name in LOCAL_ENTRIES:
        assert llm.entry_ready(llm.model_entries()[name]), name
        spec = llm.resolve_named(name)
        assert spec.routable and spec.key == "", name
    assert llm.keys_present() == []


def test_a_set_key_is_the_bearer_of_every_local_route(local, monkeypatch):
    monkeypatch.setenv("LOCAL_API_KEY", KEY)
    for name in LOCAL_ENTRIES:
        spec = llm.resolve_named(name)
        assert spec.routable and spec.key == KEY, name
    assert llm.resolve_named("local-ocr").base_url == local.replace("127.0.0.1", "localhost")
    assert llm.keys_present() == ["LOCAL_API_KEY"], "doctor prints it as present"


def test_the_extraction_client_is_answered_by_a_keyed_server(local, monkeypatch, server):
    """The SDK client every utility surface uses, against the server itself."""
    openai = pytest.importorskip("openai")
    from mirobody.kernel.infra.llm.clients import AIClientManager

    def listed() -> list[str]:
        async def run() -> list[str]:
            client = AIClientManager().for_spec(llm.resolve_named("local-utils"))
            return [m.id async for m in client.models.list()]

        return asyncio.run(run())

    with pytest.raises(openai.AuthenticationError):
        listed()
    assert server.seen[-1] == ("/v1/models", "Bearer -")
    monkeypatch.setenv("LOCAL_API_KEY", KEY)
    assert listed() == ["glm-ocr", "minicpm5-2b"]


def test_the_chat_client_sends_the_key_and_not_the_field(local, monkeypatch):
    pytest.importorskip("langchain_openai")
    from mirobody.agent.models import clients

    def built():
        entry = llm.model_entries()["local"]
        return clients.build_chat_model(entry, alias="local", resolve=clients.default_resolver)

    assert built().openai_api_key.get_secret_value() == "-"
    monkeypatch.setenv("LOCAL_API_KEY", KEY)
    model = built()
    assert model.openai_api_key.get_secret_value() == KEY
    # ChatOpenAI moves a field it does not know into model_kwargs, which are
    # posted in the body of every request.
    assert "server_key" not in model.model_kwargs


def test_the_server_is_asked_what_it_serves_with_the_key(local, monkeypatch, server):
    """Unanswered, a router still loading a model reads as idle, its context
    as unknown and a text-only model as unsaid, so the entry's
    `supports_image: true` stands: an upload that should wait for the load
    goes ahead, a window is not fitted, and a photo goes to a model that
    cannot read it."""
    ocr, utils = llm.resolve_named("local-ocr"), llm.resolve_named("local-utils")
    assert not served.still_loading(ocr)
    assert served.served_context(ocr.base_url, ocr.model, api_key=ocr.key) is None
    assert served.sees(utils)
    assert all(header is None for path, header in server.seen if path != "/health")

    for cache in ("_cache", "_status_cache", "_context_cache"):
        monkeypatch.setattr(served, cache, {})
    monkeypatch.setenv("LOCAL_API_KEY", KEY)
    ocr, utils = llm.resolve_named("local-ocr"), llm.resolve_named("local-utils")
    assert served.still_loading(ocr)
    assert served.served_context(ocr.base_url, ocr.model, api_key=ocr.key) == 16384
    assert not served.sees(utils)


def _setup_module():
    import importlib

    return importlib.import_module("mirobody.server.routers.setup_router")


def test_the_setup_page_lists_and_loads_with_the_key(local, monkeypatch, server):
    pytest.importorskip("fastapi")
    setup = _setup_module()
    refused: list[str] = []
    assert setup._served(local, "", refused) == {} and refused == [local]

    monkeypatch.setenv("LOCAL_API_KEY", KEY)
    assert setup._served(local, setup._server_key("local")[1]) == {"glm-ocr": "loading", "minicpm5-2b": "loaded"}
    setup._load(local, "glm-ocr", setup._server_key("local-ocr")[1])
    assert server.seen[-1] == ("/models/load", f"Bearer {KEY}")
    assert setup._unload(local, "glm-ocr", setup._server_key("local-ocr")[1])
    assert server.seen[-1] == ("/models/unload", f"Bearer {KEY}")


def _ask_setup_page(monkeypatch, base: str, *, user_id: int) -> dict:
    """`GET /api/setup/local?base_url=<base>` with the right setup token."""
    pytest.importorskip("fastapi")
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    setup = _setup_module()
    monkeypatch.setattr(setup, "_token", "right-token")
    monkeypatch.setattr(setup, "_failures", {})
    app = FastAPI()

    @app.middleware("http")
    async def signed_in(request, call_next):
        request.state.user_id = user_id
        return await call_next(request)

    app.include_router(setup.router)
    return TestClient(app).get("/api/setup/local", params={"base_url": base},
                               headers={"X-Setup-Token": "right-token"}).json()


def test_the_setup_page_names_the_key_a_server_asks_for(local, monkeypatch):
    """"No model server answered. Start it and try again." was what a keyed
    server got: it had answered, and starting it again changes nothing."""
    answer = _ask_setup_page(monkeypatch, local, user_id=7)
    assert answer["code"] == 400
    assert "--api-key" in answer["msg"] and "LOCAL_API_KEY" in answer["msg"] and "Start it" not in answer["msg"]
    monkeypatch.setenv("LOCAL_API_KEY", KEY)
    answer = _ask_setup_page(monkeypatch, local, user_id=7)
    assert answer["code"] == 0
    assert answer["data"]["served"] == [{"id": "glm-ocr", "status": "loading"}, {"id": "minicpm5-2b", "status": "loaded"}]


def test_the_setup_token_alone_sends_no_key_to_an_address_it_names(local, monkeypatch, server):
    """Once a model is set up, saving takes a signed-in session as well as
    the token, so a token copied out of an old log cannot move the app; it
    must not collect the key at a server of its choosing either."""
    monkeypatch.setenv("LOCAL_API_KEY", KEY)
    assert llm.chat_default() == "local"
    answer = _ask_setup_page(monkeypatch, local, user_id=0)
    assert answer["code"] == 401 and "Sign in" in answer["msg"]
    assert all(header != f"Bearer {KEY}" for _, header in server.seen)
    # The first choice takes the token alone, and so does its check.
    monkeypatch.setattr(llm, "chat_default", lambda lookup=None: None)
    assert _ask_setup_page(monkeypatch, local, user_id=0)["code"] == 0
    assert server.seen[-1][1] == f"Bearer {KEY}"


def test_doctor_probe_lists_a_keyed_server(local, monkeypatch):
    pytest.importorskip("langchain_openai")
    from mirobody.agent import probe

    monkeypatch.setenv("UTILS_TEXT_MODEL", "local-utils")
    for name in ("UTILS_VISION_MODEL", "UTILS_OCR_MODEL"):
        monkeypatch.delenv(name, raising=False)
    with pytest.raises(urllib.error.HTTPError):
        asyncio.run(probe._served())
    monkeypatch.setenv("LOCAL_API_KEY", KEY)
    passed, detail = asyncio.run(probe._served())
    assert passed and detail == f"{local} glm-ocr/minicpm5-2b"
