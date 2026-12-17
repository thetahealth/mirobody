"""The upload socket: who may open it, which connection it attaches to, what
each message does, and when it closes for idleness.

Nothing drove `websocket_upload_health_report` but a real upload: the HTTP
middleware never runs for a WebSocket, so the handler checks the token and
the second factor itself, and none of that had a test. These cases drive it
with a socket and an upload manager that record what was asked of them.
"""

from __future__ import annotations

import asyncio
import importlib
import json

import pytest

pytest.importorskip("fastapi", reason="the server layer needs the [app] extra")

from fastapi import HTTPException, WebSocketDisconnect
from fastapi.websockets import WebSocketState

from mirobody.kernel.req_ctx import get_req_ctx

# By its dotted name: `routers.file_router` is the APIRouter the package
# exports under the module's own name.
file_router = importlib.import_module("mirobody.server.routers.file_router")


class _Socket:
    """What the handler needs of a WebSocket. `incoming` is what the client
    sends, in order: a string is a message, an exception is raised to the
    read (`TimeoutError` is thirty quiet seconds), and the end of the list is
    the client leaving."""

    def __init__(self, incoming=(), headers=None):
        self.incoming = list(incoming)
        self.headers = headers or {}
        self.app = type("App", (), {"state": type("State", (), {})()})()
        self.client_state = WebSocketState.CONNECTED
        self.sent, self.closed = [], []

    async def accept(self):
        pass

    async def receive_text(self):
        item = self.incoming.pop(0) if self.incoming else WebSocketDisconnect()
        if isinstance(item, BaseException):
            raise item
        return item

    async def send_text(self, text):
        self.sent.append(json.loads(text))

    async def close(self, code=1000, reason=""):
        self.closed.append((code, reason))


class _Manager:
    def __init__(self, uploading=False):
        self.calls, self.uploading = [], uploading

    async def connect(self, websocket, connection_id):
        self.calls.append(("connect", connection_id))

    async def disconnect(self, connection_id, websocket=None):
        self.calls.append(("disconnect", connection_id))

    def is_current(self, connection_id, websocket):
        return True

    async def _upload(self, step, connection_id, message):
        if message.get("fails"):
            raise RuntimeError("the store is down")
        self.calls.append((step, connection_id, message["_real_user_id"], get_req_ctx("language")))

    async def handle_upload_start(self, connection_id, message):
        await self._upload("start", connection_id, message)

    async def handle_file_chunk(self, connection_id, message):
        await self._upload("chunk", connection_id, message)

    async def handle_upload_end(self, connection_id, message):
        await self._upload("end", connection_id, message)

    async def get_upload_status(self, connection_id, message_id, user_id):
        return {"type": "status", "messageId": message_id, "user_id": user_id}

    async def send_message(self, connection_id, message):
        self.calls.append(("send", connection_id, message))

    def has_active_uploads(self, connection_id):
        return self.uploading

    def get_active_uploads_count(self, connection_id):
        return int(self.uploading)


def _run(monkeypatch, socket, *, caller=("7", {}), second_factor_missing=False, connection_id=None,
         manager=None):
    """Open the socket as `caller`, which is what the token check returns or
    the exception it raises, and return the manager's calls."""
    manager = manager or _Manager()

    async def verify(token):
        if isinstance(caller, BaseException):
            raise caller
        return caller

    async def lacks(user_id, claims, rule):
        return second_factor_missing

    monkeypatch.setattr(file_router, "verify_token_claims", verify)
    monkeypatch.setattr(file_router, "lacks_second_factor", lacks)
    monkeypatch.setattr(file_router, "websocket_file_upload_manager", manager)
    asyncio.run(file_router.websocket_upload_health_report(socket, token="t", connectionId=connection_id))
    return manager.calls


@pytest.mark.parametrize("caller, reason", [
    (HTTPException(status_code=401), "Token verification failed"),
    (RuntimeError("the key store is down"), "Token verification failed"),
    ((None, {}), "Invalid token"),
])
def test_a_token_that_names_no_account_closes_the_socket_before_it_connects(monkeypatch, caller, reason):
    socket = _Socket()
    assert _run(monkeypatch, socket, caller=caller) == []
    assert socket.closed == [(1008, reason)]


def test_an_account_that_needs_a_second_factor_is_not_connected_without_it(monkeypatch):
    socket = _Socket()
    assert _run(monkeypatch, socket, second_factor_missing=True) == []
    assert socket.closed == [(1008, "Second factor required")]


@pytest.mark.parametrize("claimed, used", [
    (None, "7"),
    ("7", "7"),
    ("7_tab2", "7_tab2"),
    # Another account's prefix is not this caller's connection to attach to.
    ("8_tab2", "7"),
    ("70_tab2", "7"),
])
def test_a_connection_id_is_the_callers_own_or_their_account_id(monkeypatch, claimed, used):
    assert _run(monkeypatch, _Socket(), connection_id=claimed) == [("connect", used), ("disconnect", used)]


def test_each_upload_message_goes_to_its_handler_as_the_account_that_opened_the_socket(monkeypatch):
    socket = _Socket([json.dumps({"type": kind, "_real_user_id": "8"})
                      for kind in ("upload_start", "upload_chunk", "upload_end")],
                     headers={"accept-language": "zh-CN"})
    assert _run(monkeypatch, socket, connection_id="7_tab2") == [
        ("connect", "7_tab2"),
        ("start", "7_tab2", "7", "zh-CN"), ("chunk", "7_tab2", "7", "zh-CN"), ("end", "7_tab2", "7", "zh-CN"),
        ("disconnect", "7_tab2"),
    ]


def test_an_upload_message_is_answered_in_the_language_it_states(monkeypatch):
    socket = _Socket([json.dumps({"type": "upload_start", "language": "ja"}), json.dumps({"type": "upload_end"})],
                     headers={"accept-language": "zh-CN"})
    assert _run(monkeypatch, socket)[1:3] == [("start", "7", "7", "ja"), ("end", "7", "7", "zh-CN")]


def test_a_ping_a_status_question_and_what_is_neither(monkeypatch):
    socket = _Socket([
        json.dumps({"type": "ping"}),
        json.dumps({"type": "get_status", "messageId": "m1"}),
        json.dumps({"type": "get_status"}),
        json.dumps({"type": "drop_table"}),
        "{not json",
    ])
    assert _run(monkeypatch, socket) == [
        ("connect", "7"),
        ("send", "7", {"type": "status", "messageId": "m1", "user_id": "7"}),
        ("send", "7", {"type": "error", "message": "Invalid JSON message format"}),
        ("disconnect", "7"),
    ]
    assert [message["type"] for message in socket.sent] == ["pong"]
    assert socket.closed == []


def test_a_message_whose_handler_fails_ends_the_connection(monkeypatch):
    socket = _Socket([json.dumps({"type": "upload_start", "fails": True}), json.dumps({"type": "upload_end"})])
    assert _run(monkeypatch, socket) == [("connect", "7"), ("disconnect", "7")]


def test_a_quiet_socket_is_kept_until_its_limit_and_then_told_and_closed(monkeypatch):
    # Thirty quiet seconds are under the limit: the socket stays, and the
    # message after them is handled.
    socket = _Socket([TimeoutError(), json.dumps({"type": "upload_end"})])
    assert _run(monkeypatch, socket) == [("connect", "7"), ("end", "7", "7", None), ("disconnect", "7")]
    assert socket.closed == []

    monkeypatch.setattr(file_router, "WEBSOCKET_IDLE_TIMEOUT", 0)
    socket = _Socket([TimeoutError(), json.dumps({"type": "upload_end"})])
    calls = _run(monkeypatch, socket)
    assert [call[0] for call in calls] == ["connect", "send", "disconnect"]
    notice = calls[1][2]
    assert (notice["type"], notice["timeout_type"], notice["active_uploads_count"]) == ("connection_timeout", "idle", 0)
    assert socket.closed == [(1000, "Idle timeout")]


def test_a_socket_with_an_upload_in_flight_gets_the_longer_limit(monkeypatch):
    monkeypatch.setattr(file_router, "WEBSOCKET_IDLE_TIMEOUT", 0)
    socket = _Socket([TimeoutError()])
    assert _run(monkeypatch, socket, manager=_Manager(uploading=True)) == [("connect", "7"), ("disconnect", "7")]
    assert socket.closed == []

    monkeypatch.setattr(file_router, "WEBSOCKET_UPLOAD_TIMEOUT", 0)
    socket = _Socket([TimeoutError()])
    calls = _run(monkeypatch, socket, manager=_Manager(uploading=True))
    assert (calls[1][2]["timeout_type"], calls[1][2]["active_uploads_count"]) == ("upload", 1)
    assert socket.closed == [(1000, "Idle timeout")]


def test_an_old_sockets_exit_leaves_the_tabs_new_socket_and_its_upload():
    """A tab that reconnects under its connection id replaces the old socket;
    the old socket's exit then cleared the new one's mapping and its upload
    in flight, and the new socket's progress went nowhere."""
    from mirobody.collect.files.file_upload_manager import WebSocketFileUploadManager

    manager = WebSocketFileUploadManager()
    old, new = _Socket(), _Socket()
    manager.active_connections["7_tab"] = new
    manager.upload_sessions["m1"] = {"user_id": "7", "connection_id": "7_tab", "status": "uploading"}

    asyncio.run(manager.disconnect("7_tab", old))
    assert manager.active_connections["7_tab"] is new and "m1" in manager.upload_sessions

    asyncio.run(manager.disconnect("7_tab", new))
    assert "7_tab" not in manager.active_connections and not manager.upload_sessions


@pytest.mark.parametrize("event", ["end", "timeout"])
def test_an_old_socket_neither_ends_nor_times_out_the_tabs_new_upload(monkeypatch, event):
    """The old socket of a reconnected tab was left open and still heard: its
    late `upload_end` for the same messageId failed the new socket's upload,
    and its timeout notice was sent to the new socket. It is closed when the
    new one connects, and what it still reads changes nothing."""
    from unittest.mock import AsyncMock

    from mirobody.collect.files.file_upload_manager import WebSocketFileUploadManager

    monkeypatch.setattr("mirobody.collect.files.services.upload_state.register", AsyncMock())
    manager = WebSocketFileUploadManager()
    monkeypatch.setattr(file_router, "websocket_file_upload_manager", manager)
    old, new = _Socket(), _Socket()
    start = {"type": "upload_start", "messageId": "m1", "files": [{"filename": "a.txt"}]}

    async def run():
        await manager.connect(old, "7_tab")
        await manager.connect(new, "7_tab")
        await file_router._handle(new, "7_tab", "7", {}, json.dumps(start))
        if event == "end":
            await file_router._handle(old, "7_tab", "7", {}, json.dumps({"type": "upload_end", "messageId": "m1"}))
        else:
            assert await file_router._closed_for_quiet(old, "7_tab", "7", 10 ** 6)
        await manager.disconnect("7_tab", old)

    asyncio.run(run())
    assert old.closed and old.closed[0] == (1000, "Replaced by a new connection")
    assert manager.active_connections["7_tab"] is new
    assert manager.upload_sessions["m1"]["status"] == "uploading"
    assert [m["type"] for m in new.sent] == ["connection_established", "upload_start_confirmed"]


@pytest.mark.parametrize("held_at", ["file_progress", "file_received"])
def test_a_tab_that_resends_its_last_chunk_after_reconnecting_starts_one_job(monkeypatch, held_at):
    """The old socket's handler waited on a notice of the last chunk; the tab
    reconnected and sent that chunk again. The new handler found the file
    complete and started processing, and the old one, resuming, found it
    complete too and started it a second time."""
    from unittest.mock import AsyncMock

    from mirobody.collect.files.file_upload_manager import WebSocketFileUploadManager

    monkeypatch.setattr("mirobody.collect.files.services.upload_state.register", AsyncMock())
    manager = WebSocketFileUploadManager()
    manager.process_files_async = AsyncMock()
    monkeypatch.setattr(file_router, "websocket_file_upload_manager", manager)
    start = {"type": "upload_start", "messageId": "m1", "files": [{"filename": "a.txt"}]}
    chunk = {"type": "upload_chunk", "messageId": "m1", "filename": "a.txt", "chunk": "YQ==",
             "totalChunks": 1, "chunkIndex": 0}

    async def run():
        held, resume = asyncio.Event(), asyncio.Event()

        class _Held(_Socket):
            async def send_text(self, text):
                await super().send_text(text)
                if self.sent[-1]["type"] == held_at:
                    held.set()
                    await resume.wait()

        old, new = _Held(), _Socket()

        async def send(socket, message):
            await file_router._handle(socket, "7_tab", "7", {}, json.dumps(message))

        await manager.connect(old, "7_tab")
        await send(old, start)
        first = asyncio.create_task(send(old, chunk))
        await held.wait()
        await manager.connect(new, "7_tab")
        await send(new, start)
        await send(new, chunk)
        resume.set()
        await first
        await send(new, {"type": "upload_end", "messageId": "m1"})

    asyncio.run(run())
    assert [c.args[1] for c in manager.process_files_async.call_args_list] == ["m1"]
