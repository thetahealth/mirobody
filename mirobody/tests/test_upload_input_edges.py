"""Three inputs an upload path took without complaint and handled wrongly.

Found by replaying the same requests against two servers before 1.6.6
(2026-12-15): a negative page size answered 500, a chunk that was not base64
became a 0-byte file "received successfully", and a model-written name with a
unit in it ("2.1mIU/L") reached the agent's `/library` as `L.txt`.
"""

from __future__ import annotations

import asyncio
import base64
import importlib

import pytest

pytest.importorskip("fastapi", reason="the server layer needs the [app] extra")

from fastapi import FastAPI
from starlette.testclient import TestClient

from mirobody.agent.filesystem.naming import safe_basename
from mirobody.collect.files.file_upload_manager import WebSocketFileUploadManager
from mirobody.kernel.file_types import with_extension
from mirobody.server.auth import verify_token

file_router = importlib.import_module("mirobody.server.routers.file_router")


# -- the file list's page bounds -------------------------------------------------


def _listing(monkeypatch):
    calls = []

    async def listed(**kwargs):
        calls.append(kwargs)
        return {"files": [], "total": 0, "limit": kwargs["limit"], "offset": kwargs["offset"]}

    async def subject_for(caller, target):
        return target or caller

    monkeypatch.setattr(file_router, "get_uploaded_files_paginated", listed)
    monkeypatch.setattr(file_router, "subject_for", subject_for)
    app = FastAPI()
    app.include_router(file_router.router)
    app.dependency_overrides[verify_token] = lambda: "7"
    return TestClient(app), calls


@pytest.mark.parametrize("query", ["limit=-1", "offset=-1", "limit=-5&offset=-5"])
def test_a_negative_page_bound_is_refused_before_the_query(monkeypatch, query):
    client, calls = _listing(monkeypatch)
    response = client.get(f"/api/v1/data/uploaded-files?{query}")
    assert response.status_code == 422
    assert calls == []


@pytest.mark.parametrize("query, limit, offset", [("", 100, 0), ("limit=20&offset=40", 20, 40), ("limit=0", 0, 0)])
def test_the_pages_the_web_client_asks_for_are_unchanged(monkeypatch, query, limit, offset):
    client, calls = _listing(monkeypatch)
    response = client.get(f"/api/v1/data/uploaded-files?{query}")
    assert response.status_code == 200 and response.json()["code"] == 0
    assert calls[0]["limit"] == limit and calls[0]["offset"] == offset


# -- a chunk is base64 or it is refused --------------------------------------------


def _manager():
    manager = WebSocketFileUploadManager()
    manager.upload_sessions["m1"] = {"user_id": "1", "connection_id": "1_tab", "status": "uploading",
                                     "uploaded_files": []}
    sent = []

    async def send_message(connection_id, message):
        sent.append(message)

    manager.send_message = send_message
    return manager, sent


def _chunk(manager, chunk, filename="a.txt"):
    return asyncio.run(manager.handle_file_chunk("1_tab", {
        "messageId": "m1", "filename": filename, "chunk": chunk, "chunkIndex": 0, "totalChunks": 1,
        "_real_user_id": "1"}))


@pytest.mark.parametrize("chunk", ["%%%", "TFDMIDMuMQ==!", "TFDM\nIDMuMQ==", "data:text/plain;base64,TFDM"])
def test_a_chunk_that_is_not_base64_is_refused(chunk):
    manager, sent = _manager()
    assert _chunk(manager, chunk) is False
    assert sent[-1]["type"] == "upload_error" and sent[-1]["message"] == "Failed to decode file data"
    assert manager.upload_sessions["m1"]["uploaded_files"] == []


def test_a_base64_chunk_and_an_empty_files_chunk_are_received():
    manager, sent = _manager()
    _chunk(manager, base64.b64encode(b"LDL 3.1 mmol/L\n").decode())
    _chunk(manager, "", filename="empty.txt")
    received = {f["filename"]: f["content"] for f in manager.upload_sessions["m1"]["uploaded_files"]}
    assert received == {"a.txt": b"LDL 3.1 mmol/L\n", "empty.txt": b""}
    assert not [m for m in sent if m["type"] == "upload_error"]


def test_an_upload_whose_chunk_failed_does_not_end_completed():
    """The client sends `upload_end` after its last chunk whatever happened
    to it: a refused chunk, then the end, was confirmed "completed" with
    nothing received and nothing processed."""
    manager, sent = _manager()
    assert _chunk(manager, "%%%") is False
    assert asyncio.run(manager.handle_upload_end("1_tab", {"messageId": "m1", "_real_user_id": "1"})) is False
    assert (sent[-1]["type"], sent[-1]["status"], sent[-1]["message"]) == (
        "upload_end_response", "error", "File upload incomplete")
    assert manager.upload_sessions["m1"]["status"] == "failed"


def test_the_end_of_an_upload_leaves_its_processing_status_alone():
    manager, sent = _manager()
    manager.upload_sessions["m1"].update(status="processing", processing_started=True)
    assert asyncio.run(manager.handle_upload_end("1_tab", {"messageId": "m1", "_real_user_id": "1"})) is True
    assert (sent[-1]["type"], sent[-1]["status"]) == ("upload_end_response", "completed")
    assert manager.upload_sessions["m1"]["status"] == "processing"


# -- a generated name is one path segment --------------------------------------------


@pytest.mark.parametrize("generated, extension, named", [
    ("TSH检验结果_2.1mIU/L", ".txt", "TSH检验结果_2.1mIU-L.txt"),
    ("2026/12/15_血常规.pdf", ".pdf", "2026-12-15_血常规.pdf"),
    ("Glucose 5.4 mmol\\L", ".png", "Glucose 5.4 mmol-L.png"),
    ("2026-11-02_体检报告_摘要.ext", ".pdf", "2026-11-02_体检报告_摘要.pdf"),
    ("  ", ".pdf", ""),
])
def test_a_generated_name_keeps_its_words_and_loses_its_separators(generated, extension, named):
    assert with_extension(generated, extension) == named


def test_the_library_lists_a_generated_name_whole():
    name = with_extension("TSH检验结果_2.1mIU/L", ".txt")
    assert safe_basename(name) == name
