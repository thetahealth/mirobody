"""The setup page loads the answering model alone and then the reader, so the
reader fits beside it rather than pushing its experts to system memory."""

from __future__ import annotations

import asyncio
import importlib

import pytest

pytest.importorskip("fastapi")
# The package re-exports the router under the module's own name.
setup = importlib.import_module("mirobody.server.routers.setup_router")
served = importlib.import_module("mirobody.kernel.infra.config.served")

AGENT = ("http://llama:8080/v1", "qwen4-35b-a3b", "k")
OCR = ("http://llama:8080/v1", "glm-ocr", "k")


def test_the_answering_model_is_loaded_first_and_once():
    models = {"agent": "qwen4-35b-a3b", "utils": "qwen4-35b-a3b", "ocr": "glm-ocr"}
    assert setup._load_order(models, "http://a/v1", "http://o/v1", "k", "ko") == [
        ("http://a/v1", "qwen4-35b-a3b", "k"), ("http://o/v1", "glm-ocr", "ko")]
    assert setup._load_order({"agent": "m", "ocr": "m"}, "a", "o", "k", "ko") == [("a", "m", "k")]
    assert setup._load_order({"agent": "", "ocr": "glm-ocr"}, "a", "o", "k", "ko") == [("o", "glm-ocr", "ko")]


def _preload(monkeypatch, statuses, *, accepted=True, held=()):
    events: list[tuple[str, object]] = []
    replies = iter(statuses)
    listings = list(held)

    def load(address, model, key):
        events.append(("load", model))
        return accepted

    def status(address, model, *, api_key=""):
        events.append(("status", reply := next(replies)))
        return reply

    monkeypatch.setattr(setup, "_load", load)
    monkeypatch.setattr(setup, "_unload", lambda address, model, key: events.append(("unload", model)))
    monkeypatch.setattr(setup, "_served", lambda address, key, refused=None: listings.pop(0) if listings else {})
    monkeypatch.setattr(served, "served_status", status)
    monkeypatch.setattr(setup, "_PRELOAD_POLL_SEC", 0)
    asyncio.run(setup._preload([AGENT, OCR]))
    return events


def test_the_reader_waits_until_the_answering_model_has_loaded(monkeypatch):
    events = _preload(monkeypatch, ["unloaded", "loading", "loading", "loaded"])
    assert events == [("load", "qwen4-35b-a3b"), ("status", "unloaded"), ("status", "loading"),
                      ("status", "loading"), ("status", "loaded"), ("load", "glm-ocr")]


def test_a_new_size_loads_alone(monkeypatch):
    # On 2026-12-10 the large size loaded beside GLM-OCR and the size before:
    # 8 layers' experts went to system memory.
    held = [{"minicpm5-15b-a2.5b": "loaded", "glm-ocr": "loaded", "qwen4-35b-a3b": "unloaded"},
            {"minicpm5-15b-a2.5b": "unloading", "glm-ocr": "unloaded", "qwen4-35b-a3b": "unloaded"},
            {"minicpm5-15b-a2.5b": "unloaded", "glm-ocr": "unloaded", "qwen4-35b-a3b": "unloaded"}]
    events = _preload(monkeypatch, ["loaded"], held=held)
    assert events == [("unload", "minicpm5-15b-a2.5b"), ("unload", "glm-ocr"), ("load", "qwen4-35b-a3b"),
                      ("status", "loaded"), ("load", "glm-ocr")]


@pytest.mark.parametrize("held", [{"qwen4-35b-a3b": "loaded", "glm-ocr": "loaded"},  # this size already in
                                  {"glm-ocr": "ready"},  # a server with no router: nothing says loaded
                                  {}])
def test_nothing_is_unloaded_otherwise(monkeypatch, held):
    events = _preload(monkeypatch, ["loaded"], held=[held])
    assert not [e for e in events if e[0] == "unload"]


def test_the_wait_for_an_unload_has_an_end(monkeypatch):
    monkeypatch.setattr(setup, "_UNLOAD_WAIT_SEC", 0.0)
    events = _preload(monkeypatch, ["loaded"], held=[{"glm-ocr": "loaded"}] + [{"glm-ocr": "unloading"}] * 99)
    assert events[:2] == [("unload", "glm-ocr"), ("load", "qwen4-35b-a3b")]


@pytest.mark.parametrize("statuses", [["loading", "unloaded"], ["failed"], [None]])
def test_a_load_that_ended_or_cannot_be_seen_does_not_hold_the_reader(monkeypatch, statuses):
    # A child that ran out of GPU memory goes back to `unloaded`; a server
    # with no router reports no status at all.
    assert _preload(monkeypatch, statuses)[-1] == ("load", "glm-ocr")


def test_a_load_the_router_never_started_is_given_up(monkeypatch):
    monkeypatch.setattr(setup, "_PRELOAD_START_SEC", -1.0)
    assert _preload(monkeypatch, ["unloaded"]) == [("load", "qwen4-35b-a3b"), ("status", "unloaded"),
                                                   ("load", "glm-ocr")]


def test_a_server_without_the_load_call_is_not_waited_on(monkeypatch):
    assert _preload(monkeypatch, [], accepted=False) == [("load", "qwen4-35b-a3b"), ("load", "glm-ocr")]


def test_the_wait_has_an_end(monkeypatch):
    monkeypatch.setattr(setup, "PRELOAD_WAIT_SEC", 0.0)
    assert _preload(monkeypatch, []) == [("load", "qwen4-35b-a3b"), ("load", "glm-ocr")]


def test_a_failure_is_logged_not_raised(monkeypatch):
    def broken(address, model, key):
        raise OSError("refused")

    monkeypatch.setattr(setup, "_load", broken)
    asyncio.run(setup._preload([AGENT, OCR]))
