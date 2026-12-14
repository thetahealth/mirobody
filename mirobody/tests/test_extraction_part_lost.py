"""A part of a document whose model call failed is asked again, then reported.

On 2026-12-08 the large local model's extraction of one page ran 377 s before
llama.cpp's router closed the connection ("Failed to read connection", HTTP
500). The call was not repeated, the page's 15 rows were never stored, and the
file read 已处理 with the other pages' readings: nothing told the person part
of the report was missing.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

try:
    import httpx
    import openai

    from mirobody.kernel.infra.config.llm import RouteSpec
    from mirobody.kernel.infra.llm import clients, utils
except ImportError as missing:  # pragma: no cover - the minimal install
    pytest.skip(f"needs the [parse] extra: {missing}", allow_module_level=True)

pytest.importorskip("sqlalchemy")

from mirobody.collect.files.handlers import base
from mirobody.collect.files.services import indicator_extractor
from mirobody.collect.files.services.indicator_extractor import Filed, IndicatorExtractor

_LOCAL = RouteSpec(alias="local-utils", model="qwen4-35b-a3b", api_key_env="", base_url="http://127.0.0.1:18182/v1",
                   base_url_env="LOCAL_BASE_URL")
_SCHEMA = {"type": "json_schema", "json_schema": {"name": "answer", "schema": {"type": "object"}}}
_REQUEST = httpx.Request("POST", "http://127.0.0.1:18182/v1/chat/completions")


def _dropped() -> Exception:
    return openai.InternalServerError("http client error: Failed to read connection",
                                      response=httpx.Response(500, request=_REQUEST), body=None)


def _not_loaded() -> Exception:
    return openai.InternalServerError("model name=qwen4-35b-a3b failed to load",
                                      response=httpx.Response(500, request=_REQUEST), body=None)


class _Answer:
    def __init__(self) -> None:
        message = type("M", (), {"to_dict": lambda self: {"content": '{"ok": true}', "refusal": None}})()
        self.choices = [type("C", (), {"message": message, "finish_reason": "stop"})()]


@pytest.fixture
def endpoint(monkeypatch):
    """A local route whose calls raise each of `failures` in turn, then answer."""
    failures: list[Exception] = []
    calls: list[int] = []

    class Completions:
        async def create(self, **_kwargs):
            calls.append(1)
            if failures:
                raise failures.pop(0)
            return _Answer()

    client = type("Client", (), {"chat": type("Chat", (), {"completions": Completions()})()})()
    monkeypatch.setattr(utils, "_route", lambda *_args, **_kwargs: _LOCAL)
    monkeypatch.setattr(clients.client_manager, "for_spec", lambda _spec: client)
    return failures, calls


@pytest.mark.parametrize(("failure", "attempts", "answered", "call_count"), [
    (_dropped, 2, True, 2),
    (_dropped, 1, False, 1),
    (lambda: openai.APIConnectionError(request=_REQUEST), 2, True, 2),
    # The whole wait is spent; a second would start it again from nothing.
    (lambda: openai.APITimeoutError(request=_REQUEST), 2, False, 1),
    # The router fails to load it the same way the second time.
    (_not_loaded, 2, False, 1),
])
async def test_a_dropped_call_is_asked_once_more_when_the_caller_allows(endpoint, failure, attempts, answered,
                                                                         call_count):
    failures, calls = endpoint
    failures.append(failure())
    answer = await utils.async_get_structured_output([{"role": "user", "content": "x"}], _SCHEMA, attempts=attempts)
    assert (answer == {"ok": True}) is answered
    assert len(calls) == call_count


async def test_a_dropped_call_fails_after_its_second_request(endpoint):
    failures, calls = endpoint
    failures += [_dropped(), _dropped()]
    assert await utils.async_get_structured_output([{"role": "user", "content": "x"}], _SCHEMA, attempts=2) is None
    assert len(calls) == 2


async def test_the_parts_a_model_left_unanswered_are_counted(monkeypatch):
    pages = "\n".join(f"--- page {n} ---\n" + f"Glucose {n} mmol/L\n" * 200 for n in (1, 2, 3))

    async def read_one(text, language, *, remainder=False):
        if "--- page 2 ---" in text:
            return None
        return {"content_type": "medical_report", "content_info": {}, "indicators": []}

    monkeypatch.setattr(IndicatorExtractor, "_llm_extract_one", staticmethod(read_one))
    model = await IndicatorExtractor._llm_extract(pages, "en")
    assert (model.parts, model.unread) == (3, 1)
    assert model.answer is not None


async def test_extraction_asks_a_dropped_page_twice(monkeypatch):
    seen = {}

    async def structured(**kwargs):
        seen.update(kwargs)
        return None

    monkeypatch.setattr("mirobody.kernel.infra.llm.async_get_structured_output", structured)
    monkeypatch.setattr(indicator_extractor, "get_extract_indicators_prompt", lambda language: "prompt")
    await IndicatorExtractor._llm_extract_one("Glucose 5.2 mmol/L", "en")
    assert seen["attempts"] == 2


class _HalfRead:
    """Five rows stored from two of three parts; the third went unanswered."""

    async def probe_report_date(self, text: str) -> str:
        return ""

    async def extract_indicators_from_text(self, text, user_id, file_key, report_date=None, message_id=None):
        rows = [{"original_indicator": "Glucose", "value": "5.2", "unit": "mmol/L"}]
        return Filed(rows, {"indicators": rows, "content_info": {}}, 5,
                     {"report_date": "2026-11-23 00:00:00", "date_source": "extracted"}, 1, 3)


class _Pdf(base.BaseFileHandler):
    def get_type_name(self) -> str:
        return "pdf"


async def test_a_file_with_an_unread_part_is_failed_with_what_was_stored(monkeypatch):
    from mirobody.collect.files.errors import say
    from mirobody.collect.files.services import file_db_service

    async def nothing(*args, **kwargs):
        return None

    async def not_gone(*args, **kwargs):
        return False

    async def upload_day(user_id, probed, *, message_id=None):
        return datetime(2026, 11, 23, tzinfo=UTC), "upload_time"

    monkeypatch.setattr(base, "wait_until_loaded", nothing)
    monkeypatch.setattr(base, "resolve_report_date", upload_day)
    monkeypatch.setattr(base, "resolve_route", lambda surface: _LOCAL)
    monkeypatch.setattr(file_db_service.FileDbService, "rows_ready", staticmethod(nothing))
    monkeypatch.setattr(file_db_service.FileDbService, "gone", staticmethod(not_gone))
    monkeypatch.setattr(file_db_service.FileDbService, "update_file_content", staticmethod(nothing))
    written: dict = {}
    handler = _Pdf(indicator_extractor=_HalfRead())

    async def update(**fields):
        written.update(fields)

    monkeypatch.setattr(handler, "_update_file_indicators", update)
    monkeypatch.setattr(handler, "_push_upload_event", nothing)
    await handler._async_extract_indicators(original_text="Glucose 5.2 mmol/L", user_id=1, file_name="r.pdf",
                                            file_key="web_uploads/r.pdf")
    assert written["indicators_count"] == 5
    assert written["failed_phrases"][0] == {"key": "indicator_extraction_partial",
                                            "params": {"unread": 1, "parts": 3}}
    assert say(written["failed_phrases"], "zh").startswith("文件共 3 部分，模型有 1 部分没有答出来")
    assert written["report"] == {"report_date": "2026-11-23 00:00:00", "date_source": "extracted"}
