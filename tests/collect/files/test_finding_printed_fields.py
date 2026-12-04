"""A descriptive finding keeps the fields the report printed (#404): the
opening sentence that names the exam stays in `value_text`, and a labelled
range printed after it (`（基準：正常）`) goes to `ref_text`. Synthetic
strings only; the database writer is mocked."""

from datetime import datetime
from unittest.mock import AsyncMock

import pytest

from mirobody.collect import observations
from mirobody.collect.files.services import indicator_store


def _row(name, value, unit="", method="laboratory"):
    return {"original_indicator": name, "value": value, "unit": unit, "reference_range": "",
            "detection_method": method, "status": "normal", "notes": "", "date_time": ""}


@pytest.mark.parametrize("value,reference_range", [
    pytest.param("異常なし。", "正常", id="missing-opener"),
    pytest.param("上肢動脈超音波。異常なし。（基準：正常）", "", id="attached-range"),
    pytest.param("異常なし。（基準：正常）", "", id="both"),
])
async def test_descriptive_finding_preserves_printed_fields(monkeypatch, value, reference_range):
    ingest = AsyncMock(return_value=observations.Report())
    monkeypatch.setattr(observations, "ingest", ingest)
    monkeypatch.setattr(observations, "user_tz", AsyncMock(return_value="UTC"))
    row = {**_row("上肢動脈超音波", value, method="Imaging"), "reference_range": reference_range}

    await indicator_store.save_indicators_to_db(
        "synthetic-404-user", [row], datetime(2026, 3, 4), "extracted", "synthetic-404.pdf",
        text="上肢動脈超音波。異常なし。（基準：正常）",
    )

    ingest.assert_awaited_once()
    _, drafts, _ = ingest.call_args.args
    draft, = drafts
    assert draft.kind == observations.KIND_FINDING
    assert (draft.value_text, draft.ref_text) == ("上肢動脈超音波。異常なし。", "正常")
    payload_row, = ingest.call_args.kwargs["payload"]
    assert (payload_row["value"], payload_row["reference_range"]) == (value, reference_range)


@pytest.mark.parametrize("text,value,reference_range,expected", [
    pytest.param("上肢動脈超音波。  異常なし。（基準：正常）", "上肢動脈超音波。  異常なし。", "正常",
                 ("上肢動脈超音波。  異常なし。", "正常"), id="intact"),
    pytest.param("上肢動脈超音波。　異常なし。 （基準：正常）\n所見終了", "異常なし。", "",
                 ("上肢動脈超音波。　異常なし。", "正常"), id="source-only-range"),
    pytest.param("", "異常なし。 (Reference range: normal (adult))", "normal (adult)",
                 ("異常なし。", "normal (adult)"), id="duplicate-range-without-source"),
    pytest.param("", "未见异常。（参考值：正常）", "", ("未见异常。", "正常"), id="simplified-label"),
    pytest.param("", "異常なし。 (Reference range: normal)", "",
                 ("異常なし。", "normal"), id="attached-range-without-source"),
    pytest.param("上肢動脈超音波。異常なし。（基準：正常）", "異常なし。（基準：正常）", "別の範囲",
                 ("異常なし。（基準：正常）", "別の範囲"), id="conflicting-range"),
    pytest.param("上肢動脈超音波。異常なし（左側）。", "異常なし（左側）。", "",
                 ("上肢動脈超音波。異常なし（左側）。", ""), id="clinical-parenthesis"),
    pytest.param("", "異常なし（左側）", "", ("異常なし（左側）", ""), id="terminal-clinical-parenthesis"),
    pytest.param("", "異常なし。（基準：正常)", "", ("異常なし。（基準：正常)", ""), id="mismatched-parenthesis"),
    pytest.param("", "異常なし。（基準：）", "", ("異常なし。（基準：）", ""), id="empty-range"),
    pytest.param("", "（基準：正常）", "", ("（基準：正常）", ""), id="empty-finding"),
    pytest.param("上肢動脈超音波。異常なし。（基準：正常）\n下肢動脈超音波。異常なし。", "異常なし。", "",
                 ("異常なし。", ""), id="repeated-body"),
    pytest.param("上肢動脈超音波。\n異常なし。", "異常なし。", "", ("異常なし。", ""), id="separate-heading"),
    pytest.param("両側上肢動脈超音波ドプラ検査。描出された動脈に開存血流を認める。（基準：正常）",
                 "描出された動脈に開存血流を認める。（基準：正常）", "",
                 ("両側上肢動脈超音波ドプラ検査。描出された動脈に開存血流を認める。", "正常"), id="opener-names-exam"),
    pytest.param("心電図検査。異常なし。", "異常なし。", "", ("異常なし。", ""), id="opener-names-other-exam"),
    pytest.param("上肢動脈超音波。異常を認めない。", "異常なし。", "", ("異常なし。", ""), id="nonverbatim-body"),
])
async def test_descriptive_finding_requires_evidence_to_repair_fields(monkeypatch, text, value, reference_range, expected):
    ingest = AsyncMock(return_value=observations.Report())
    monkeypatch.setattr(observations, "ingest", ingest)
    monkeypatch.setattr(observations, "user_tz", AsyncMock(return_value="UTC"))
    row = {**_row("上肢動脈超音波", value, method="Imaging"), "reference_range": reference_range}

    await indicator_store.save_indicators_to_db(
        "synthetic-404-user", [row], datetime(2026, 3, 4), "extracted", "synthetic-404.pdf", text=text,
    )

    _, drafts, _ = ingest.call_args.args
    draft, = drafts
    assert (draft.value_text, draft.ref_text) == expected


async def test_finding_field_repair_does_not_apply_to_measurements(monkeypatch):
    ingest = AsyncMock(return_value=observations.Report())
    monkeypatch.setattr(observations, "ingest", ingest)
    monkeypatch.setattr(observations, "user_tz", AsyncMock(return_value="UTC"))
    row = _row("合成検査", "陰性。（基準：陰性）")

    await indicator_store.save_indicators_to_db(
        "synthetic-404-user", [row], datetime(2026, 3, 4), "extracted", "synthetic-404.pdf",
        text="合成検査。陰性。（基準：陰性）",
    )

    _, drafts, _ = ingest.call_args.args
    draft, = drafts
    assert draft.kind == observations.KIND_MEASUREMENT
    assert (draft.value_text, draft.ref_text) == ("陰性。（基準：陰性）", "")
