"""A descriptive value as the report prints it (#404), and a check-up
summary's restatement of an exam folded into the exam's finding (#403).

Both rules were prompt-only: the extraction prompt asks for `value` exactly as
printed, its range in `reference_range`, and no overall conclusion that
restates an organ. A model is non-deterministic and the next one fails
differently, so the invariants are code. The text here is synthetic."""

from __future__ import annotations

from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest

pytest.importorskip("sqlalchemy")
pytest.importorskip("openai")

from mirobody.collect import observations
from mirobody.collect.files.services import indicator_store
from mirobody.collect.files.services.indicator_store import _fold_verdict_rows, opening_restored, printed_range_apart

PARAGRAPH = "両側上肢動脈超音波ドプラ検査。描出されたすべての動脈に有意な狭窄は認めず、開存血流を認める。"
TEXT = (
    "超音波検査報告書\n"
    f"{PARAGRAPH}（基準：正常）\n"
    "肺機能検査（PFT）：異常を認めません。\n"
    "総合所見\n"
    "肺機能検査（PFT）正常。（基準：正常）\n"
)


def _row(name, value, method="Imaging", ref="", **extra):
    return {"original_indicator": name, "value": value, "unit": "", "reference_range": ref,
            "detection_method": method, "notes": "", "date_time": "", **extra}


# --- #404: the printed range ------------------------------------------------


def test_a_parenthesised_range_leaves_the_value():
    out = printed_range_apart(_row("上肢動脈超音波", "異常なし。（基準：正常）"))
    assert (out["value"], out["reference_range"]) == ("異常なし。", "正常")


@pytest.mark.parametrize(("value", "ref", "expected"), [
    ("No abnormality. (Reference: normal)", "", ("No abnormality.", "normal")),
    ("未见异常（参考范围：阴性）", "", ("未见异常", "阴性")),
    ("5.6（基準：3.9-6.1）", "", ("5.6", "3.9-6.1")),
    # A range already given that says the same: the copy in the value goes.
    ("異常なし。（基準：正常）", "正常", ("異常なし。", "正常")),
    # A range already given that says otherwise: nothing is decided here.
    ("異常なし。（基準：正常）", "異常なし", ("異常なし。（基準：正常）", "異常なし")),
    # No label: a laterality or a method in brackets is the finding's.
    ("結節あり（右）", "", ("結節あり（右）", "")),
    ("Nodule (CT)", "", ("Nodule (CT)", "")),
    # Nothing but the bracket: there is no value to keep.
    ("（基準：正常）", "", ("（基準：正常）", "")),
])
def test_only_a_labelled_range_at_the_end_moves(value, ref, expected):
    out = printed_range_apart(_row("x", value, ref=ref))
    assert (out["value"], out["reference_range"]) == expected


# --- #404: the opening sentence ---------------------------------------------


def test_a_value_that_begins_with_the_row_name_keeps_that_sentence():
    row = _row("上肢動脈超音波", "上肢動脈超音波。異常なし。")
    assert opening_restored(row, "上肢動脈超音波。異常なし。")["value"] == "上肢動脈超音波。異常なし。"


@pytest.mark.parametrize("name", ["上肢動脈超音波", "上肢動脈超音波検査"])
def test_a_dropped_opening_sentence_naming_the_exam_comes_back(name):
    dropped = PARAGRAPH.split("。", 1)[1]
    assert opening_restored(_row(name, dropped), TEXT)["value"] == PARAGRAPH


def test_an_english_opening_sentence_comes_back_with_its_space():
    text = "RENAL ULTRASOUND\nUltrasound of both kidneys. Both kidneys are normal in size.\n"
    out = opening_restored(_row("Kidney ultrasound", "Both kidneys are normal in size."), text)
    assert out["value"] == "Ultrasound of both kidneys. Both kidneys are normal in size."


@pytest.mark.parametrize(("value", "text"), [
    # The sentence before does not name the exam.
    ("描出されたすべての動脈に有意な狭窄は認めず、開存血流を認める。",
     "前回と比較した。描出されたすべての動脈に有意な狭窄は認めず、開存血流を認める。"),
    # The value starts mid-sentence, not after one.
    ("すべての動脈に有意な狭窄は認めず、開存血流を認める。", PARAGRAPH),
    # The value is not in the text at all.
    ("動脈瘤を認める。", PARAGRAPH),
])
def test_nothing_is_given_back_without_a_sentence_naming_the_exam_right_before(value, text):
    assert opening_restored(_row("上肢動脈超音波", value), text)["value"] == value


async def _stored(monkeypatch, rows, text=TEXT):
    ingest = AsyncMock(return_value=observations.Report())
    monkeypatch.setattr(observations, "ingest", ingest)
    monkeypatch.setattr(observations, "user_tz", AsyncMock(return_value="UTC"))
    await indicator_store.save_indicators_to_db(
        "synthetic-normalize-user", rows, datetime(2026, 11, 1), "extracted", "synthetic-checkup.pdf", text=text)
    _, drafts, provenance = ingest.call_args.args
    return [observations.prepare(d, provenance, "synthetic-normalize-user", "UTC",
                                 now=datetime(2026, 12, 1, tzinfo=UTC)) | {"verbatim": d.verbatim} for d in drafts]


async def test_the_issues_reproduction_is_stored_as_printed(monkeypatch):
    """Both drift patterns at once: the opening sentence dropped and the
    range glued on. Stored, the finding is the printed paragraph, its range is
    `正常`, and the document bears it out word for word."""
    dropped = PARAGRAPH.split("。", 1)[1] + "（基準：正常）"
    [row] = await _stored(monkeypatch, [_row("上肢動脈超音波", dropped)])
    assert (row["value_text"], row["ref_text"], row["verbatim"]) == (PARAGRAPH, "正常", True)


# --- #404: cases from #406 ----------------------------------------------------


@pytest.mark.parametrize(("text", "value", "ref", "expected"), [
    pytest.param("上肢動脈超音波。異常なし。（基準：正常）", "異常なし。", "正常",
                 ("上肢動脈超音波。異常なし。", "正常"), id="missing-opener"),
    pytest.param("上肢動脈超音波。異常なし。（基準：正常）", "上肢動脈超音波。異常なし。（基準：正常）", "",
                 ("上肢動脈超音波。異常なし。", "正常"), id="attached-range"),
    pytest.param("上肢動脈超音波。異常なし。（基準：正常）", "異常なし。（基準：正常）", "",
                 ("上肢動脈超音波。異常なし。", "正常"), id="both"),
    pytest.param("上肢動脈超音波。  異常なし。（基準：正常）", "上肢動脈超音波。  異常なし。", "正常",
                 ("上肢動脈超音波。  異常なし。", "正常"), id="intact"),
    # The opener and the range are copied from the text, its spacing too.
    pytest.param("上肢動脈超音波。\u3000異常なし。 （基準：正常）\n所見終了", "異常なし。", "",
                 ("上肢動脈超音波。\u3000異常なし。", "正常"), id="source-only-range"),
    pytest.param("", "異常なし。 (Reference range: normal (adult))", "normal (adult)",
                 ("異常なし。", "normal (adult)"), id="nested-range"),
    pytest.param("", "未見異常。（參考範圍：正常）", "", ("未見異常。", "正常"), id="traditional-label"),
    # A range that disagrees stays where the model put it; the opening
    # sentence is a separate question and still comes back.
    pytest.param("上肢動脈超音波。異常なし。（基準：正常）", "異常なし。（基準：正常）", "別の範囲",
                 ("上肢動脈超音波。異常なし。（基準：正常）", "別の範囲"), id="conflicting-range"),
    pytest.param("上肢動脈超音波。異常なし（左側）。", "異常なし（左側）。", "",
                 ("上肢動脈超音波。異常なし（左側）。", ""), id="clinical-parenthesis"),
    pytest.param("", "異常なし。（基準：正常)", "", ("異常なし。（基準：正常)", ""), id="mismatched-bracket"),
    pytest.param("", "所見（詳細 （基準：正常）", "", ("所見（詳細 （基準：正常）", ""), id="label-inside-open-bracket"),
    pytest.param("", "異常なし。（基準：）", "", ("異常なし。（基準：）", ""), id="empty-range"),
    # A conclusion two exams share says nothing about which one this row is.
    pytest.param("上肢動脈超音波。異常なし。（基準：正常）\n下肢動脈超音波。異常なし。", "異常なし。", "",
                 ("異常なし。", ""), id="printed-twice"),
    # A line of its own may be a heading, not the paragraph's first sentence.
    pytest.param("上肢動脈超音波。\n異常なし。", "異常なし。", "", ("異常なし。", ""), id="separate-line"),
    pytest.param("心電図検査。異常なし。", "異常なし。", "", ("異常なし。", ""), id="opener-names-another-exam"),
    pytest.param("上肢動脈超音波。異常を認めない。", "異常なし。", "", ("異常なし。", ""), id="not-printed"),
])
async def test_a_finding_is_repaired_only_on_the_documents_evidence(monkeypatch, text, value, ref, expected):
    [row] = await _stored(monkeypatch, [_row("上肢動脈超音波", value, ref=ref)], text=text)
    assert (row["value_text"], row["ref_text"]) == expected


# --- #403: a summary's verdict on an exam ------------------------------------


def test_a_summary_verdict_on_an_exam_folds_into_its_finding():
    rows = [_row("肺機能検査（PFT）", "異常を認めません。", panel="総合所見"),
            _row("肺機能検査（PFT）", "正常")]
    [finding] = _fold_verdict_rows(rows)
    assert finding["value"] == "異常を認めません。"
    assert finding["notes"] == "正常"


@pytest.mark.parametrize("summary_name", ["肺機能検査（PFT）", "PFT", "肺機能検査"])
def test_the_verdict_finds_its_exam_under_any_of_its_names(summary_name):
    rows = [_row("肺機能検査（PFT）", "異常を認めません。"),
            _row(summary_name, "正常。（基準：正常）", method="Examination")]
    [finding] = _fold_verdict_rows(rows)
    assert (finding["value"], finding["reference_range"], finding["notes"]) == ("異常を認めません。", "正常", "正常。")


def test_a_genuine_second_finding_stays():
    """`_fold_title_rows`' contract, which this must not regress."""
    rows = [_row("甲状腺", "両葉とも腫大なし。"), _row("甲状腺右葉結節", "5 mm 嚢胞性結節。")]
    assert _fold_verdict_rows(rows) == rows


@pytest.mark.parametrize("rows", [
    # A verdict on an exam no finding describes is the only record of it.
    [_row("心電図", "正常"), _row("肺機能検査", "異常を認めません。")],
    # Two dates are two exams.
    [_row("肺機能検査", "異常を認めません。", date_time="2026-03-01"), _row("肺機能検査", "正常", date_time="2025-03-01")],
    # A number is a reading, not a verdict.
    [_row("肺機能検査", "異常を認めません。"), _row("肺機能検査", "98", method="laboratory")],
    # A lab's qualitative result next to a lab row is not a finding's verdict.
    [_row("尿蛋白", "陰性", method="laboratory"), _row("尿蛋白", "陰性（-）", method="laboratory")],
])
def test_nothing_folds_without_a_finding_of_that_exam_to_fold_into(rows):
    assert _fold_verdict_rows(rows) == rows


async def test_a_two_section_document_stores_one_row_for_the_exam(monkeypatch):
    """#403's integration case: the findings paragraph is stored, once, not
    the summary's `正常`."""
    stored = await _stored(monkeypatch, [
        _row("上肢動脈超音波", PARAGRAPH),
        _row("肺機能検査（PFT）", "異常を認めません。"),
        _row("肺機能検査（PFT）", "正常。（基準：正常）", method="Examination"),
    ])
    pft = [r for r in stored if r["name_text"] == "肺機能検査（PFT）"]
    assert [(r["value_text"], r["ref_text"]) for r in pft] == [("異常を認めません。", "正常")]
    assert len(stored) == 2
