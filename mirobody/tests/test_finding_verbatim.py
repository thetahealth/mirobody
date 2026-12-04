"""A finding's text, checked word for word against its document (#402), and
the verdict read back beside it (#405).

A descriptive value (imaging, ECG, pulmonary function) was stored exactly as
the extraction model wrote it and nothing compared it with the page: a
rewritten word or a near-shape character (`開存` for `閉存`) landed silently,
and the read side quoted the model's transcription as the report's words.
The text here is synthetic."""

from __future__ import annotations

from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest

pytest.importorskip("sqlalchemy")
pytest.importorskip("openai")

from mirobody.agent.tools._render import render_compact
from mirobody.agent.tools.health_indicators_service import _envelope_for
from mirobody.collect import observations
from mirobody.collect.files.services import indicator_store
from mirobody.kernel import query

PARAGRAPH = (
    "両側上肢動脈超音波ドプラ検査。描出されたすべての動脈に有意な狭窄や閉塞は認めず、"
    "左右の鎖骨下動脈、腋窩動脈、上腕動脈、橈骨動脈、尺骨動脈のいずれにおいても三相性の波形を呈する"
    "開存血流を認める。血管壁に明らかなプラークや石灰化は指摘できない。動脈瘤や解離を疑う所見もなく、"
    "前回検査と比較して著変を認めない。"
)
# The page as a text layer prints it: wrapped mid-sentence, with a heading
# and a lab line around it.
TEXT = (
    "超音波検査報告書\n"
    + PARAGRAPH[:40] + "\n" + PARAGRAPH[40:] + "\n"
    + "甲状腺：右葉に5 mmの結節を認める。\n"
    + "空腹時血糖 98 mg/dL (70-109)\n"
)
CHANGED = PARAGRAPH.replace("開存", "閉存")
ABSENT = "左右の総頸動脈に軽度の内膜中膜複合体肥厚を認めるが、有意な狭窄はなく、血流速度は正常範囲内である。" * 3


def test_the_issues_three_cases():
    """#402's unit cases: a long value that differs in one word, the same value
    printed, and one absent from the text; the first and last were None
    ("cannot say"), which the caller read as "not wrong"."""
    check = indicator_store.text_bears_out(TEXT)
    assert len(PARAGRAPH) > 150
    assert check(CHANGED) is False
    assert check(PARAGRAPH) is True
    assert check(ABSENT) is False


@pytest.mark.parametrize(("value", "expected"), [
    # Spacing, line wrapping and full-width punctuation are layout, not words.
    (PARAGRAPH.replace("。", ". ").replace("、", ", "), True),
    ("甲状腺:右葉に5mmの結節を認める", True),
    # A finding folded from two rows (`_fold_title_rows`) holds two passages.
    (PARAGRAPH[:15] + "\n甲状腺：右葉に5 mmの結節を認める。", True),
    (PARAGRAPH[:15] + "\n甲状腺：右葉に5 mmの腫瘤を認める。", False),
    # One near-shape character changes what the report says.
    ("甲状腺：右葉に5 mmの結節を認めない。", False),
    # A finding with a number is checked by its words, not only its number:
    # 5 mm is printed, "左葉" is not.
    ("甲状腺：左葉に5 mmの結節を認める。", False),
    ("", None),
    ("。、", None),
])
def test_text_holds_compares_words_not_layout(value, expected):
    assert indicator_store.text_holds(TEXT)(value) is expected


def test_no_text_checks_nothing():
    assert indicator_store.text_holds("")(PARAGRAPH) is None


async def _drafts(monkeypatch, rows, text=TEXT):
    ingest = AsyncMock(return_value=observations.Report())
    monkeypatch.setattr(observations, "ingest", ingest)
    monkeypatch.setattr(observations, "user_tz", AsyncMock(return_value="UTC"))
    await indicator_store.save_indicators_to_db(
        "synthetic-verbatim-user", rows, datetime(2026, 11, 1), "extracted", "synthetic-verbatim.pdf", text=text)
    _, drafts, provenance = ingest.call_args.args
    return [(d, observations.prepare(d, provenance, "synthetic-verbatim-user", "UTC",
                                     now=datetime(2026, 12, 1, tzinfo=UTC))) for d in drafts]


def _row(name, value, method, unit=""):
    return {"original_indicator": name, "value": value, "unit": unit, "reference_range": "",
            "detection_method": method, "notes": "", "date_time": ""}


async def test_a_findings_verdict_rides_on_its_draft_and_never_marks_it_unverified(monkeypatch):
    saved = await _drafts(monkeypatch, [
        _row("上肢動脈超音波", PARAGRAPH, "Imaging"),
        _row("上肢動脈超音波", CHANGED, "Imaging"),
        _row("空腹時血糖", "98", "laboratory", "mg/dL"),
        _row("空腹時血糖", "89", "laboratory", "mg/dL"),
    ])
    (verbatim, row1), (reworded, row2), (glucose, row3), (misread, row4) = saved
    assert (verbatim.kind, verbatim.verbatim, row1["modality"]) == (
        observations.KIND_FINDING, True, observations.MODALITY_LAB)
    # A reworded paragraph is still the report's finding: marked, not unverified.
    assert (reworded.verbatim, row2["modality"]) == (False, observations.MODALITY_LAB)
    # A number keeps the check it had, and gets no verbatim verdict.
    assert (glucose.verbatim, row3["modality"]) == (None, observations.MODALITY_LAB)
    assert (misread.verbatim, row4["modality"]) == (None, observations.MODALITY_UNVERIFIED)


async def test_a_measurement_written_as_prose_is_checked_like_a_finding(monkeypatch):
    [(draft, row)] = await _drafts(monkeypatch, [_row("尿の外観", "淡黄色で混濁はなく透明である", "laboratory")])
    assert draft.kind == observations.KIND_MEASUREMENT
    assert (draft.verbatim, row["modality"]) == (False, observations.MODALITY_LAB)


async def test_without_the_documents_text_nothing_is_checked(monkeypatch):
    [(draft, _)] = await _drafts(monkeypatch, [_row("上肢動脈超音波", CHANGED, "Imaging")], text="")
    assert draft.verbatim is None


def _reading(value, verbatim=None, kind=observations.KIND_FINDING):
    row = {"indicator": "上肢動脈超音波", "series": "local:x", "name": "上肢動脈超音波", "time": "2026-11-01 09:00",
           "value": value, "unit": "", "ref": "", "flag": "", "system": "", "code": "", "file": "report.pdf",
           "total": 1, "kind": kind, "provenance": "measured"}
    if verbatim is not None:
        row["verbatim"] = verbatim
    return row


def test_the_model_is_told_which_findings_are_transcriptions():
    """#405: the read side could not tell a printed paragraph from the
    model's rendering of it, so an answer quoted the second as the first."""
    request = query.QueryRequest(selection=query.Selection(indicators=("上肢動脈超音波",)), view="raw")
    window = query.Window(start_ms=0, end_ms=0, tz="UTC")
    transcribed = _envelope_for("readings", request, window, [_reading(CHANGED, False), _reading(PARAGRAPH, True)])
    [note] = [n for n in transcribed.assumptions if "transcribed=yes" in n]
    assert "do not quote" in note and "上肢動脈超音波" in note
    lines = render_compact(transcribed).splitlines()
    header = next(line for line in lines if "transcribed" in line.split("|"))
    column = header.split("|").index("transcribed")
    rows = [line.split("|") for line in lines[lines.index(header) + 1:lines.index(header) + 3]]
    assert [r[column] for r in rows] == ["yes", ""]

    printed = _envelope_for("readings", request, window, [_reading(PARAGRAPH, True)])
    assert not [n for n in printed.assumptions if "transcribed" in n]
    assert "transcribed" not in render_compact(printed)
