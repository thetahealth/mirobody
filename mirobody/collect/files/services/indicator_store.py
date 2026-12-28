"""Readings extracted from a file, written to the observation model.

The write side of what ① Collect hands on: `save_indicators_to_db` takes what
the extractor found in one document and lands it through
`collect.observations.ingest`, the single writer.

Splitting a unit off the value used to happen here, on the string. It happens
in `standardize.parse.parse_value` now, which reads the value column and the
unit column together and returns a typed value: the number, the comparator
("<2.5" is 2.5 and "<", not the text), and the unit in UCUM. The extraction
prompt asks for the two columns separately; this is what holds when a model
prints the unit twice anyway.
"""

import difflib
import logging
import re
import unicodedata
from collections.abc import Callable
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from mirobody.collect import observations
from mirobody.collect.files.services.report_date import document_date, file_source_ref
from mirobody.collect.files.services.table_indicators import printed_flag, same_analyte, split_flag, split_pressure
from mirobody.collect.sentence import blood_pressure
from mirobody.kernel.ops import is_driver_exception
from mirobody.standardize import RANGE_SEPARATOR, name_key, parse_range, parse_value
from mirobody.kernel.units import normalize_unit, numerals, unit_family, written_out
from mirobody.kernel.zh_fold import fold_to_hans

logger = logging.getLogger(__name__)

#: The flags a reading is stored with: the report's high and low, in one
#: spelling (`printed_flag`). Stored as printed, `↑`, `H`, `偏高` and `high`
#: were four answers to one question.
STORED_FLAGS = ("high", "low")


#: The extraction's `detection_method` values whose rows are findings, not
#: measurements. `Examination` is a physical or dental examination read by
#: the clinician: `牙周`, `义齿`, a heart sound, a range of motion.
FINDING_METHODS = ("Imaging", "Pathological", "Examination")

# A doubled dash is one range separator, as in `standardize.parse_range`:
# `125--350` ends at 350, while `-5---1` ends at -1.
_NUMERIC_TOKEN = r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?"
_NUMBER = re.compile(rf"(?<![\d.])({_NUMERIC_TOKEN})(?:\s*(?:{RANGE_SEPARATOR}|to)\s*({_NUMERIC_TOKEN}))?")
# The power of ten of a count, before the divisor of its unit: `45.2×10^6/mL`.
_COUNT_POWER = re.compile(rf"{numerals.POWER}(?=[ \t]*/)")
# The comparator and number a value opens with; what follows is its unit or
# prose. Two-character comparators are the ones `standardize.parse_value`
# reads: with only `>` here, `>=97%` lost its head and an `Examination` SpO2
# printed that way was stored as a finding with no number.
_VALUE_HEAD = re.compile(rf"(?:[<>＜＞][=＝]?|[≤≥=＝])?\s*{_NUMERIC_TOKEN}")
# A systolic/diastolic pair and whatever the model printed after it (its
# unit, or nothing): "120/80", "111/65 mmHg". `standardize.parse_value`
# reads it as narrative (`kernel/units/normalize.py` tries the slash as a
# rate-unit prefix and refuses it), so a pair is split before it is stored.
_PAIR = re.compile(rf"^({_NUMERIC_TOKEN})\s*/\s*({_NUMERIC_TOKEN})\s*(.*)$")
#: Marks the two readings `_split_blood_pressure` made out of one pair.
_PRESSURE = "_pressure"
# A name that already says which half it is. `collect.sentence._BP_NAME`
# finds "blood pressure" inside `Systolic blood pressure` too, so without
# this two systolic readings in a row were renamed systolic and diastolic.
_HALF = re.compile(r"收缩|舒张|收縮|舒張|収縮|拡張|systolic|diastolic", re.IGNORECASE)
_SPACE = re.compile(r"\s+")
#: A non-numeric value longer than this is prose: checked word for word
#: (`text_holds`), and a mismatch marks it a transcription, never unverified.
_SHORT_WORD = 12


def _prose_key(text: str) -> str:
    """`text` as a word-for-word comparison reads it: NFKC, case folded, and
    without spacing, punctuation or control characters, which a layout or a
    model moves without changing a word (`。` for `.`, a line wrapped
    mid-sentence). Every letter and digit stays, so `腫瘤` and `腫瘍` differ."""
    nfkc = unicodedata.normalize("NFKC", text or "").casefold()
    return "".join(c for c in nfkc if unicodedata.category(c)[0] not in "PZC")


def text_holds(text: str) -> Callable[[str], bool | None]:
    """A check that the document's text prints a value word for word
    (`_prose_key`), line by line: a finding folded from two rows
    (`_fold_title_rows`) holds two printed passages. True when every line is
    printed, False when one is not, None when either side has no letters.
    A finding is stored as the model wrote it (#402): a dropped opening
    sentence or one near-shape character (`開存` for `閉存`) changes what
    the report says, and the text is the only witness left."""
    printed = _prose_key(text)

    def check(value: str) -> bool | None:
        lines = [key for line in (value or "").splitlines() if (key := _prose_key(line))]
        if not lines or not printed:
            return None
        return all(line in printed for line in lines)

    return check


def _is_prose(value: str) -> bool:
    """A value with no number in it, longer than a result word."""
    v = numerals.fold(unicodedata.normalize("NFKC", value or "")).strip()
    return len(v) > _SHORT_WORD and not _NUMBER.search(v)


def text_bears_out(text: str) -> Callable[..., bool | None]:
    """A check of one extracted value (and the unit read beside it) against
    the document's text: True when the text prints it, False when it does
    not, None when this cannot say.
    Numbers compare by value (`5.6` is the printed `5.60`); a short word such
    as `阴性` or `++` by its letters; prose word for word (`text_holds`). A
    model can write a value no line of the page holds, and the text is the
    only witness left after extraction.

    Commas are read by `numerals`, the rule the stored number comes from, so
    the verdict is about the number stored: `250,000` was stored as 250 and
    found printed as 250000. A comma the rule reads as a decimal mark may
    also separate two numbers in running text or CSV (`2026-08-01,72`), so
    the text is credited with both readings; a grouping is one number.

    A power of ten is read by `units.written_out` for the same reason: a
    model's `26100` or `2.61*10^4` is the printed `2.61×10⁴`, and its bare
    `2.61` is not. Before a divisor the power may be a count unit's that the
    tables do not know (`45.2×10^6/mL`), so there the 45.2 is printed too.
    Powers are read before NFKC, which makes `10⁴` a 104."""
    def folds(t: str) -> set[str]:
        nfkc = unicodedata.normalize("NFKC", t).replace("−", "-")
        return {numerals.fold(nfkc), numerals.fold(nfkc, separators=True)}

    folded = numerals.fold(unicodedata.normalize("NFKC", text or "").replace("−", "-"))
    try:
        printed = {Decimal(n) for t in folds(written_out(text or "")) | folds(written_out(_COUNT_POWER.sub(" ", text or "")))
                   for pair in _NUMBER.findall(t) for n in pair if n}
    except InvalidOperation:
        # An unreadable exponent in one OCR token must not discard a report.
        printed = None
    letters = _SPACE.sub("", folded).casefold()
    holds = text_holds(text)

    def check(value: str, unit: str = "") -> bool | None:
        v = numerals.fold(unicodedata.normalize("NFKC", written_out(value or "", unit)).replace("−", "-")).strip()
        if not v or not letters:
            return None
        numbers = [n for pair in _NUMBER.findall(v) for n in pair if n]
        if numbers:
            if printed is None:
                return None
            try:
                return all(Decimal(n) in printed for n in numbers)
            except InvalidOperation:
                return None
        if len(v) > _SHORT_WORD:
            return holds(v)
        return _SPACE.sub("", v).casefold() in letters

    return check


def row_time(printed: Any, report_time: datetime) -> datetime:
    """The time a row's reading was taken: the date the row itself prints
    (a home log, a table by day), else the document's.

    A log of twelve morning weights used to be filed as twelve readings of one
    day, or one reading after the name-and-value dedup, because the extraction
    had one date per document. A printed row date that does not parse, or is
    more than a day ahead of now (a misread), is not used (`document_date`):
    the document's date is, as it was for every row before.
    """
    return document_date(printed) or report_time


def row_kind(indicator: dict[str, Any], value: str) -> str:
    """`finding` or `measurement` for a read row, given its stored `value`.
    A finding's record carries its text, never a number, so an `Examination`
    row whose value is a number, alone or with its unit printed inside it
    (`170`, `170cm`, `72次/分`, `>=97%`), stays a measurement: a `身高 170 cm`
    the model tagged that way keeps its 170 and its unit. `结石 3 mm` and
    `眼压 15/16 mmHg` are findings. A blood pressure's two readings
    (`_split_blood_pressure`) are measurements whatever method the model gave
    the row it came from. `Imaging` and `Pathological` are otherwise the
    model's explicit choice and keep their long-standing behaviour.
    """
    method = str(indicator.get("detection_method") or "")
    if method not in FINDING_METHODS or indicator.get(_PRESSURE):
        return observations.KIND_MEASUREMENT
    if method == "Examination" and _is_quantity(value):
        return observations.KIND_MEASUREMENT
    return observations.KIND_FINDING


def _is_quantity(value: str) -> bool:
    """Whether `standardize.parse_value` reads `value` as a quantity and what
    follows the number is nothing or a unit. The parser alone also reads
    `结石 3 mm` and `2 cm 结节` as quantities."""
    text = numerals.fold(value.strip())
    head = _VALUE_HEAD.match(text)
    if head is None or parse_value(text).value_num is None:
        return False
    tail = text[head.end():].strip()
    return not tail or normalize_unit(tail) is not None


def _split_blood_pressure(indicators: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Every blood pressure among a document's rows as its systolic and
    diastolic readings, the two a table row or a journal entry already
    makes of one (`collect.sentence.blood_pressure` decides, `table_indicators.
    split_pressure` splits, neither a second rule).

    A model hands a blood pressure over in one of three shapes. Split into
    `收缩压`/`舒张压`, it passes through. Left as one row (`血压 120/80`),
    it was stored as one narrative value with no number in it, whatever the
    method: nothing to chart, compare or flag. Split into two rows both
    still named for the pair (`血压`, `血压`), the two shared one series
    (`observations.coding_for` keys a series by name and unit) and read
    back as one line alternating 120, 80, 120, 80. The last two are split
    or renamed here, first-seen as systolic, the printed reading order; two
    rows are one pair only when they share a printed time and neither name
    already says its half. A unit printed after the pair is kept when it is
    a pressure unit; any other tail (`120/80 左侧卧位`) leaves the row as
    it was.
    """
    out: list[dict[str, Any]] = []
    i = 0
    while i < len(indicators):
        row = indicators[i]
        name = str(row.get("original_indicator") or "")
        nxt = indicators[i + 1] if i + 1 < len(indicators) else None
        if (nxt is not None and name and str(nxt.get("original_indicator") or "") == name
                and not _HALF.search(name) and row.get("date_time") == nxt.get("date_time")):
            pair = blood_pressure(name, f"{_bare(row)}/{_bare(nxt)}")
            if pair is not None:
                out += [{**row, "original_indicator": pair[0][0], _PRESSURE: True},
                        {**nxt, "original_indicator": pair[1][0], _PRESSURE: True}]
                i += 2
                continue
        out.extend(_pressure_readings(row, name) or [row])
        i += 1
    return out


def _bare(row: dict[str, Any]) -> str:
    """A row's value without the flag printed after it (`150↑`)."""
    return split_flag(str(row.get("value") or ""), "")[0].strip()


def _pressure_readings(row: dict[str, Any], name: str) -> list[dict[str, Any]] | None:
    """One row holding a whole blood pressure, as its two readings; None
    when it does not hold one. A flag printed after the pair goes to both,
    as a table row's does: the pair is what the report marked."""
    value, printed = split_flag(str(row.get("value") or ""), "")
    m = _PAIR.match(value.strip())
    pair = blood_pressure(name, f"{m.group(1)}/{m.group(2)}") if m else None
    if pair is None:
        return None
    tail = m.group(3).strip()
    unit = normalize_unit(tail) if tail else None
    if tail and (unit is None or unit_family(unit) != "Pres"):
        return None
    flag = {"_printed_flag": printed} if printed else {}
    reading = {**row, "unit": str(row.get("unit") or "") or tail, **flag}
    return [{**r, _PRESSURE: True} for r in split_pressure(reading, pair)]


def value_and_flag(indicator: dict[str, Any]) -> tuple[str, str]:
    """`(value, flag)` of a read row. A flag the report printed after the
    number (`6.49↑`, `5.6 H`) is moved out of the value the way the table
    rules move it (`split_flag`, the same `L`-is-litres guard). The rules
    retain a copied column or trailing flag in `_printed_flag`; else the
    row's `status`, kept only where the read side cannot work the answer
    out for itself, because `status` is the extraction's opinion, not
    something printed a reader could check. Either is kept only as `high`
    or `low`: a `normal` is a judgement, not a flag.

    A quantity whose printed range also parses to numbers is NOT judged
    here any more: `collect/query.py::_flag_of` compares the stored
    `value_num` against `ref_low`/`ref_high` at read time, off the same two
    columns every other view already reads, so a reader never sees a
    judgement this function would have had to store to make. A measurement's
    `status` with no range, or a range too numeric to need a model's opinion
    on, was the model's own guess, not the report's: an outpatient note's
    4.76 mmol/L glucose with no printed range was stored `high` on the
    model's word alone (2026-10-10), and a 5.6 mmol/L glucose printed inside
    its own 3.9–6.1 range was still handed to a reader as `high` because this
    function kept whatever the model wrote once any range was present
    (2026-11-18). `status` is still kept for what the read side cannot judge: a
    qualitative result (阳性/阴性, no number to compare) and a finding (an
    imaging, pathology or examination row, per `row_kind`), whose `high`
    means abnormal, not above a range it does not print. Left in, `6.49↑`
    was stored as a narrative with no number: all 16 value errors of
    GLM-OCR's end-to-end run (benchmarks/local_ocr, 2026-10-06)."""
    ref = str(indicator.get("reference_range") or "")
    value, printed = split_flag(str(indicator.get("value") or ""), ref)
    is_finding = row_kind(indicator, value) == observations.KIND_FINDING
    unit = str(indicator.get("unit") or "")
    numeric_judgment = (not is_finding and parse_value(value, unit).value_kind == "quantity"
                        and parse_range(ref, value, unit) != (None, None))
    judged = is_finding or (bool(ref.strip()) and not numeric_judgment)
    copied = str(indicator.get("_printed_flag") or "")
    flag = printed_flag(printed or copied or (str(indicator.get("status") or "") if judged else ""))
    return value, flag if flag in STORED_FLAGS else ""


def _title_key(text: str) -> str:
    """The fold that says a row's own name is its panel heading restated.
    `name_key` is the engine's one identity fold for a printed name
    (`standardize.fold`); widened by `fold_to_hans` because a heading and the
    row copying it are not guaranteed to share a Han script variant, the same
    widening `table_indicators._section` and `standardize.panels.panel_of`
    apply before comparing a heading."""
    return fold_to_hans(name_key(text))


def _fold_title_rows(indicators: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """A finding row whose own name is its panel heading restated, folded
    into the first other finding row under that panel.

    One ultrasound sentence read as three rows (#281 item 2): the heading
    restated as a row (`双肾彩超`, `panel` also `双肾彩超` since #329 carries
    the heading into every row under it), the organ it describes (`双肾`) and
    a genuine second finding (`双肾结晶`). The title row is not a second
    organ, so it is not a sibling: its value and notes are appended to
    `双肾` and it is dropped, leaving the two real findings. A name that
    merely resembles its panel (`双肾结晶` next to `双肾彩超`) is left alone;
    only equality after `_title_key` folds a row.

    Never a measurement: `row_kind` already excludes a `laboratory`/
    `Physiological`/`wearable` row, a blood pressure half and an `Examination`
    row whose value is a number, so this never swallows a reading something
    could chart. Never with no sibling: a lone title row (the prompt wrote
    only the heading, no organ finding under it) carries nothing to fold
    into and is kept as the model wrote it.
    """
    def is_finding(row: dict[str, Any]) -> bool:
        value, _ = value_and_flag(row)
        return row_kind(row, value) == observations.KIND_FINDING

    titles = [i for i, row in enumerate(indicators)
              if (name := str(row.get("original_indicator") or ""))
              and (panel := str(row.get("panel") or ""))
              and _title_key(name) == _title_key(panel) and is_finding(row)]
    if not titles:
        return indicators

    title_set = set(titles)
    out = list(indicators)
    dropped = set()
    for i in titles:
        panel_key = _title_key(str(indicators[i].get("panel") or ""))
        sibling = next((j for j, row in enumerate(indicators)
                        if j not in title_set
                        and _title_key(str(row.get("panel") or "")) == panel_key and is_finding(row)), None)
        if sibling is None:
            continue
        out[sibling] = {
            **out[sibling],
            "value": _fold_text(str(out[sibling].get("value") or ""), str(indicators[i].get("value") or "")),
            "notes": _fold_text(str(out[sibling].get("notes") or ""), str(indicators[i].get("notes") or "")),
        }
        dropped.add(i)
    return [row for i, row in enumerate(out) if i not in dropped]


def _fold_text(base: str, extra: str) -> str:
    """`extra` appended after `base`, so a folded title row's text is kept,
    not overwritten; `base` alone when `extra` is blank, the usual case for
    `notes`."""
    base, extra = base.strip(), extra.strip()
    return f"{base}\n{extra}" if base and extra else base or extra


#: A printed range's opening: a bracket, a label and a colon (`（基準：`,
#: `(Reference range:`). The label is required, so a bracketed laterality or
#: method (`(右)`, `(CT)`) stays the finding's.
_RANGE_OPEN = re.compile(
    r"([(（])\s*(?:基準(?:値|範囲)?|基准(?:值|范围)?|参考(?:値|值|範囲|范围|区间|區間)?|參考(?:値|值|範圍|範囲|區間)?"
    r"|正常(?:値|值|範囲|范围)?|reference(?:\s+(?:range|interval))?|ref\.?(?:\s+range)?|normal(?:\s+range)?"
    r"|норма|референсные\s+значения)\s*[:：]",
    re.IGNORECASE,
)
_CLOSER = {"(": ")", "（": "）"}


def _balanced(text: str) -> bool:
    """Whether every bracket in `text` closes, with its own kind."""
    open_: list[str] = []
    for ch in text:
        if ch in _CLOSER:
            open_.append(_CLOSER[ch])
        elif ch in ")）" and (not open_ or open_.pop() != ch):
            return False
    return not open_


def _trailing_range(value: str) -> tuple[int, str] | None:
    """Where a labelled printed range closing `value` starts, and the range.
    The value must end with the opening bracket's own closer, and the range
    and what precedes it must each balance: `normal (adult)` is one range;
    `（基準：正常)`, and a label inside a parenthesis the finding left open,
    are not (cases from #406)."""
    v = value.rstrip()
    for m in _RANGE_OPEN.finditer(v):
        if not v.endswith(_CLOSER[m.group(1)]):
            continue
        printed = v[m.end():-1].strip()
        if printed and _balanced(printed) and _balanced(v[:m.start()]):
            return m.start(), printed
    return None


def printed_range_apart(indicator: dict[str, Any]) -> dict[str, Any]:
    """A row whose value ends with its printed range (`異常なし。（基準：正常）`),
    the range moved to `reference_range`, where the extraction prompt already
    asks for it (#404): left in, the stored finding is not the report's text
    and its range is empty. Only when `reference_range` is empty or says the
    same; a value that is nothing but the bracket is left as it is."""
    value = str(indicator.get("value") or "")
    found = _trailing_range(value)
    if found is None or not value[:found[0]].strip():
        return indicator
    start, printed = found
    ref = str(indicator.get("reference_range") or "").strip()
    if ref and _prose_key(ref) != _prose_key(printed):
        return indicator
    return {**indicator, "value": value[:start].rstrip(), "reference_range": ref or printed}


#: Where a findings paragraph's sentences part, and where its opening one
#: may begin: a line start or a heading's colon.
_SENTENCE_END = "。．.！!？?"
_SENTENCE_START = _SENTENCE_END + "\n:："
#: The longest opening sentence `opening_restored` gives back, in key
#: characters: a sentence naming an exam, not a paragraph.
_OPENING_MAX = 40


def _keyed(text: str) -> tuple[str, list[int]]:
    """`text` keyed one character at a time as `_prose_key` keys it, and the
    index in `text` of each key character."""
    out: list[str] = []
    at: list[int] = []
    for i, ch in enumerate(text):
        for c in unicodedata.normalize("NFKC", ch).casefold():
            if unicodedata.category(c)[0] not in "PZC":
                out.append(c)
                at.append(i)
    return "".join(out), at


def _names_exam(name: str, sentence: str) -> bool:
    """Whether `sentence` names the exam `name` does: they share a run of at
    least 60% of the name (`上肢動脈超音波検査` in `両側上肢動脈超音波ドプラ検査`)."""
    if not name or not sentence:
        return False
    run = difflib.SequenceMatcher(None, name, sentence, autojunk=False).find_longest_match(
        0, len(name), 0, len(sentence)).size
    return run >= max(2, 0.6 * len(name))


def _printed_once(value: str, keyed: tuple[str, list[int]]) -> tuple[int, int] | None:
    """Where in the document `value` is printed, as text indices of its first
    and past its last key character, when it is printed exactly once: a
    conclusion several exams share (`異常なし。`) says nothing about which one
    a row is (#406)."""
    key, _ = _keyed(value)
    printed, at = keyed
    pos = printed.find(key) if key else -1
    if pos < 0 or printed.find(key, pos + 1) >= 0:
        return None
    return at[pos], at[pos + len(key) - 1] + 1


def opening_restored(indicator: dict[str, Any], text: str, keyed: tuple[str, list[int]] | None = None) -> dict[str, Any]:
    """A finding whose value starts one sentence into its printed paragraph,
    given that sentence back, copied from the text, when it names the exam
    (#404). The model reads `両側上肢動脈超音波ドプラ検査。` as a title,
    because it repeats the row's name, and drops it; the paragraph is the
    report's text and the sentence is part of it. Nothing changes when the
    value already names the exam, is not printed exactly once, or does not
    start where a sentence on its own line ends: a line before it may be a
    heading, not the paragraph's first sentence (#406)."""
    value = str(indicator.get("value") or "").strip()
    name, _ = _keyed(str(indicator.get("original_indicator") or ""))
    if not value or not name or _names_exam(name, _keyed(value)[0]):
        return indicator
    where = _printed_once(value.splitlines()[0], keyed or _keyed(text))
    if where is None:
        return indicator
    line = text.rfind("\n", 0, where[0]) + 1
    before = text[line:where[0]].rstrip()
    if not before or before[-1] not in _SENTENCE_END:
        return indicator
    begin = line + max(before.rfind(c, 0, len(before) - 1) for c in _SENTENCE_START) + 1
    while text[begin].isspace():
        begin += 1
    key, _ = _keyed(text[begin:where[0]])
    if not key or len(key) > _OPENING_MAX or not _names_exam(name, key):
        return indicator
    prefix = text[begin:where[0]]
    # Punctuation the value opens with is printed before its first key
    # character too, so it is in `prefix` already.
    lead = value[:_keyed(value)[1][0]]
    if lead and prefix.endswith(lead):
        value = value[len(lead):]
    return {**indicator, "value": prefix + value}


def range_from_text(indicator: dict[str, Any], text: str, keyed: tuple[str, list[int]] | None = None) -> dict[str, Any]:
    """A finding with no range, given the labelled range the document prints
    right after it on the same line (`異常なし。 （基準：正常）`), when the
    value is printed exactly once: the model dropped it from both `value`
    and `reference_range` (#404, a case from #406)."""
    value = str(indicator.get("value") or "").strip()
    if str(indicator.get("reference_range") or "").strip() or not value:
        return indicator
    where = _printed_once(value, keyed or _keyed(text))
    if where is None:
        return indicator
    end = text.find("\n", where[1])
    tail = text[where[1]:end if end >= 0 else len(text)].lstrip(" \t\u00a0\u3000" + _SENTENCE_END)
    found = _trailing_range(tail)
    if found is None or found[0] != 0:
        return indicator
    return {**indicator, "reference_range": found[1]}


def _is_verdict(row: dict[str, Any]) -> bool:
    """A judgement and nothing else (`正常`, `異常なし`, `Normal`): no number,
    no longer than a result word, its printed range set aside."""
    value, _ = value_and_flag(printed_range_apart(row))
    v = numerals.fold(unicodedata.normalize("NFKC", value)).strip()
    return bool(_prose_key(v)) and len(_prose_key(v)) <= _SHORT_WORD and not _NUMBER.search(v)


def _day(row: dict[str, Any]):
    at = document_date(row.get("date_time"))
    return at.date() if at else None


def _fold_verdict_rows(indicators: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """A check-up summary's judgement on an exam the findings section already
    describes, folded into that finding (#403). One report printed
    `肺機能検査（PFT）：異常を認めません。` among the findings and
    `肺機能検査（PFT）正常。` on its summary page, and both were stored: 21 to
    55 extra rows a check-up, a conclusion an agent quoted as a reading.

    A verdict row (`_is_verdict`) folds into the first finding row that names
    the same exam (`table_indicators.same_analyte`: `肺機能検査（PFT）`,
    `肺機能検査`, `PFT`), is dated the same or undated, and says more. Its
    words go to the finding's notes, and its printed range and status fill
    the finding's when those are empty. A finding under another name
    (`甲状腺右葉結節` beside `甲状腺`) is never a verdict on it, and a row with
    a number never folds."""
    def is_finding(row: dict[str, Any]) -> bool:
        value, _ = value_and_flag(row)
        return row_kind(row, value) == observations.KIND_FINDING

    out = list(indicators)
    dropped: set[int] = set()
    for i, row in enumerate(indicators):
        if not _is_verdict(row):
            continue
        name = str(row.get("original_indicator") or "")
        day = _day(row)
        verdict = printed_range_apart(row)
        said = len(_prose_key(str(verdict.get("value") or "")))
        target = next((j for j, other in enumerate(out)
                       if j != i and j not in dropped and is_finding(other)
                       and len(_prose_key(str(other.get("value") or ""))) > said
                       and same_analyte(name, str(other.get("original_indicator") or ""))
                       and (day is None or _day(other) in (None, day))), None)
        if target is None:
            continue
        finding = out[target]
        out[target] = {
            **finding,
            "notes": _fold_text(str(finding.get("notes") or ""), str(verdict.get("value") or "")),
            "reference_range": str(finding.get("reference_range") or "") or str(verdict.get("reference_range") or ""),
            "status": finding.get("status") or row.get("status") or "",
        }
        dropped.add(i)
    return [row for i, row in enumerate(out) if i not in dropped]


async def save_indicators_to_db(
    user_id: str,
    indicators: list[dict[str, Any]],
    start_time: datetime,
    date_source: str,
    file_key: str,
    extractor: str = "",
    text: str = "",
) -> observations.Report:
    """Write a file's extracted indicators as observations; what the write
    did, row by row (`observations.Report`).

    With the document's `text`, a measurement whose number or result word the
    text does not print is stored as `llm-unverified`: it stays in the record
    and the catalogue, marked, and the agent is told which ones they are. A
    finding, and any other value that is prose, is checked word for word
    instead (`text_holds`), and the verdict is stored beside the row
    (`observations.CHECK_VERBATIM`): a reworded paragraph is still the
    report's finding, read back as the extraction's rendering of it (#405).

    `start_time` and `date_source` come from `resolve_report_date`; the
    caller resolves them so the same answer can be recorded on the file
    row. The extraction is frozen as it was read (`th_extraction`), every
    text field is stored as printed, and the coding sits beside each row.
    A re-upload of the same file is a replay: equal rows are skipped. A
    failed write raises: answered with 0, it read as a document with no
    readings in it.
    """
    indicators = [printed_range_apart(i) for i in _split_blood_pressure(indicators)]
    indicators = _fold_verdict_rows(_fold_title_rows(indicators))
    drafts = []
    bears_out = text_bears_out(text) if text else None
    holds = text_holds(text) if text else None
    keyed = _keyed(text) if text else None
    unverified_count = transcribed_count = 0
    for ix, indicator in enumerate(indicators):
        original_indicator = indicator.get("original_indicator")
        if not original_indicator:
            continue
        method = str(indicator.get("detection_method") or "")
        value, flag = value_and_flag(indicator)
        kind = row_kind(indicator, value)
        if keyed is not None and kind == observations.KIND_FINDING:
            indicator = range_from_text(opening_restored(indicator, text, keyed), text, keyed)
            value, flag = value_and_flag(indicator)
        modality = ""
        prose = kind == observations.KIND_FINDING or _is_prose(value)
        verbatim = holds(value) if holds is not None and prose else None
        transcribed_count += verbatim is False
        if bears_out is not None and not prose and kind == observations.KIND_MEASUREMENT \
                and bears_out(value, str(indicator.get("unit") or "")) is False:
            # Whether the value is trustworthy outranks which vocabulary
            # codes it: an unconfirmed wearable reading is still unverified,
            # not quietly filed as a confirmed device one.
            modality = observations.MODALITY_UNVERIFIED
            unverified_count += 1
        elif method == observations.METHOD_WEARABLE and kind == observations.KIND_MEASUREMENT:
            # A device-app screenshot (#301): coded against the device
            # catalogue (`observations.coding_for`), so it is filed with the
            # device's own modality, not `MODALITY_LAB` every other file row
            # gets. `records()` (`user/profile.py`) reads a device's stream
            # from its own section, not the reports list, by this modality.
            modality = observations.MODALITY_DEVICE
        drafts.append(observations.Draft(
            name_text=str(original_indicator),
            observed_start=row_time(indicator.get("date_time"), start_time),
            value_text=value,
            unit_text=str(indicator.get("unit") or ""),
            ref_text=str(indicator.get("reference_range") or ""),
            flag_text=flag,
            method_text=method,
            note_text=str(indicator.get("notes") or ""),
            panel_text=str(indicator.get("panel") or ""),
            kind=kind,
            row_ix=ix,
            modality=modality,
            verbatim=verbatim,
        ))
    if unverified_count or transcribed_count:
        logger.warning("extracted values the text does not print: unverified_count=%d transcribed_count=%d "
                       "row_count=%d", unverified_count, transcribed_count, len(drafts))

    provenance = observations.Provenance(
        modality=observations.MODALITY_LAB,
        source_kind=observations.SOURCE_FILE,
        source_ref=file_source_ref(file_key),
        extractor=extractor or "llm:file-parser@indicators-v1",
        report_date=start_time.date(),
        date_source=date_source,
    )
    tz = await observations.user_tz(str(user_id))
    report = await observations.ingest(str(user_id), drafts, provenance, user_tz=tz, payload=indicators)
    if report.inserted:
        # The profile is a projection of these rows: a refresh that cannot be
        # queued now is queued by the next write, and must not fail this one.
        try:
            from mirobody.task import ProfileRefreshTask
            await ProfileRefreshTask.enqueue(str(user_id))
        except Exception as e:
            logger.warning("profile refresh not enqueued after a file's readings: user_id=%s error_type=%s",
                           user_id, type(e).__name__, exc_info=not is_driver_exception(e))
    return report
