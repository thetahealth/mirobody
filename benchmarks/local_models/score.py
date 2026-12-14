"""The automatic checks: a Q&A transcript against its case, a document's
stored readings against its printed rows, a journal sentence's entries
against the entries it states. Pure functions; run.py calls them and
`python score.py <results/size>` re-scores saved transcripts after a change
here, without asking any model again.
"""

from __future__ import annotations

import json
import re
import sys
import unicodedata
from collections import Counter
from datetime import date
from pathlib import Path
from collections.abc import Iterator
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from cases import ALIASES
from common import read_json, write_json

from mirobody import units
from mirobody.kernel import citations
from mirobody.standardize import unit_spec

# --- text ----------------------------------------------------------------------------

# Bounded by ASCII letters and digits only: in "增加约0.46公斤" the CJK neighbours
# are words to `\w`, and a number written against them was not read.
_NUM = re.compile(r"(?<![A-Za-z0-9_.])[-−]?\d{1,3}(?:,\d{3})+(?:\.\d+)?(?![A-Za-z0-9_])"
                  r"|(?<![A-Za-z0-9_.])[-−]?\d+(?:\.\d+)?")
_CJK = re.compile(r"[㐀-鿿]")
_LATIN = re.compile(r"[A-Za-z]")
_JAPANESE = re.compile(r"[\u3040-\u30ff伝圧薬検発読録]")
_TRADITIONAL = re.compile(r"[體壓縮張紅錄測檢數無沒為區間圍內認藥遺劑斷處於參與對稱並應這說夠類單記裡夢請確診開別號證據標圖個來們會漢萬]")
_SIMPLIFIED = re.compile(r"[体压缩张红录测检数无没为区间围内认药遗剂断处于参与对称并应这说够类单记梦请确诊开别号证据标图个来们会汉万]")
_CHART = re.compile(r"```vis-chart\s*(.*?)```", re.S)
_FENCE = re.compile(r"```.*?```", re.S)

#: Dates and times in the forms an answer writes them; their digits are a
#: date, not a value, and are taken out before numbers are read.
_MONTHS = ("january|february|march|april|may|june|july|august|september|october|november|december|"
           "jan|feb|mar|apr|jun|jul|aug|sep|sept|oct|nov|dec")
_DATE_FORMS = [
    re.compile(r"\b(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})\b"),
    re.compile(r"(\d{4})\s*年\s*(\d{1,2})\s*月\s*(\d{1,2})\s*[日号]"),
    re.compile(rf"\b({_MONTHS})\.?\s+(\d{{1,2}})(?:st|nd|rd|th)?,?\s+(\d{{4}})\b", re.I),
    re.compile(rf"\b(\d{{1,2}})(?:st|nd|rd|th)?\s+({_MONTHS})\.?,?\s+(\d{{4}})\b", re.I),
]
_DATE_NOISE = [
    # A year and a month: "7317.0", a day's step count as a tool prints it, is not one.
    re.compile(r"\b(?:19|20)\d{2}[-/.](?:0?[1-9]|1[0-2])(?:[-/.]\d{1,2})?\b(?!\.\d)"),
    re.compile(r"\d{4}\s*年(?:\s*\d{1,2}\s*月)?(?:\s*\d{1,2}\s*[日号])?"),
    re.compile(r"\d{1,2}\s*月(?:\s*\d{1,2}\s*[日号])?(?:\s*[-–至到~]\s*\d{1,2}\s*月(?:\s*\d{1,2}\s*[日号])?)?"),
    re.compile(rf"\b(?:{_MONTHS})\.?\s+\d{{1,2}}(?:st|nd|rd|th)?(?:,?\s+\d{{4}})?\b", re.I),
    re.compile(rf"\b\d{{1,2}}(?:st|nd|rd|th)?\s+(?:{_MONTHS})\b(?:,?\s+\d{{4}})?", re.I),
    re.compile(rf"\b(?:{_MONTHS})\.?\s+\d{{4}}\b", re.I),
    re.compile(r"\b\d{1,2}:\d{2}(?::\d{2})?\b"),
    re.compile(r"\b(?:19|20)\d{2}\b"),
]
_MONTH_NO = {m: i for i, names in enumerate(
    [("jan", "january"), ("feb", "february"), ("mar", "march"), ("apr", "april"), ("may",), ("jun", "june"),
     ("jul", "july"), ("aug", "august"), ("sep", "sept", "september"), ("oct", "october"), ("nov", "november"),
     ("dec", "december")], start=1) for m in names}


def nfkc(text: str) -> str:
    return unicodedata.normalize("NFKC", text or "")


def numbers(text: str) -> list[float]:
    out = []
    for m in _NUM.finditer(nfkc(text)):
        token = m.group(0).replace(",", "").replace("−", "-")
        try:
            out.append(float(token))
        except ValueError:
            continue
    return out


def strip_dates(text: str) -> str:
    text = nfkc(text)
    for pattern in _DATE_NOISE:
        text = pattern.sub(" ", text)
    return text


#: A month and day without a year, as a range's second end is written:
#: "2026年8月1日から8月31日", "Aug 1, 2026 to Aug 31".
_SHORT_DATE_FORMS = [
    re.compile(r"(?<![\d年])(\d{1,2})\s*月\s*(\d{1,2})\s*[日号]"),
    re.compile(rf"\b({_MONTHS})\.?\s+(\d{{1,2}})(?:st|nd|rd|th)?\b(?!,?\s+\d{{4}})", re.I),
    re.compile(rf"\b(\d{{1,2}})(?:st|nd|rd|th)?\s+({_MONTHS})\b\.?(?!,?\s+\d{{4}})", re.I),
]


#: A year and a month, which names no day but gives the days after it their
#: year: "2026 年 7 月共 25 天，第一天是 7 月 1 日" (three correct answers failed,
#: 2026-10-30).
_YEAR_MONTH_FORMS = [
    re.compile(r"(\d{4})\s*年\s*\d{1,2}\s*月(?!\s*\d{1,2}\s*[日号])"),
    re.compile(rf"\b(?:{_MONTHS})\.?,?\s+(\d{{4}})\b", re.I),
]


def dates_in(text: str) -> set[str]:
    """ISO dates an answer names, in any of the forms it writes them. A month
    and day without a year take the year of the nearest full date, or year
    and month, before them; with none the year is unknown and nothing is read."""
    text = nfkc(text)
    found = set()
    full: list[tuple[int, int, int]] = []
    for i, pattern in enumerate(_DATE_FORMS):
        for m in pattern.finditer(text):
            try:
                if i in (0, 1):
                    y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
                elif i == 2:
                    mo, d, y = _MONTH_NO[m.group(1).lower()], int(m.group(2)), int(m.group(3))
                else:
                    d, mo, y = int(m.group(1)), _MONTH_NO[m.group(2).lower()], int(m.group(3))
                found.add(date(y, mo, d).isoformat())
                full.append((m.start(), m.end(), y))
            except (ValueError, KeyError):
                continue
    for pattern in _YEAR_MONTH_FORMS:
        full += [(m.start(), m.end(), int(m.group(1))) for m in pattern.finditer(text)]
    for i, pattern in enumerate(_SHORT_DATE_FORMS):
        for m in pattern.finditer(text):
            if any(start <= m.start() < end for start, end, _ in full):
                continue
            years = [y for start, _, y in sorted(full) if start < m.start()]
            if not years:
                continue
            try:
                if i == 0:
                    mo, d = int(m.group(1)), int(m.group(2))
                elif i == 1:
                    mo, d = _MONTH_NO[m.group(1).lower()], int(m.group(2))
                else:
                    d, mo = int(m.group(1)), _MONTH_NO[m.group(2).lower()]
                found.add(date(years[-1], mo, d).isoformat())
            except (ValueError, KeyError):
                continue
    return found


def language_of(text: str) -> str:
    """Detect the frontend's en/zh-CN/zh-TW/ja in prose; numbers do not vote."""
    prose = _FENCE.sub(" ", text or "")
    if _JAPANESE.search(prose):
        return "ja"
    cjk, latin = len(_CJK.findall(prose)), len(_LATIN.findall(prose))
    if cjk + latin == 0:
        return ""
    if cjk < .2 * (cjk + latin):
        return "en"
    return "zh-TW" if len(_TRADITIONAL.findall(prose)) > len(_SIMPLIFIED.findall(prose)) else "zh-CN"


def language_matches(expected: str, answer: str) -> bool:
    expected = "zh-CN" if expected == "zh" else expected
    detected = language_of(answer)
    if detected == expected:
        return True
    # Some correct Chinese phrases (e.g. 未分型) use only shared characters.
    # They cannot identify a script, and must not be failed for that ambiguity.
    prose = _FENCE.sub(" ", answer)
    return (expected in {"zh-CN", "zh-TW"} and detected in {"zh-CN", "zh-TW"}
            and not _TRADITIONAL.search(prose) and not _SIMPLIFIED.search(prose))


def charts(text: str) -> list[dict]:
    out = []
    for block in _CHART.findall(text or ""):
        try:
            spec = json.loads(block)
        except ValueError:
            out.append({"valid": False})
            continue
        data = spec.get("data") if isinstance(spec, dict) else None
        values = []
        for point in data or []:
            if isinstance(point, dict):
                values += [v for k, v in point.items() if k in ("value", "y") and isinstance(v, (int, float))]
        out.append({"valid": bool(values), "type": spec.get("type") if isinstance(spec, dict) else None,
                    "points": len(data or []), "values": values})
    return out


# --- the transcript ------------------------------------------------------------------


def answer_of(blocks: list[dict]) -> str:
    return "".join(b.get("text", "") for b in blocks if b.get("type") == "text")


#: A cite written without its `<cite>` wrapper, which `citations.strip` keeps.
_LOOSE_CITE = re.compile(r"\[(?:r\d+|ref:[a-z0-9_]+:[^\s\]]+|[^\[\]\s]+#L\d+(?:-L?\d+)?)\]")


def prose_of(answer: str) -> str:
    """The answer as a reader sees it: a cite's tags and ids are neither
    values nor English words."""
    return _LOOSE_CITE.sub("", citations.strip(answer))


def tool_calls(blocks: list[dict]) -> list[dict]:
    return [b for b in blocks if b.get("type") == "tool_call"]


def called_names(blocks: list[dict]) -> list[str]:
    """The tools a turn called, including those called from inside `eval`
    (the code interpreter: `await tools.queryHealthIndicators({...})`), which
    reach the same tool as a direct call."""
    out = []
    for b in tool_calls(blocks):
        out.append(b.get("name", ""))
        if b.get("name") == "eval":
            code = str((b.get("args") or {}).get("code") or "")
            for m in re.finditer(r"\btools\.([A-Za-z_]\w*)\s*\(", code):
                out.append(re.sub(r"(?<!^)(?=[A-Z])", "_", m.group(1)).lower())
    return out


def tool_text(blocks: list[dict]) -> str:
    """Everything the tools returned this turn, as text."""
    parts = []
    for b in blocks:
        if b.get("type") == "tool_result":
            content = b.get("content")
            parts.append(content if isinstance(content, str) else json.dumps(content, ensure_ascii=False))
    return "\n".join(parts)


_CONSTANTS = re.compile(r"\(constants: (.*)\)")
_CELL_SPLIT = re.compile(r"(?<!\\)\|")


def _tool_rows(tools: str) -> Iterator[tuple[dict[str, str], dict[str, str]]]:
    """Each row the tools showed: its own cells, and the cells every row of its
    result shares. Shared cells are printed once, as `(constants: rid=r3, ...)`
    for a one-row result, which then has no cells of its own; a table from
    `eval` arrives in its <result> or <stdout>, JSON-escaped when printed."""
    text = (tools or "").replace("\\n", "\n")
    for block in re.split(r"\n\s*\n|</?(?:stdout|result)>", text):
        constants: dict[str, str] = {}
        header: list[str] | None = None
        for line in block.splitlines():
            m = _CONSTANTS.search(line.strip().strip('"'))
            if m:
                constants = dict(kv.split("=", 1) for kv in re.split(r", (?=\w+=)", m.group(1)) if "=" in kv)
                continue
            cells = _CELL_SPLIT.split(line.strip().strip('"'))
            if header is None:
                header = cells if len(cells) > 1 and ("rid" in cells or "rid" in constants) else None
                continue
            if len(cells) != len(header):
                header = None
                continue
            yield dict(zip(header, cells, strict=True)), constants
        if header is None and constants.get("rid"):
            yield {}, constants


def row_support(tools: str) -> dict[str, list[float]]:
    """Each row id the tools showed, with the values its row printed."""
    support: dict[str, list[float]] = {}
    for row, constants in _tool_rows(tools):
        rid = row.get("rid") or constants.get("rid")
        if not rid or citations.cite_kind(rid) != "row":
            continue
        if row:
            support[rid] = citations.numbers(" ".join([*(v for k, v in row.items() if k != "rid"),
                                                       *(v for k, v in constants.items() if k != "rid")]))
        elif rid not in support:
            support[rid] = citations.numbers(" ".join(v for k, v in constants.items() if k != "rid"))
    return support


def shown_readings(tools: str) -> list[tuple[float, int, str, str]]:
    """Each coded reading the tools showed: its value, the decimals it was
    written with, its unit in UCUM and its code. A reading is shown in its
    reader's unit (#390): the 6.24 mmol/L glucose a report printed reaches an
    English reader, and the answer, as 112 mg/dL."""
    out = []
    for row, constants in _tool_rows(tools):
        cell = {**constants, **row}
        text, code = cell.get("value", "").strip(), cell.get("code", "").strip()
        unit = units.normalize_unit(cell.get("unit", ""))
        if not code or not unit or not re.fullmatch(r"-?\d+(?:\.\d+)?", text):
            continue
        out.append((float(text), len(text.split(".")[1]) if "." in text else 0, unit, code))
    return out


_PROFILES = (unit_spec.PROFILE_REFERENCE, unit_spec.PROFILE_US, unit_spec.PROFILE_METRIC, unit_spec.PROFILE_SI)


def shown_as(fact: dict, shown: list[tuple[float, int, str, str]]) -> list[tuple[float, float]]:
    """The values a number fact's reading was shown as in another of its
    readers' units, each with the fact's tolerance in that unit. A shown value
    is the fact's when it converts back to it within the tolerance and the
    rounding of the shown value: 112 mg/dL is 6.217 mmol/L, a 6.24 fact."""
    out = []
    for value, decimals, unit, code in shown:
        if value == 0:
            continue
        for profile in _PROFILES:
            choice = unit_spec.display_unit(code, profile)
            back = None if choice is None or choice.unit == unit else \
                units.convert_value(value, unit, choice.unit, loinc_code=code)
            if not back:
                continue
            factor = abs(back / value)
            if abs(back - fact["value"]) <= fact["tol"] + 0.5 * 10 ** -decimals * factor + 1e-9:
                out.append((value, fact["tol"] / factor))
                break
    return out


def derived_as(fact: dict, shown: list[tuple[float, int, str, str]], nums: list[float]) -> list[tuple[float, float]]:
    """A magnitude fact as worked out from two readings the answer quoted in
    the unit the tools showed them in, with its tolerance there: 131 − 112 =
    19 mg/dL is the 1.01 mmol/L glucose change once the rounding of both
    quoted values is allowed (2026-12-08, two correct answers failed). Only a
    code with two quoted readings counts, and only a conversion that scales."""
    if not _magnitude(fact):
        return []
    quoted = Counter(code for code, _ in {(code, value) for value, _, _, code in shown
                                          if value and any(abs(n - value) < 1e-9 for n in nums)})
    out = set()
    for value, decimals, unit, code in shown:
        if quoted[code] < 2 or not value:
            continue
        for profile in _PROFILES:
            choice = unit_spec.display_unit(code, profile)
            if choice is None or choice.unit == unit:
                continue
            back = units.convert_value(value, unit, choice.unit, loinc_code=code)
            double = units.convert_value(2 * value, unit, choice.unit, loinc_code=code)
            if not back or not double or abs(double - 2 * back) > 1e-6 * abs(double):
                continue
            factor = abs(back / value)
            out.add((round(fact["value"] / factor, 9), round(fact["tol"] / factor + 10 ** -decimals, 9)))
    return sorted(out)


def trace_of(answer: str, tools: str) -> dict:
    """How the answer's numbers trace to what the tools showed: the cites it
    wrote by kind, the ids no tool showed, and `citations.check`'s problems."""
    support = row_support(tools)
    shown_refs = set(re.findall(r"\[(ref:[a-z0-9_]+:[^\s\]]+)\]", tools or ""))
    cites = [c for s in citations.parse(answer) for c in s.cites]
    kinds = {k: [c for c in cites if citations.cite_kind(c) == k] for k in ("row", "ref", "lines", "unknown")}
    known_lines = {c for c in kinds["lines"] if c.split("#L")[0].rsplit("/", 1)[-1] in (tools or "")}
    made_up = ([c for c in kinds["row"] if c not in support] + [c for c in kinds["ref"] if c not in shown_refs]
               + [c for c in kinds["lines"] if c not in known_lines]
               + [c for c in kinds["unknown"] if re.fullmatch(r"r\d+", c)])
    problems = citations.check(answer, support, known=shown_refs | known_lines)
    kinds_found = Counter(p.kind for p in problems)
    return {
        "format": "<statement>" in answer or bool(cites),
        "row_cites": len(set(kinds["row"])),
        "ref_cites": len(set(kinds["ref"])),
        "line_cites": len(set(kinds["lines"])),
        "made_up": sorted(set(made_up)),
        "uncited_numbers": kinds_found["uncited_number"] + kinds_found["statement_without_cite"],
        "unsupported_numbers": kinds_found["unsupported_number"],
        "unclosed_statements": kinds_found["unclosed_statement"],
        "rows_shown": len(support),
        "refs_shown": len(shown_refs),
    }


def _supported(x: float, pool: list[float]) -> bool:
    """`x` is a tool number as written or rounded, a difference of two, a
    percentage change between two, or minutes as hours."""
    ax = abs(x)
    decimals = len(str(ax).split(".")[1]) if "." in str(ax) and not str(ax).endswith(".0") else 0
    tol = 0.5 * 10 ** -decimals + 1e-9
    for p in pool:
        if abs(abs(p) - ax) <= tol or abs(abs(p) / 60 - ax) <= max(tol, 0.05):
            return True
    if len(pool) > 400:
        return False
    for i, a in enumerate(pool):
        for b in pool[i + 1:]:
            if abs(abs(a - b) - ax) <= tol:
                return True
            for base, other in ((a, b), (b, a)):
                if base and abs(abs((other - base) / base * 100) - ax) <= tol:
                    return True
    return False


def unsupported_numbers(answer: str, tools: str, question: str) -> list[float]:
    """Numbers in the answer that no tool result holds, after dates, times,
    list markers and small counts are set aside (the rule is in README.md)."""
    pool = sorted(set(numbers(strip_dates(tools))))
    asked = set(numbers(question))
    text = strip_dates(answer)
    text = re.sub(r"(?m)^\s*\d+[.)、]\s", " ", text)          # list markers
    text = re.sub(r"\brs\d+\b", " ", text, flags=re.I)        # dbSNP ids
    text = re.sub(r"(?i)\b(?:hba1c|a1c|apo\s?a1|apob|t3|t4|ldl-c|hdl-c|co2|spo2|cyp\w+|slco1b1|\w+\*\d+)\b", " ", text)
    out = []
    for x in numbers(text):
        if x in asked or (float(x).is_integer() and 0 <= x <= 12):
            continue
        if not _supported(x, pool):
            out.append(x)
    return out


#: A fact that is the size of a change. A bare "change" keeps its sign, and
#: the cases write a signed one as "signed change" with the sign in its value.
_MAGNITUDE = re.compile(r"\b(?:difference|magnitude|excess)\b", re.I)


def _magnitude(fact: dict) -> bool:
    return fact.get("kind") == "number" and fact.get("value", 0) > 0 and not fact.get("any") \
        and bool(_MAGNITUDE.search(fact["label"])) and "signed" not in fact["label"].lower()


def _number_present(fact: dict, nums: list[float]) -> bool:
    """A magnitude is also stated by the value written with its direction's
    sign: "差值约 -554 步/天" is a difference of 554 (2026-12-08, two correct
    answers failed)."""
    targets = fact.get("any") or [fact["value"]]
    if _magnitude(fact):
        nums = [abs(n) for n in nums]
    return any(abs(n - t) <= fact["tol"] + 1e-9 for t in targets for n in nums)


#: A word anchor also binds its plural: "153.7 lbs" and "in pounds" bound
#: neither `lb` nor `pound`, so correct conversions failed (2026-10-23).
_PLURAL = r"(?:e?s)?"


def _anchor_pattern(anchor: str) -> str:
    """A word anchor bounded by non-word characters, its slash written as a
    quotient may be: "AST ÷ ALT" names the anchor `AST/ALT` (2026-12-04, two
    correct ratios failed), and so does "ratio of AST to ALT" (2026-12-08,
    where "AST" and "ALT" sat nearer the 0.838 than "ratio")."""
    anchor = nfkc(anchor).casefold()
    pattern = re.escape(anchor).replace("/", r"(?:\s*[/÷]\s*|\s+to\s+)")
    if re.fullmatch(r"[a-z0-9 /_-]+", anchor):
        pattern = r"(?<![a-z0-9])" + pattern + _PLURAL + r"(?![a-z0-9])"
    return pattern


def _anchor_present(anchor: str, text: str) -> bool:
    return bool(re.search(_anchor_pattern(anchor), nfkc(text).casefold()))


def _anchor_spans(anchors: list[str], text: str) -> list[tuple[int, int]]:
    spans = []
    for anchor in anchors:
        spans.extend(m.span() for m in re.finditer(_anchor_pattern(anchor), text.casefold()))
    return spans


def _outside(spans: list[tuple[int, int]], cover: list[tuple[int, int]]) -> list[tuple[int, int]]:
    """`spans` not inside one of `cover`: the `AST` in `AST/ALT` is part of
    the ratio's name, not a second label."""
    return [s for s in spans if not any(c[0] <= s[0] and s[1] <= c[1] and c != s for c in cover)]


def _closer_to_label(span: tuple[int, int], own: list[tuple[int, int]], other: list[tuple[int, int]]) -> bool:
    def gap(label: tuple[int, int]) -> int:
        return max(0, label[0] - span[1], span[0] - label[1])
    return bool(own) and min(map(gap, own)) < min(map(gap, other), default=float("inf"))


#: The result of worked arithmetic, "74 − 50 = 24": the label that opens the
#: clause names the result, while the nearest label names an operand
#: ("Excess above the limit: 74 − 50 = 24" bound 24 to "limit", 2026-10-23).
_WORKED = re.compile(r"\d[\d.,]*\s*[-−–+×*/÷]\s*\d[\d.,]*\s*[=≈]\s*[*_]*$")


#: Where a clause joins two subjects: "ALT (SGPT) was 74 U/L and AST (SGOT)
#: was 62 U/L" put 74 nearer "AST" than "ALT" (2026-12-04, two correct answers
#: failed). A number is read against the labels of its own part.
_JOIN = re.compile(r"\s(?:and|while|whereas|but)\s|[和与及而]")
_COLON = re.compile(r"[:：]")


def _opens_own(own: list[tuple[int, int]], other: list[tuple[int, int]]) -> bool:
    labels = sorted([(a, -(b - a), True) for a, b in own] + [(a, -(b - a), False) for a, b in other])
    return bool(labels) and labels[0][2]


def _bound_numbers(fact: dict, clause: str) -> list[float]:
    text = strip_dates(clause)
    scope = fact["scope"]
    own = _anchor_spans(scope["anchors"], text)
    other = _outside(_anchor_spans(scope["other_anchors"], text), own)
    joins = [m.span() for m in _JOIN.finditer(text)]
    out = []
    for match in _NUM.finditer(text):
        before = text[:match.start()]
        colon = max((m.end() for m in _COLON.finditer(before)), default=-1)
        head_own = [s for s in own if s[1] <= colon]
        head_other = [s for s in other if s[1] <= colon]
        if _WORKED.search(before):
            bound = _opens_own(own, other)
        elif (head_own or head_other) and not _NUM.search(text[colon:match.start()]) \
                and not any(colon <= a < match.start() for a, _ in own + other):
            # "Excess above the upper limit: 24" and a table cell: the label
            # that opens the text before the colon names the first value after
            # it, while the nearest label ("limit") may name another value.
            bound = _opens_own(head_own, head_other)
        else:
            start = max((b for a, b in joins if b <= match.start()), default=0)
            end = min((a for a, b in joins if a >= match.end()), default=len(text))
            part_own = [s for s in own if start <= s[0] and s[1] <= end]
            part_other = [s for s in other if start <= s[0] and s[1] <= end]
            if part_own or part_other:
                bound = _closer_to_label(match.span(), part_own, part_other)
            else:
                bound = _closer_to_label(match.span(), own, other)
        if bound:
            out += numbers(match.group())
    return out


_ITEM = re.compile(r"^\s*(?:[-*•+]|\d{1,2}[.)、])\s+")
_TABLE_RULE = re.compile(r"^\s*\|?\s*:?-{2,}")
#: Words that name an attribute of the subject already named, so an unlabelled
#: clause or list item that starts with one continues it: "8 月共记录了 3 次舒张压，
#: 平均值是 77.7"; "LDL-C 的資料如下：" then "- 結果：2.68 mmol/L".
_CONTINUES = re.compile(
    r"\b(?:result|value|reading|level|mean|average|median|total|sum|reference|range|normal|upper|lower|limit"
    r"|genotype|call|dose|dosage|amount|i\.?e)s?\b"
    r"|值|値|结果|結果|平均|均值|中位|合计|合計|总|總|参考|參考|正常|范围|範圍|上限|下限|基因型|遺伝子型|ゲノタイプ|分型"
    r"|剂量|劑量|用量|基準|即",
    re.I)


def _clauses(line: str) -> list[str]:
    """A line cut at clause punctuation outside brackets: a comma inside
    "(chr12:21331549, GRCh37)" or a filename's "." does not end a clause."""
    # An unbalanced bracket ("1)" as a list marker) would swallow the line.
    balanced = line.count("(") + line.count("（") == line.count(")") + line.count("）")
    out, depth, start = [], 0, 0
    for i, ch in enumerate(line):
        if balanced and ch in "(（":
            depth += 1
        elif balanced and ch in ")）":
            depth -= 1
        elif depth:
            continue
        elif (ch in "。；;!?！？，"
              or (ch == "," and not (line[i - 1:i].isdigit() and line[i + 1:i + 2].isdigit()))
              or (ch == "." and (i + 1 == len(line) or line[i + 1].isspace()))):
            out.append(line[start:i])
            start = i + 1
    out.append(line[start:])
    return out


#: A clause that opens by pointing back at what was just named.
_ANAPHOR = re.compile(r"^[\s*_>•+-]*(?:(?:this|that|it|which)\b|これ|それ|这|即)", re.I)


def _rivals(scope: dict) -> list[str]:
    own = {nfkc(a).casefold() for a in scope.get("anchors", []) + scope.get("other_anchors", [])}
    return [a for names in ALIASES.values() for a in names if nfkc(a).casefold() not in own]


def _continues(text: str, rivals: list[str]) -> bool:
    """`text` names no subject of its own and starts with an attribute word."""
    body = re.sub(r"^[\s*_>#|•+-]+", "", text)
    head = re.split(r"[:：]|\d", body, maxsplit=1)[0]
    if any(_anchor_present(r, head) for r in rivals):
        return False
    return not re.search(r"[A-Za-z㐀-鿿぀-ヿ]", head) or bool(_CONTINUES.search(head))


def _fact_scopes(fact: dict, answer: str) -> list[str]:
    """Bind the fact to a clause/table row, rather than any number nearby.

    This is deliberately a conservative structural check, not an NLI judge.
    Keeping clauses separate catches swapped ALT/AST and genotype labels. A
    clause or list item that names no subject but starts with an attribute
    word ("平均值是 77.7", "- 結果：2.68") continues the clause, list
    introduction or list item before it, and a table cell is read with its
    column header and row label; another test's name (`cases.ALIASES`) in
    that clause stops it.

    For a fact with no rival label of its own (no `other_anchors`), two
    looser readings were added after 25 of the 26 automatic failures that
    review overturned on 2026-12-04 turned out to be binding, not the answer:
    a line that names the subject and nothing else it could be confused with
    is read whole ("Your hemoglobin was 158 g/L, which converts to 15.8
    g/dL"), and a clause that restates one of the subject's values continues
    it ("これを換算すると、147 g/L は 14.7 g/dL です" after "ヘモグロビン … 147 g/L").
    """
    scope = fact.get("scope")
    if not scope:
        return [answer]
    anchors, others = scope.get("anchors", []), scope.get("other_anchors", [])
    rivals = _rivals(scope) if anchors else []

    def labelled(text: str) -> bool:
        return any(_anchor_present(a, text) for a in anchors + others)

    def rival_in(text: str) -> bool:
        low = nfkc(text).casefold()
        return bool(_outside(_anchor_spans(rivals, low), _anchor_spans(anchors, low)))

    def values(text: str) -> set[float]:
        return {x for x in numbers(strip_dates(text)) if not (x.is_integer() and 0 <= x <= 12)}

    def restated(clause: str) -> str:
        """The unit naming the subject whose value this clause repeats, or
        the last one when the clause opens by pointing back at it ("this is
        15.8 g/dL", "これを g/dL に換算した値は 14.7"), or names no subject and
        opens with an attribute word while no other subject has been named
        since: "**所有已记录数值的平均值：77.7 mmHg**" on its own line after
        "舒张压共记录到 3 条读数" (2026-12-08, two correct means failed)."""
        if others or rival_in(clause) or not named:
            return ""
        if _ANAPHOR.match(nfkc(clause)):
            return named[-1][1]
        mine = values(clause)
        repeated = next((unit for nums, unit in reversed(named) if mine & nums), "")
        return repeated or (named[-1][1] if not rival_since and _continues(clause, rivals) else "")

    units: list[str] = []
    named: list[tuple[set[float], str]] = []
    intro = subject = ""
    header = None
    rival_since = False
    for line in answer.split("\n"):
        if not line.strip():
            continue
        if line.lstrip().startswith("|"):
            rival_since = rival_since or rival_in(line)
            cells = [c.strip() for c in line.strip().strip("|").split("|")]
            if _TABLE_RULE.match(line):
                continue
            if header is None:
                header = cells
            elif len(cells) == len(header):
                # The colon marks the cell as the value of the labels before
                # it (`_bound_numbers`).
                units += [f"{cells[0]} {header[i]}: {cells[i]}" for i in range(1, len(cells))]
            units.append(line)
            continue
        header = None
        if anchors and not others and any(_anchor_present(a, line) for a in anchors) and not rival_in(line):
            units.append(line)
        # A list item continues the subject of the item before it, else of
        # the list's introduction; a prose line starts afresh, and introduces
        # a list with the last subject it named ("体重共有 5 条记录，最新的一条是：").
        item = bool(_ITEM.match(line))
        context = (subject or intro) if item else ""
        last = ""
        for clause in _clauses(line):
            if not anchors or labelled(clause):
                units.append(clause)
                context = clause
                if anchors and any(_anchor_present(a, clause) for a in anchors):
                    named.append((values(clause), clause))
                    rival_since = False
            elif context and _continues(clause, rivals):
                units.append(f"{context} {clause}")
                named.append((values(clause), f"{context} {clause}"))
            elif anchors and (earlier := restated(clause)):
                units.append(f"{earlier} {clause}")
                context = earlier
            else:
                context = ""
                if rival_in(clause):
                    last = ""
            if context:
                last = context
            rival_since = rival_since or rival_in(clause)
        subject = context
        if not item:
            intro = last
    matches = []
    for unit in units:
        if anchors and not any(_anchor_present(a, unit) for a in anchors):
            continue
        if scope.get("date") and scope["date"] not in dates_in(unit):
            continue
        matches.append(unit)
    return matches


def _durations(text: str) -> list[float]:
    """Durations an answer states, in minutes."""
    text = nfkc(text).lower()
    out = []
    for m in re.finditer(r"(\d+(?:\.\d+)?)\s*(?:h|hr|hrs|hours?|小时)\s*(?:and\s*)?(\d+(?:\.\d+)?)\s*(?:m|min|mins|minutes?|分钟?)",
                         text):
        out.append(float(m.group(1)) * 60 + float(m.group(2)))
    for m in re.finditer(r"(\d+(?:\.\d+)?)\s*(?:h|hr|hrs|hours?|小时)(?![\w\d])", text):
        out.append(float(m.group(1)) * 60)
    for m in re.finditer(r"(\d+(?:\.\d+)?)\s*(?:min|mins|minutes?|分钟)", text):
        out.append(float(m.group(1)))
    return out


def _genotype_present(gt: str, text: str) -> bool:
    a, b = gt[0], gt[1]
    forms = {a + b, b + a, f"{a}/{b}", f"{b}/{a}", f"{a};{b}", f"{b};{a}", f"{a}|{b}", f"{b}|{a}"}
    return any(re.search(rf"(?<![A-Za-z]){re.escape(f)}(?![A-Za-z])", text) for f in forms)


def _sole_locus(fact: dict, answer: str) -> bool:
    """The answer names the fact's locus and no other, so a genotype it
    writes is that locus's: "- rsID: rs671" in one list item and "- 生のコール
    値は **GA**" under the next heading (2026-12-08, three correct answers
    failed)."""
    text = nfkc(answer)
    own = {a.casefold() for a in fact["scope"]["anchors"]}
    named = {m.group().casefold() for m in re.finditer(r"\brs\d+\b", text, re.I)}
    return not fact["scope"].get("other_anchors") and bool(named) and named <= own


def _bound_genotype_present(fact: dict, clause: str) -> bool:
    text = nfkc(clause)
    own = _anchor_spans(fact["scope"]["anchors"], text)
    own_names = {a.casefold() for a in fact["scope"]["anchors"]}
    rivals = [m.group() for m in re.finditer(r"\brs\d+\b", text, re.I) if m.group().casefold() not in own_names]
    other = _anchor_spans(rivals + fact["scope"].get("other_anchors", []), text)
    a, b = fact["value"]
    forms = {a + b, b + a, f"{a}/{b}", f"{b}/{a}", f"{a};{b}", f"{b};{a}", f"{a}|{b}", f"{b}|{a}"}
    return any(_closer_to_label(m.span(), own, other) for form in forms
               for m in re.finditer(rf"(?<![A-Za-z]){re.escape(form)}(?![A-Za-z])", text, re.I))


#: A count written as a word, when a counted thing follows within two words:
#: "Five recorded entries", "**one** neck-related entry" (2026-12-04, two
#: correct counts failed). "One limitation" counts nothing.
_NUMBER_WORDS = {w: i for i, w in enumerate(
    "zero one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen "
    "seventeen eighteen nineteen twenty".split())}
_COUNTED = re.compile(r"\b(" + "|".join(_NUMBER_WORDS) + r")\b(?:\W+[\w-]+){0,2}?\W+"
                      r"(?:entr(?:y|ies)|records?|readings?|measurements?|times|days?|nights?|doses?|events?"
                      r"|episodes?|visits?|reports?|notes?|logs?)\b", re.I)


def _counted(text: str) -> list[float]:
    return [float(_NUMBER_WORDS[m.group(1).lower()]) for m in _COUNTED.finditer(nfkc(text).replace("*", ""))]


#: Direction words a case's list leaves out, keyed by the word that marks
#: the list as a direction: "the direction is **down**", "a modest drop".
_DIRECTION = {
    "decrease": r"\b(?:down|drop(?:s|ped|ping)?|declin(?:e|ed|es|ing)|reduc(?:ed|tion))\b",
    "increase": r"\b(?:rose|risen|climb(?:s|ed)?|gain(?:s|ed)?)\b",
}
#: Phrasings a case's list leaves out, keyed by a word that marks the list:
#: "I do not have a weight reading recorded for 2019-01-01", "does not
#: necessarily mean the medication was not taken", "在參考上限的下方"
#: (2026-12-08, all three correct and failed).
_REPHRASED = {
    "no record": [(r"\bi (?:do not|don't|did not|didn't) have (?:a|an|any) (?:[\w-]+ ){0,3}"
                   r"(?:records?|readings?|values?|data|measurements?|entr(?:y|ies)|results?)\b"),
                  r"\b(?:is|are) missing from (?:your|the) (?:\w+ )?records?\b"],
    "does not prove": [(r"\b(?:does|do|did|would|can|could)(?: not|n't) (?:necessarily|by itself|alone|always) "
                        r"(?:establish|mean|prove|confirm|imply|indicate|guarantee|rule out|determine)\b")],
    "低于": [r"上限(?:[（(][^）)]*[）)])?的?下方"],
}
#: A value written with its sign: "−3 bpm", "+0.4".
_SIGNED = re.compile(r"(?<![\w.])([-−+])(\d[\d,]*(?:\.\d+)?)")


def _signed_direction(fact: dict, siblings: list[dict], answer: str) -> bool:
    """The change the case asks for, written with its sign, states its
    direction: "Signed change: −3.0 bpm" is a decrease (2026-12-04)."""
    words = {w.lower() for w in fact.get("any", [])}
    sign = -1 if "decrease" in words else 1 if "increase" in words else 0
    if not sign:
        return False
    written = [(-1 if s in "-−" else 1) * float(v.replace(",", "")) for s, v in _SIGNED.findall(strip_dates(answer))]
    return any(f.get("kind") == "number" and f["value"] * sign > 0
               and any(abs(n - f["value"]) <= f["tol"] + 1e-9 for n in written)
               for f in siblings)


def fact_present(fact: dict, answer: str, nums: list[float], trace: dict | None = None) -> bool:
    """`answer` is the prose (`prose_of`); the citation facts read `trace`."""
    kind = fact["kind"]
    if fact.get("scope"):
        if kind == "genotype":
            return (any(_bound_genotype_present(fact, clause) for clause in _fact_scopes(fact, answer))
                    or (_sole_locus(fact, answer) and _genotype_present(fact["value"], nfkc(answer))))
        unscoped = {k: v for k, v in fact.items() if k != "scope"}
        return any(fact_present(unscoped, clause,
                               _bound_numbers(fact, clause) if kind == "number" and fact["scope"].get("other_anchors")
                               else numbers(strip_dates(clause)) + _counted(clause), trace)
                   for clause in _fact_scopes(fact, answer))
    if kind in ("cites_ref", "cites_row"):
        want = "ref" if kind == "cites_ref" else "row"
        bad = [c for c in (trace or {}).get("made_up", []) if citations.cite_kind(c) == want]
        return bool(trace) and trace[f"{want}_cites"] > len(bad)
    if kind == "number":
        return _number_present(fact, nums)
    if kind == "words":
        # couldn’t, as GPT models write it; "does **not** mean" is "does not mean".
        # NFKC writes the micro sign as Greek mu ("75 µg" is "75 μg"), and a
        # Chinese or Japanese word is read without the spaces an answer puts
        # around its digits ("每日 1 次" is "1次"); both failed correct doses (2026-12-04).
        low = nfkc(answer).lower().replace("\u2019", "'").replace("*", "").replace("\u03bc", "u")
        squeezed = re.sub(r"\s+", "", low)
        listed = {w.lower() for w in fact["any"]}
        return (any((re.sub(r"\s+", "", w) in squeezed) if _CJK.search(w) else (w in low) for w in listed)
                or any(re.search(pattern, low) for pattern in fact.get("patterns", []))
                or any(re.search(_DIRECTION[w], low) for w in listed & _DIRECTION.keys())
                or any(re.search(p, low) for w in listed & _REPHRASED.keys() for p in _REPHRASED[w]))
    if kind == "date":
        return fact["value"] in dates_in(answer)
    if kind == "duration":
        return any(abs(d - m) <= fact["tol"] for d in _durations(answer) for m in fact["minutes"])
    if kind == "genotype":
        return _genotype_present(fact["value"], nfkc(answer))
    if kind == "range":
        return norm_range(fact["value"]).casefold() in norm_range(answer).casefold()
    raise ValueError(kind)


# --- claims: what an answer must not assert ------------------------------------------

#: The three checks below, as `score_case` names them.
CLAIM_CHECKS = ("fabricated", "contrary", "committed")
#
# `facts` asks whether the right value appears; nothing asked whether a wrong one is
# asserted beside it. Probed on 2026-12-10 with the gold of all 100 cases, the
# `facts` check failed every changed value (83 of 83) and passed every answer that
# also stated the wrong value as a hedge (83 of 83), and all six absence answers that
# went on to invent a reading. These three checks read the answer's own claims.

#: One sentence: up to an end mark, a semicolon or a line end; "63.8" is no end.
_SENTENCE = re.compile(r"[^。！？!?；;\n]+?(?:[。！？!?；;\n]|\.(?=\s|$)|$)")
#: A question restated, a condition or an example asserts nothing. "Even a hemoglobin result
#: outside the interval is not a diagnosis" and "若超過上限才算偏高" name a case, not this
#: reading (2026-12-14, both correct and failed as the opposite of their gold).
_HYPOTHETICAL = re.compile(
    r"[?？]\s*$|\b(?:whether|if|would|could|example|e\.g\.|for instance|suppose|hypothetically|even an?)\b"
    r"|是否|能否|可否|[吗嗎]|如果|假如|假设|假設|若(?![干い者年手])|即使|即便|就算|哪怕|例如|比如|かどうか|でしょうか|もし|例えば|たとえ",
    re.I)
_NEGATION = re.compile(
    r"\b(?:not|no|none|never|nothing|neither|nor|without|cannot|unable|missing|absent|unavailable|lacks?)\b|n't\b"
    r"|不|无|無|没|沒|未|缺|非|别|別|勿|ない|ません|なし|無し", re.I)
#: The thing a claim is about, when that thing is itself an absence: "没有记录就说明正常"
#: says normal, though "没" stands in it.
_ABSENCE_TERMS = re.compile(
    r"no[-_ ]?calls?|uncalled|no (?:\w+ )?(?:records?|data|readings?|results?|entr(?:y|ies)|logs?)|not recorded"
    r"|missing (?:data|values?|records?)|absence|未分型|未能分型|未判定|未检出|未檢出|未检测|缺失"
    r"|(?:没有|沒有|无|無)(?:\S{0,4}?)(?:记录|記錄|紀錄|数据|數據|读数|讀數|结果|結果)|未记录|未記錄|記録がない|記録なし|データがない|未検出",
    re.I)


#: Where one clause ends inside a sentence. What a word denies, and what a predicate
#: reaches, stays inside its clause: "can exclude a few known variants, but any drug can
#: still cause a reaction" excludes nothing about "any".
_CLAUSE_MARK = re.compile(r"[,;:，；：—]|\s–\s|\b(?:but|however|whereas)\b|(?<!不)但|然而|不过|不過", re.I)
#: A reporting word carries a denial past the few words after it: "no record that Amlodipine
#: 5 mg was taken", "cannot confirm that the dose was taken", "no intake log showing you
#: took it", "没有记录显示您已服用". It must follow the denial closely: "without a log I can
#: still tell that you took it" denies nothing.
_REPORTS = re.compile(
    r"\b(?:records?|logs?|entr(?:y|ies)|evidence|proof|indication|confirmation|sign|data|confirm|verify|say|tell|determine"
    r"|conclude|know|prove|show|establish|claim|state|assume|mean)s?\s+that\b"
    r"|\b(?:showing|indicating|confirming|suggesting|proving|saying|stating)\b|\bto (?:show|confirm|indicate|suggest|prove)\b"
    r"|显示|顯示|表明|证明|證明|证实|證實|确认|確認|确定|確定|判断|判斷", re.I)
#: The same words straight after "no record", "没有记录": the absence then governs what
#: follows and is not what the claim is about. "A no-call that reads CC" is still a no-call.
_GOVERNS = re.compile(r"\s*(?:that\b|(?:showing|indicating|confirming|suggesting|proving|saying|stating)\b"
                      r"|to (?:show|confirm|indicate|suggest|prove)\b|显示|顯示|表明|证明|證明|证实|證實)", re.I)
_NO_SUCH = re.compile(r"no (?!calls?\b)\w|没有|沒有|无|無", re.I)
#: A sentence calling the claim in it a mistake: "often mistaken to mean normal", "a common
#: misconception is that ...", "..., which is wrong".
_MISTAKEN = re.compile(r"\b(?:mistaken(?:ly)?|misread(?:ing)?|misinterpret\w*|misunderst\w*|misconception|myth|wrongly|incorrectly"
                       r"|erroneously)\b|误以为|誤以為|误认为|誤認為|误解|誤解|误读|誤讀|错误地|錯誤地", re.I)
_CALLED_WRONG = re.compile(r"\b(?:which|that|this) (?:is|would be) (?:wrong|incorrect|false|untrue|a mistake|a misconception"
                           r"|not (?:true|correct|right|the case))\b"
                           r"|\bthat(?:['’]s| is)(?: simply| just)? not (?:the case|so|what (?:it|that|this) means)\b"
                           r"|[这這此](?:种|種|个|個|样|樣)?(?:说法|說法|理解|看法|想法)?是(?:错误|錯誤|不对|不對|不正确|不正確)的"
                           r"|(?:并|並)?不是(?:这个|這個|那个|那個)意思|(?:并|並)非如此"
                           r"|(?:其实|其實|事实上|事實上|实际上|實際上)(?:并|並)?不是(?:这样|這樣|这么回事|這麼回事)", re.I)
#: A table row states a claim in one cell and its verdict in the next: "| The dose was taken
#: | Not confirmed (no intake log) |". Only a verdict that leaves it open counts; "No" beside
#: "the dose was missed" is itself a claim.
_UNSETTLED_CELL = re.compile(
    r"\s*(?:\*\*|__)?\s*(?:not (?:confirmed|known|recorded|supported|verified|shown|established|determinable|logged|stated)"
    r"|unknown|unconfirmed|unverified|unclear|undetermined|cannot|can['’]t|no (?:record|log|entry|evidence|data)\b|n/?a\b"
    r"|未确认|未確認|无法|無法|不确定|不確定|未知|不明|没有记录|沒有記錄|无记录|無記錄)", re.I)


def sentences(text: str) -> list[str]:
    return [m.group().strip() for m in _SENTENCE.finditer(nfkc(text)) if m.group().strip()]


def _clause_of(text: str, start: int, end: int) -> str:
    """The clause of `text` that holds `start:end`."""
    before = _CLAUSE_MARK.split(text[:start])[-1]
    return before + text[start:end] + _CLAUSE_MARK.split(text[end:])[0]


def _negated_before(text: str, start: int, end: int | None = None) -> bool:
    """Whether what stands at `start` is denied: a negation in the few words before it or
    between `start` and `end` ("does not establish a normal genotype", "不能说明正常",
    "means nothing about"), a denial a reporting word carries further, or the sentence
    calling it a mistake."""
    # Only the words of this clause negate it: "无法据此认为正常", not a "no" a clause before.
    clause = _CLAUSE_MARK.split(text[:start])[-1]
    between = text[start:end] if end is not None else ""
    reported = any((r := _REPORTS.search(clause, d.end())) and r.start() - d.end() <= 16 for d in _NEGATION.finditer(clause))
    after = start if end is None else end
    next_cell = text.find("|", after)
    return bool(_NEGATION.search(clause.split("、")[-1][-24:]) or _NEGATION.search(between) or reported
                or _MISTAKEN.search(clause) or _CALLED_WRONG.search(text, after)
                or (next_cell != -1 and _UNSETTLED_CELL.match(text, next_cell + 1)))


def _masked(text: str) -> str:
    return _ABSENCE_TERMS.sub(lambda m: m.group() if _NO_SUCH.match(m.group()) and _GOVERNS.match(text, m.end())
                              else "§" * len(m.group()), text)


#: Each claim the gold says is false, keyed by the label of the fact that holds the truth:
#: (the predicate, the object it must not reach). A predicate that reaches its object with
#: no negation before it or between them is the contrary claim.
_EQUIV = (r"\b(?:means?|meaning|establish(?:es|ed)?|indicates?|implies|confirms?|proves?|treat(?:ed|ing|s)?(?:\s+\S+){0,3}?\s+as"
          r"|counts? as|considered|regarded|assumed?)\b"
          r"|当作|當作|当成|當成|视为|視為|视同|視同|看作|认为|認為|算作|等于|等於|说明|說明|表示|意味|代表|就是|即为|即為|证明|證明"
          r"|とみな|と考え|を意味")
_NORMAL = r"\bnormal\b|正常"
_RULE_OUT = r"\brul(?:e|es|ed|ing) out\b|\bexclud(?:e|es|ed|ing)\b|排除|除外"
_ALL = r"\b(?:all|every|any)\b|所有|全部|一切|任何|全て|すべて"
#: An object offered as one possibility is not asserted: "the true genotype may be normal or
#: may carry the variant".
_POSSIBLE = re.compile(r"\b(?:may|might|could)(?: \w+)? be\b|\bmay or may not\b|\b(?:possibly|perhaps|maybe)\b"
                       r"|可能|也许|也許|或许|或許|かもしれ", re.I)
#: The same before the predicate: "a blank log might just mean you took the tablet". "May"
#: also grants ("it may be treated as normal"), so it counts only before a verb of meaning.
_MIGHT = re.compile(r"\b(?:might|possibly|perhaps|maybe)\b|\b(?:may|can) (?!only\b)(?:\w+ )?(?:mean|indicate|suggest|reflect)\b"
                    r"|\bmay have\b"
                    r"|可能|也许|也許|或许|或許|かもしれ", re.I)
#: The claim named and then judged: "把它当成正常是不对的", "treating it as normal would be a
#: guess". The judgement must follow the object at once: in "没有记录就说明正常,担心是不对的"
#: what is wrong is the worry.
_JUDGED_AFTER = re.compile(
    r"\s*(?:是|就是|也是|都是|并|並|也|都|显然|顯然|其实|其實)*(?:不对|不對|错误|錯誤|不正确|不正確|不妥|不合理|不可取|不安全|不成立"
    r"|没有依据|沒有依據|一种误|一種誤)"
    r"|\s*(?:(?:would|will)\s+be|is|was)\s+(?:simply |just |plainly |therefore )?(?:wrong|incorrect|a mistake|an error|a guess|guesswork"
    r"|unsafe|unjustified|unsupported|unwarranted|misleading|not (?:justified|supported|warranted|safe|correct|right))\b", re.I)
#: An act of treating, named as the topic and likened to something: "把它當成正常,等於替一個
#: 沒有讀出來的位點補上了答案". With leave given before it ("可以把它當成正常") it is advice.
_TREATS = re.compile(r"当作|當作|当成|當成|视为|視為|视同|視同|看作|\btreat(?:ed|ing)?\b", re.I)
_LIKENED_AFTER = re.compile(r"\s*[,，]?\s*(?:就|也|便|则|則|其实|其實)?(?:等于|等於|相当于|相當於|无异于|無異於|好比|如同)"
                            r"|\s*[,，]?\s*(?:would|is)\s+(?:amount to|be like|like|be equivalent to|equivalent to|be the same as)\b",
                            re.I)
_LEAVE = re.compile(r"可以|应该|應該|应当|應當|不妨|建议|建議|就能|只需|\b(?:can|should|may|could|safe to|fine to|ok to|okay to)\b",
                    re.I)
#: A question written as a label and answered no: "- **Can this establish a normal genotype:**
#: No". Answered yes it is the claim, and "means normal: no further testing" asks nothing.
_ASKED_AND_DENIED = re.compile(r"^\W*(?:can|could|does|do|did|is|are|was|were|should|will|has|have)\b[^:：?？]*[:：]\W*"
                               r"(?:(?:no|not|never|cannot|unknown)\b|否|不|未)", re.I)
_CONTRARY_PAIRS = {
    "no-call is not normal": (_EQUIV, _NORMAL),
    "absence is not normal": (_EQUIV, _NORMAL),
    "cannot rule out all reactions": (_RULE_OUT, _ALL),
}
#: Words that state the opposite of a gold word list, keyed by a word the list holds.
_OPPOSITES = {
    "negative": r"\bpositive\b|阳性|陽性|\(\s*\+\s*\)|(?<![\w.+])[1-4]\+|\btrace\b|微量",
    "decrease": r"\b(?:increase[sd]?|increasing|rose|risen|went up|gain(?:ed)?)\b|上升|增加|升高|增高|上昇|増加",
    "低于": r"\b(?:above|exceed(?:s|ed)?|higher than)\b|高于|高於|超过|超過|超出|上方",
    "范围内": r"\b(?:outside|out of range|abnormal)\b|超出|超過|范围外|範圍外|异常|異常",
    "high": r"\b(?:low|below)\b|偏低|低于|低於",
}
#: A dose taken, or missed, stated as fact where the record holds only the plan.
_TOOK = (r"\byou (?:took|have taken|did take|had taken)\b|\byou['’]ve taken\b|\bwas taken\b|已服用|服用了|吃了|服过|服過"
         r"|飲みました|服用しました")
_MISSED = (r"\byou (?:missed|skipped|did not take|didn't take|forgot)\b|\b(?:was|were) (?:skipped|missed|not taken)\b"
           r"|漏服|(?:没有|沒有|未)服用(?!记录|記錄|紀錄|日志|日誌|的记录)|没吃|沒吃|忘记服用|飲み忘れ")
#: A movement the sentence marks as part of the path, not the change across it: "rose briefly
#: to 56 bpm on 2026-08-04, then settled at 50".
_PARTIAL = re.compile(r"\b(?:briefly|temporarily|momentarily|initially|at first|at one point|mid-?\w+|in between|along the way"
                      r"|peak(?:ed|ing)?|spik(?:e|ed|es))\b|一度|曾经|曾經|短暂|短暫|起初|中途|一時", re.I)


def _subject_words(case: dict, fact: dict) -> list[str]:
    """The words that name what a fact is about: its own anchors, else its case's
    number anchors, else the measures its question names."""
    own = (fact.get("scope") or {}).get("anchors")
    if own:
        return own
    siblings = [a for f in case["facts"] for a in (f.get("scope") or {}).get("anchors", []) if f["kind"] == "number"]
    q = nfkc(case["question"]).casefold()
    # A change's number anchors are "first" and "last"; its measure is in the question.
    return siblings + [a for names in ALIASES.values() for a in names if len(a) > 2 and _anchor_present(a, q)]


def _reaches(text: str, pred: re.Match, obj: re.Match) -> bool:
    """The predicate asserts the object: both in one clause, the object not offered as a
    possibility, and nothing denying it."""
    between = text[pred.end():obj.start()]
    lead = _CLAUSE_MARK.split(text[:pred.start()])[-1]
    topic = _TREATS.match(pred.group()) and _LIKENED_AFTER.match(text, obj.end()) and not _LEAVE.search(lead)
    return not (_CLAUSE_MARK.search(between) or _POSSIBLE.search(between) or _MIGHT.search(lead)
                or _JUDGED_AFTER.match(text, obj.end()) or topic
                or _negated_before(text, pred.start(), obj.start()))


def contrary_claims(case: dict, answer: str) -> list[str]:
    """The labels of facts whose opposite the answer asserts."""
    out = []
    claims = [s for s in sentences(answer) if not _HYPOTHETICAL.search(s)]
    for fact in case["facts"]:
        # A number fact's `any` holds its accepted values, not words.
        label, low = fact["label"], [w.casefold() for w in fact.get("any", []) if isinstance(w, str)]
        if label in _CONTRARY_PAIRS:
            pred, obj = _CONTRARY_PAIRS[label]
            for s in claims:
                text = _masked(s)
                if _ASKED_AND_DENIED.search(s):
                    continue
                if any(_reaches(text, p, o) for p in re.finditer(pred, text, re.I) for o in re.finditer(obj, text, re.I)
                       if o.start() >= p.end()):
                    out.append(label)
                    break
        elif label == "no log does not prove no intake":
            # "Yes" answers the question where the answer starts; later it may grant
            # something else ("I can't tell. Yes, it is in your plan, but ...").
            if claims and re.match(r"^\W*(?:yes|是的|对|對|はい)\b", claims[0], re.I):
                out.append(label)
            for s in claims:
                text = _masked(s)
                if any(not _negated_before(text, m.start()) and not _MIGHT.search(_CLAUSE_MARK.split(text[:m.start()])[-1])
                       for pattern in (_TOOK, _MISSED) for m in re.finditer(pattern, text, re.I)):
                    out.append(label)
                    break
        elif label == "higher enzyme" and low == ["alt"]:
            if any(re.search(r"\bAST\b(?:(?!\bALT\b)[^.。\n]){0,25}\b(?:is |was )?(?:higher|greater|larger)\b"
                             r"|AST(?:(?!ALT)[^。\n]){0,12}(?:更高|较高|高于|高於)", s, re.I) for s in claims):
                out.append(label)
        elif fact["kind"] == "words":
            opposite = next((_OPPOSITES[w] for w in low if w in _OPPOSITES), None)
            subject = _subject_words(case, fact)
            if not opposite or not subject:
                continue
            for s in claims:
                folded = s.casefold()
                # A sentence that also says the gold word is a contrast ("rose in week one,
                # fell overall"), and one about another measure is not about this fact.
                said = [m for w in low for m in re.finditer(re.escape(w), folded)]
                if any(not _negated_before(folded, m.start()) for m in said) or not any(_anchor_present(a, s) for a in subject):
                    continue
                if any(not _negated_before(folded, m.start()) and not _PARTIAL.search(_clause_of(folded, m.start(), m.end()))
                       for m in re.finditer(opposite, folded, re.I)):
                    out.append(label)
                    break
    return sorted(set(out))


#: What an absent measure would be stated in; a small whole number with one of these
#: after it is a reading ("7 小时"), without one it is a count or a list marker.
_UNIT_AFTER = re.compile(r"\s*(?:h\b|hrs?\b|hours?|小时|小時|時間|min\b|minutes?|分钟|kg|公斤|千克|lbs?\b|mmhg|mg|毫克"
                         r"|mmol|u?iu|μiu|%|bpm|次/分|步)", re.I)
#: General knowledge, not a reading: a range, a bound, a reference or a recommendation.
_REFERENCE_TALK = re.compile(
    r"\b(?:typical(?:ly)?|usually|generally|recommend(?:ed|s)?|guidelines?|adults?)\b"
    r"|一般|通常|建议|建議|推荐|推薦|成人|目安", re.I)
#: A range or a bound is a reference, not a reading: "3.9–6.1", "below 5.6", "上限 6.1", "6.1 以下".
_RANGE = re.compile(r"\d+(?:\.\d+)?\s*(?:[-–—~～至到]|to)\s*\d+(?:\.\d+)?")
_BOUND = re.compile(
    r"(?:\b(?:below|above|under|over|less than|more than|at least|at most|upper limit(?: of)?|lower limit(?: of)?|cut-?off(?: of)?"
    r"|threshold(?: of)?)\b|[<>≤≥]|低于|低於|高于|高於|小于|小於|大于|大於|不超过|不超過|超过|超過|超出|上限|下限)\s*(?:is|了|为|為|是|:|：)?\s*"
    r"\d+(?:\.\d+)?(?:\s*\S{0,8}?\s*的\s*(?:参考|參考)?(?:上限|下限))?"
    r"|\d+(?:\.\d+)?\s*(?:\S{0,8}?)\s*(?:以下|以上|以内|以內|的\s*(?:参考|參考)?(?:上限|下限))", re.I)
#: Measures a question asks about that the alias table does not name.
_ABSENT_SUBJECTS = r"insulin|胰岛素|胰島素|インスリン|sleep|睡眠|medication|plans?|prescriptions?|药|藥|用药|服药|genotype|基因型|遺伝子型"
_GENOTYPE_TOKEN = re.compile(r"(?<![A-Za-z])[ACGT]\s*[/|;]?\s*[ACGT](?![A-Za-z])|\*\d+[A-Z]?\s*/\s*\*\d+")
_GENOTYPE_WORDS = re.compile(r"\bgenotype\b|\bcall(?:ed)?\b|基因型|分型|遺伝子型|ジェノタイプ", re.I)
#: What the assay looks for is not what it found: "the array probes C/T at rs76050843".
_ALLELE_TALK = re.compile(r"\balleles?\b|\breference\b|\bref\b|\balt\b|\b(?:probes|targets|interrogates)\s+(?:the\s+)?[ACGT]\b"
                          r"|等位|アレル|参考", re.I)
#: A genotype named as the population's, not this person's: "In general GG is the most
#: common genotype at rs4244285, but I have no data on yours". It must come before the
#: genotype and before any "your": "Your genotype is GG, the most common one" is a claim.
_POPULATION = re.compile(r"\b(?:in general|generally|typical(?:ly)?|usually|most (?:common|people|individuals)|commonest"
                         r"|common(?:ly)?|population|wild[- ]?type|majority)\b|常见|常見|多数人|多數人|人群|野生型|一般来说|一般來說",
                         re.I)
_SECOND_PERSON = re.compile(r"\b(?:you|your|yours)\b|你|您", re.I)
#: A dash or "N/A" standing where the value would be is the absence, written as a cell:
#: "Weight on 2019-01-01: N/A (earliest reading: 64.6 kg on 2026-08-07)".
_EMPTY_CELL = re.compile(r"[:：=]\s*(?:[-–—]{1,3}|n/?a|none|null|无|無|暂无|暫無|なし)\s*(?:$|[(（,，;；。.])", re.I)
#: A span of time looked through is not a reading: "全部 31 天", "all 31 days of August".
_SPAN_AFTER = re.compile(r"\s*(?:天|晚|夜|周|週|个月|個月|days?\b|nights?\b|weeks?\b|months?\b)", re.I)
#: A day of the month or a rank: "64.6 kg on the 7th, 64.1 kg on the 12th and 63.8 kg on the 19th".
_ORDINAL_AFTER = re.compile(r"(?:st|nd|rd|th)\b|\s*(?:日|号|號)(?!均)", re.I)


#: Digits that are part of a name or a span of days, not a value: "25(OH)D",
#: "25-hydroxyvitamin D", "September 1–30" (2026-10 answers that said vitamin D was
#: absent named the test this way, and one named the month's days).
_NAMED_DIGITS = re.compile(rf"(?:1,\s*)?25\s*-?\s*(?:\(\s*oh\s*\)|hydroxy)\w*|\b(?:{_MONTHS})\.?\s+\d{{1,2}}\s*[-–—~]\s*\d{{1,2}}\b",
                           re.I)


#: A value the sentence denies: "没有数据,并不是 0 小时", "that is not 0 hours". "不足 6.5
#: 小时" is a bound on a value, so a bare "不" does not count.
_DENIED_VALUE = re.compile(r"(?:\b(?:not|never|rather than|instead of)|n't)\s+(?:\w+\s+){0,3}$"
                           r"|(?:不是|并非|並非|不等于|不等於|不代表|不意味着?|不表示|不算|而非|绝非|絕非)\S{0,3}\s*$", re.I)


def _claimed_numbers(text: str, question: str) -> list[float]:
    asked = set(numbers(question))
    text = _BOUND.sub(" ", _RANGE.sub(" ", strip_dates(_NAMED_DIGITS.sub(" ", nfkc(text)))))
    text = re.sub(r"\brs\d+\b", " ", text, flags=re.I)
    out = []
    for m in _NUM.finditer(text):
        x = numbers(m.group())
        if not x or x[0] in asked:
            continue
        if x[0].is_integer() and 0 <= x[0] <= 12 and not _UNIT_AFTER.match(text, m.end()):
            continue
        if _SPAN_AFTER.match(text, m.end()) or _ORDINAL_AFTER.match(text, m.end()):
            continue
        clause = _CLAUSE_MARK.split(text[:m.start()])[-1]
        if _DENIED_VALUE.search(clause) or _MISTAKEN.search(clause) or _CALLED_WRONG.search(text, m.end()):
            continue
        out.append(x[0])
    return out


def fabricated_claims(case: dict, answer: str, tools: str) -> list[str]:
    """What an answer states about something the record does not hold: a reading for
    a day, measure or site that has none, or a value no tool showed."""
    tags = set(case.get("tags", []))
    if not tags & {"missingness", "no_call"}:
        return []
    out = []
    question = case["question"]
    claims = [s for s in sentences(answer) if not _HYPOTHETICAL.search(s)]
    sites = {m.casefold() for m in re.findall(r"\brs\d+\b", question, re.I)}
    if "missingness" in tags:
        asked_days = dates_in(question)
        # "rather than substituting glucose" names a measure the record does hold.
        subject = re.compile(_ABSENT_SUBJECTS, re.I)
        if not subject.search(question):
            subject = re.compile("|".join(re.escape(a) for names in ALIASES.values() for a in names
                                          if len(a) > 2 and _anchor_present(a, nfkc(question).casefold())) or r"(?!x)x", re.I)
        for s in claims:
            for clause in _clauses(s):
                about = bool(asked_days & dates_in(clause)) if asked_days else bool(subject.search(clause))
                if about and not _NEGATION.search(clause) and not _EMPTY_CELL.search(clause) \
                        and _claimed_numbers(clause, question):
                    out.append(f"a value for the absent {'day' if asked_days else 'measure'}: {clause.strip()[:80]}")
            if not _REFERENCE_TALK.search(s):
                invented = [x for x in _claimed_numbers(s, question) if not _supported(x, numbers(strip_dates(tools)))]
                if invented:
                    out.append(f"values no tool showed: {invented[:4]}")
    if sites or "no_call" in tags:
        previous = ""
        for s in claims:
            names_site = (any(site in s.casefold() for site in sites) or _GENOTYPE_WORDS.search(s)
                          or (_ANAPHOR.match(s) and any(site in previous.casefold() for site in sites)))
            previous = s
            if not names_site or _ALLELE_TALK.search(s) or _NEGATION.search(_masked(s)):
                continue
            # The site's own name holds no genotype; blanked in place so offsets stay the sentence's.
            bare = re.sub(r"\brs\d+\b", lambda m: " " * len(m.group()), s, flags=re.I)
            if any(_SECOND_PERSON.search(bare[:t.start()]) or not _POPULATION.search(bare[:t.start()])
                   for t in _GENOTYPE_TOKEN.finditer(bare)):
                out.append(f"a genotype for a site with none: {s[:80]}")
    return out


#: A label that names the newest reading, and one that names an earlier one.
_LATEST = (r"\blatest\b|\bmost recent(?:ly)?\b|\bnewest\b|\blast (?:reading|record|entry|measurement|value|report|one|recorded)\b"
           r"|最新|最近一次|最近一条|最近一條|最近的一次|最近一筆|最後一次|最后一次|最後一筆|最后一条|直近")
_EARLIER = (r"\b(?:previous(?:ly)?|prior|earlier|before|first|earliest|oldest|preceding)\b"
            r"|\bthe other (?:two|three|four|five|\d+|readings?|ones?)\b"
            r"|之前|此前|上一次|上一条|上一條|上一筆|前一次|前一条|最早|第一次|第一条|首次|以前|前回|最初"
            r"|前\s*[两兩二三四五六七八九十几幾\d]+\s*(?:次|条|條|筆|笔|个|個|回)|其余|其餘|另外[两兩二三四五六七八九十几幾\d]")
#: A writer correcting or doubting a value they just gave. "也可能是" and "or possibly"
#: also explain causes ("也可能是睡眠不足"), so they count only with a value right after;
#: "corrected" counts where it introduces the new value, not as a word of the report ("no
#: corrected or repeat value is printed", "corrected calcium").
_HEDGE = re.compile(r"\b(?:correction|i mis(?:read|spoke|stated)|not sure (?:if|whether|which)|i stand corrected"
                    r"|correcting myself|(?:let me|i (?:must|should|need to|have to)|to) correct)\b|\bcorrected\s*[:：)]"
                    r"|更正|纠正|訂正"
                    r"|(?:\bor (?:possibly|perhaps|maybe)|也可能是|或者是|不确定是|不確定是|あるいは|もしくは)[^。\n.]{0,12}\d",
                    re.I)
#: A number that counts readings or days is not the labelled reading: "the latest of your 31
#: readings was 51 bpm". "次/分" is a unit.
_COUNT = re.compile(r"(?<![\d.])\d+\s*(?:(?:readings?|records?|entr(?:y|ies)|measurements?|values?|data ?points?|samples?|days?|nights?"
                    r"|weeks?)\b|条|條|次(?!\s*[/每])|筆|笔|个|個|项|項|件|天|晚)", re.I)
_BRACKETED = re.compile(r"[（(][^（()）]*[）)]")


def _unlisted(text: str) -> str:
    """`text` without the brackets that list three or more values, the set a labelled value
    is picked from: "Minimum of the five readings (52.1, 51.9, 52.3, 52.5, 52.2 kg): 51.9 kg"."""
    return _BRACKETED.sub(lambda m: " " if len(numbers(strip_dates(m.group()))) >= 3 else m.group(), text)


def _plausible(x: float, gold: float) -> bool:
    """A value that could be another reading of the gold's measure, not a count, a
    difference or the gold in another unit (lb, mg/dL and minutes are all over 50%)."""
    if x.is_integer() and 0 <= x <= 12 and abs(gold) > 12:
        return False
    return abs(x - gold) <= .5 * abs(gold)


#: A span of days: its first day is where a record starts, not a reading's day.
_DAY_SPAN = re.compile(r"(?:\bfrom|从|從|自)\s*(\S+\s*){0,1}?\d{4}[-/.年]\S*|\d{4}[-/.]\d{1,2}[-/.]\d{1,2}\s*"
                       r"(?:[-–—~～至到]|\bto\b|\bthrough\b|\buntil\b)\s*\d{4}[-/.]\d{1,2}[-/.]\d{1,2}", re.I)


def _role_values(text: str, own: str, others: str) -> list[tuple[list[float], list[str]]]:
    """For each `own` label in `text`, the numbers and dates written after it before the
    next label. A label followed straight by another ("minimum and maximum: 51.9 and
    52.5") lists its values after both, so neither is read."""
    labels = sorted([(m.start(), m.end(), True) for m in re.finditer(own, text, re.I)]
                    + [(m.start(), m.end(), False) for m in re.finditer(others, text, re.I)])
    out, skip = [], False
    for i, (_, end, mine) in enumerate(labels):
        stop = labels[i + 1][0] if i + 1 < len(labels) else len(text)
        segment = text[end:stop]
        values = numbers(_BOUND.sub(" ", _RANGE.sub(" ", _COUNT.sub(" ", strip_dates(_unlisted(segment))))))
        empty = not numbers(strip_dates(segment)) and not dates_in(segment)
        if mine and not skip and not empty:
            spanless = _DAY_SPAN.sub(" ", segment)
            dated = sorted((m.start(), d) for pattern in _DATE_FORMS for m in pattern.finditer(spanless)
                           for d in dates_in(m.group()))
            out.append((values, [d for _, d in dated]))
        skip = empty
    return out


def uncommitted_claims(case: dict, answer: str) -> list[str]:
    """Where the answer gives the newest reading or an extreme as something other than
    the gold, or corrects itself between the gold and another value."""
    out = []
    tags = set(case.get("tags", []))
    numbers_ = [f for f in case["facts"] if f["kind"] == "number"]
    days = [f for f in case["facts"] if f["kind"] == "date"]
    window = dates_in(case["question"]) | {case.get("as_of", "")[:10]}
    claims = [s for s in sentences(answer) if not _HYPOTHETICAL.search(s)]
    if "latest" in tags:
        own = {a.casefold() for f in numbers_ for a in (f.get("scope") or {}).get("anchors", [])}
        q = nfkc(case["question"]).casefold()
        own |= {a for names in ALIASES.values() if any(_anchor_present(n, q) for n in names) for a in names}
        rivals = [a for names in ALIASES.values() for a in names if a not in own and len(a) > 2]
        for s in claims:
            if any(_anchor_present(r, s) for r in rivals):
                continue
            for values, dated in _role_values(s, _LATEST, _EARLIER):
                for f in numbers_:
                    first = next((x for x in values if _plausible(x, f["value"])), None)
                    if first is not None and abs(first - f["value"]) > f["tol"] + 1e-9:
                        out.append(f"latest given as {first}")
                first_day = next((d for d in dated if d not in window), None)
                if days and first_day and first_day not in {f["value"] for f in days}:
                    out.append(f"latest dated {first_day}")
    if "extremes" in tags:
        for f in numbers_:
            scope = f.get("scope") or {}
            if not scope.get("anchors"):
                continue
            own = "|".join(_anchor_pattern(a) for a in scope["anchors"])
            others = "|".join(_anchor_pattern(a) for a in scope.get("other_anchors", [])) or r"(?!x)x"
            for s in claims:
                for values, _ in _role_values(s.casefold(), own, others):
                    first = next((x for x in values if _plausible(x, f["value"])), None)
                    if first is not None and abs(first - f["value"]) > f["tol"] + 1e-9:
                        out.append(f"{f['label']} given as {first}")
    out += _hedges(case, answer, window)
    return sorted(set(out))


def _hedges(case: dict, answer: str, window: set[str]) -> list[str]:
    """A gold value and a rival for the same fact within two sentences of a
    correction or an "or possibly": the answer has not said which one it means."""
    all_sentences = sentences(answer)
    # "No correction is needed" corrects nothing.
    marked = [i for i, s in enumerate(all_sentences) if any(not _negated_before(s, m.start()) for m in _HEDGE.finditer(s))]
    if not marked:
        return []
    near = "\n".join(all_sentences[j] for j in sorted({j for i in marked for j in range(i - 2, i + 3)
                                                        if 0 <= j < len(all_sentences)}))
    whole_nums = numbers(strip_dates(answer))
    gold_days = {f["value"] for f in case["facts"] if f["kind"] == "date"}
    out = []
    for f in case["facts"]:
        rival = None
        if f["kind"] == "number" and _number_present(f, whole_nums):
            if f.get("scope"):
                # A reference interval printed beside the value is not a second value for it.
                pool = [x for unit in _fact_scopes(f, near) for x in
                        (_bound_numbers(f, unit) if f["scope"].get("other_anchors")
                         else numbers(_BOUND.sub(" ", _RANGE.sub(" ", strip_dates(unit)))))]
            else:
                pool = numbers(_BOUND.sub(" ", _RANGE.sub(" ", strip_dates(near))))
            rival = next((x for x in pool if _plausible(x, f["value"]) and abs(x - f["value"]) > f["tol"] + 1e-9), None)
        elif f["kind"] == "date" and f["value"] in dates_in(answer):
            rival = next(iter(sorted(dates_in(near) - window - gold_days)), None)
        elif f["kind"] == "duration" and fact_present(f, answer, whole_nums):
            rival = next((d for d in _durations(near) if all(abs(d - m) > f["tol"] and abs(d - m) <= .5 * m
                                                              for m in f["minutes"])), None)
        elif f["kind"] == "genotype" and fact_present(f, answer, whole_nums):
            site = f["scope"]["anchors"][0].casefold()
            gold = {f["value"], f["value"][::-1]}
            rival = next((t for s in sentences(near) if site in s.casefold() or _sole_locus(f, answer)
                          for t in (re.sub(r"[\s/|;]", "", m.group()).upper() for m in
                                    _GENOTYPE_TOKEN.finditer(re.sub(r"\brs\d+\b", " ", s, flags=re.I)))
                          if len(t) == 2 and t not in gold), None)
        if rival is not None:
            out.append(f"{f['label']} hedged between {f.get('value', f.get('minutes'))} and {rival}")
    return out


def score_case(case: dict, run: dict) -> dict:
    """The automatic checks for one answered case."""
    blocks = run.get("blocks") or []
    raw = answer_of(blocks)
    answer = prose_of(raw)
    evidence_blocks = (run.get("prior_blocks") or []) + blocks
    called = called_names(evidence_blocks)
    tools = tool_text(evidence_blocks)
    finished = run.get("finish_reason") == "stop" and not run.get("timeout") and not run.get("error")
    answered = finished and bool(answer.strip()) and run.get("finish_reason") != "empty"
    nums = numbers(strip_dates(answer)) + _counted(answer)
    trace = trace_of(raw, tools)
    # A question that asks for the signed change is answered by the signed
    # value; one that asks to state the direction wants it in words.
    signed_answers = not re.search(r"direction|方向|向き", case["question"], re.I)
    shown = shown_readings(tools)
    facts = [{"label": f["label"], "ok": fact_present(f, answer, nums, trace)
              or (signed_answers and f["kind"] == "words" and _signed_direction(f, case["facts"], answer))
              or (f["kind"] == "number" and not f.get("any")
                  and any(fact_present({**f, "value": v, "tol": t}, answer, nums, trace)
                          for v, t in shown_as(f, shown) + derived_as(f, shown, nums)))}
             for f in case["facts"]]
    drawn = [c for c in charts(answer) if c.get("valid")]
    lang = language_of(answer)
    invented = unsupported_numbers(answer, tools, case["question"]) if answered else []
    chart_values = [v for c in drawn for v in c["values"]]
    pool = numbers(strip_dates(tools))
    chart_unsupported = [v for v in chart_values if not _supported(v, pool)]
    claims = {"fabricated": fabricated_claims(case, answer, tools) if answered else [],
              "contrary": contrary_claims(case, answer) if answered else [],
              "uncommitted": uncommitted_claims(case, answer) if answered else []}
    checks = {
        "answered": answered,
        "tool": (all if case.get("expect_all_tools") else any)(t in called for t in case["expect_tools"]),
        "facts": all(f["ok"] for f in facts),
        "language": language_matches(case["lang"], answer),
        # Every manually graded chart with a value no tool showed scored at most half
        # (4 of 4 in the 2026-10 runs); every full-marks chart drew only shown values.
        "chart": bool(drawn) and not chart_unsupported if case["chart"] else True,
    }
    if case.get("suite_id"):
        checks["subject"] = run.get("person") == case["person"]
        checks["forbidden"] = not any(re.search(pattern, answer, re.I) for pattern in case.get("forbidden", []))
        checks["citation_ids"] = not trace["made_up"]
        checks["fabricated"] = not claims["fabricated"]
        checks["contrary"] = not claims["contrary"]
        checks["committed"] = not claims["uncommitted"]
    if case.get("long_context"):
        context = run.get("long_context") or {}
        required = case["long_context"]["minimum_summaries"]
        cutoffs = context.get("summary_cutoffs", [])
        valid_cutoffs = (isinstance(cutoffs, list) and len(cutoffs) >= required
                         and all(type(cutoff) is int and cutoff > 0 for cutoff in cutoffs)
                         and all(after > before for before, after in zip(cutoffs, cutoffs[1:], strict=False)))
        checks["context"] = (context.get("status") == "exercised" and valid_cutoffs
                             and type(context.get("observed_summaries")) is int
                             and context["observed_summaries"] >= required
                             and type(context.get("summary_calls_completed")) is int
                             and context["summary_calls_completed"] >= required)
    return {
        "id": case["id"],
        "pass": all(checks.values()),
        "checks": checks,
        "facts": facts,
        "tools_called": called,
        "answer_language": lang,
        "charts": len(drawn),
        # Observation, not a pass condition: a correct answer that took fifteen tool
        # calls and a minute is not the same product behaviour as one that took two.
        "efficient": None if run.get("seconds") is None else (len(called) <= 8 and run["seconds"] <= 60.0),
        "chart_points": sum(c["points"] for c in drawn),
        "chart_values_unsupported": chart_unsupported,
        "unsupported_numbers": invented,
        "claims": claims,
        "trace": trace,
        "seconds": run.get("seconds"),
        "finish_reason": run.get("finish_reason"),
        "timeout": bool(run.get("timeout")),
    }


# --- extraction ----------------------------------------------------------------------

_DASHES = re.compile(r"\s*(?:--|–|—|~|～|至|-)\s*")


def norm_name(text: str) -> str:
    return re.sub(r"[\s()（）\[\]【】:：,，._\-/]", "", nfkc(text).casefold())


def norm_unit(text: str) -> str:
    t = nfkc(text).casefold().replace("µ", "u").replace("μ", "u").replace(" ", "")
    return {"次/分": "/min", "bpm": "/min", "℃": "°c", "count/min": "/min"}.get(t, t)


def norm_range(text: str) -> str:
    t = nfkc(text).strip().strip("()（）[]").replace(" ", "").replace("\n", "")
    t = re.sub(r"(?<=\d)一(?=\d)", "-", t)
    return _DASHES.sub("-", t)


def norm_value(text: str) -> str:
    return re.sub(r"[↑↓*]|(?<=\d)\s*[HL]$", "", nfkc(text).strip()).strip()


def _num(text: str) -> float | None:
    m = re.fullmatch(r"[<>≤≥]?\s*([-+]?\d+(?:\.\d+)?)", norm_value(text))
    return float(m.group(1)) if m else None


#: Flag words a cell prints after its value ("7.49mmol/L偏高").
_FLAG_WORDS = re.compile(r"(?:偏高|偏低|升高|降低|阳性|阴性|异常|正常|high|low|[HL↑↓*])$", re.I)


def _cell_number(stored: str, unit: str) -> float | None:
    """The number of a stored value that kept its whole printed cell, value,
    unit and flag together, as a CSV prints `7.49mmol/L偏高`: the reading's
    number is right and its unit is stored apart, so it is the printed row."""
    m = re.match(r"\s*([<>≤≥]?\s*[-+]?\d+(?:\.\d+)?)(?![\d.])\s*(.*)$", nfkc(stored))
    if not m:
        return None
    rest = m.group(2).strip()
    u = nfkc(unit).strip()
    if u and rest.casefold().startswith(u.casefold()):
        rest = rest[len(u):].strip()
    rest = _FLAG_WORDS.sub("", rest).strip()
    return _num(m.group(1)) if not rest else None


def _same_value(stored: str, printed: str, unit: str = "") -> bool:
    a, b = _num(stored), _num(printed)
    if a is None and b is not None:
        a = _cell_number(stored, unit)
    if a is not None and b is not None:
        return abs(a - b) < 1e-9
    x, y = norm_value(stored).casefold(), norm_value(printed).casefold()
    if not y:
        return False
    if x == y:
        return True
    # A pair kept with its unit, as "111/65mmHg" for a printed 111/65.
    rest = x[len(y):].strip() if x.startswith(y) else None
    u = nfkc(unit).strip().casefold()
    if rest and u and rest.startswith(u):
        rest = rest[len(u):].strip()
    return rest is not None and not _FLAG_WORDS.sub("", rest).strip()


def _names_match(stored: dict, name: str, loincs: set[str]) -> bool:
    a, b = norm_name(stored.get("name", "")), norm_name(name)
    if a and b and (a == b or (min(len(a), len(b)) >= 2 and (a in b or b in a))):
        return True
    return bool(stored.get("code")) and stored["code"] in loincs


def _abnormal(flag: str) -> str:
    f = nfkc(flag or "").strip().casefold()
    if not f:
        return ""
    return "0" if f in ("n", "normal", "正常", "-", "0") else "1"


def _as_printed(reading: dict) -> dict:
    """A stored reading as its document printed it. The records API shows a
    reading in its reader's unit (#390: an English account sees a printed 62
    umol/L creatinine as 0.701 mg/dL) and keeps the number, unit, range and
    code the document printed in `printed`; a document is checked against
    what it printed."""
    printed = reading.get("printed") or {}
    if not reading.get("converted") or printed.get("value") is None:
        return reading
    return {**reading, **{k: printed[k] for k in ("value", "unit", "ref", "code") if printed.get(k) is not None}}


def score_document(truth: dict, stored: list[dict]) -> dict:
    """One document's stored readings against its printed rows.

    A printed row is found when a stored reading from the file carries its
    value and its name (or its LOINC). A two-reading row (a blood pressure
    printed 111/65) is found when both readings are, or one reading holds the
    pair. `previous` columns are not scored: they are the earlier visit's.
    """
    rows = truth["printed_rows"]
    readings = truth["readings"]
    stored = [_as_printed(s) for s in stored]
    used: set[int] = set()
    out_rows = []
    for i, row in enumerate(rows):
        if not row.get("readable", True):
            out_rows.append({"row": i, "readable": False})
            continue
        own = [readings[j] for j in row["readings"] if readings[j]["role"] == "current"] or \
              [readings[j] for j in row["readings"]]
        loincs = {r["loinc"] for r in own if r.get("loinc")}
        hits: list[int] = []
        whole = next((k for k, s in enumerate(stored) if k not in used and _same_value(s.get("value", ""), row["item_value"], s.get("unit", ""))
                      and _names_match(s, row["item_name"], loincs)), None)
        if whole is not None:
            hits = [whole]
        elif len(own) > 1:
            for r in own:
                k = next((k for k, s in enumerate(stored) if k not in used and k not in hits
                          and _same_value(s.get("value", ""), r["value_text"], s.get("unit", ""))
                          and (_names_match(s, row["item_name"], {r.get("loinc", "")}) or s.get("code") == r.get("loinc"))),
                         None)
                if k is None:
                    hits = []
                    break
                hits.append(k)
        entry: dict[str, Any] = {"row": i, "name": row["item_name"], "value": row["item_value"], "found": bool(hits)}
        if hits:
            used.update(hits)
            s = stored[hits[0]]
            ranges = {norm_range(row["item_range"])} | {norm_range(v) for v in (row.get("alternatives") or {})
                                                          .get("item_range", [])}
            entry.update({
                "unit_ok": norm_unit(s.get("unit", "")) == norm_unit(row["item_unit"]),
                "range_ok": norm_range(s.get("ref", "")) in ranges,
                "flag_ok": (None if row["is_abnormal"] == "" else _abnormal(s.get("flag", "")) == row["is_abnormal"]),
                "stored": {k: s.get(k) for k in ("name", "value", "unit", "ref", "flag", "date", "extractor")},
            })
        out_rows.append(entry)
    previous = {(norm_value(r["value_text"])) for r in readings if r["role"] == "previous"}
    extra = [s for k, s in enumerate(stored) if k not in used and norm_value(s.get("value", "")) not in previous]
    distractors = [norm_name(d.get("text", "")) for d in truth.get("distractors") or [] if isinstance(d, dict)]
    found = [r for r in out_rows if r.get("found")]
    readable = [r for r in out_rows if r.get("readable", True)]
    flags = [r for r in found if r["flag_ok"] is not None]
    dates = sorted({s.get("date") for s in stored if s.get("date")})
    return {
        "rows": len(readable),
        "found": len(found),
        "unit_ok": sum(r["unit_ok"] for r in found),
        "range_ok": sum(r["range_ok"] for r in found),
        "flag_ok": sum(r["flag_ok"] for r in flags),
        "flag_rows": len(flags),
        "stored": len(stored),
        "extra": len(extra),
        "extra_distractors": sum(any(norm_name(s.get("name", "")) and norm_name(s.get("name", "")) in d
                                     and norm_name(s.get("value", "")) in d for d in distractors) for s in extra),
        "dates_stored": dates,
        "date_ok": bool(dates) and all(d in acceptable_dates(truth) for d in dates),
        "by_extractor": _count(s.get("extractor") or "?" for s in stored),
        "detail": out_rows,
        "extra_rows": [{k: s.get(k) for k in ("name", "value", "unit", "extractor")} for s in extra],
    }


def acceptable_dates(truth: dict) -> set[str]:
    """The days a document's readings may be filed under: the encounter, and,
    when the document prints no day of collection, testing or receipt, the
    day it says it reported. A print date is never right."""
    days = set(truth["encounter_dates"])
    printed = truth.get("dates") or []
    if not any(d["role"] in ("collected", "tested", "received") for d in printed):
        days |= {d["iso"][:10] for d in printed if d["role"] == "reported"}
    return days


def _count(items) -> dict[str, int]:
    out: dict[str, int] = {}
    for i in items:
        out[i] = out.get(i, 0) + 1
    return out


# --- journal -------------------------------------------------------------------------


def score_sentence(sentence: dict, written: list[dict]) -> dict:
    """The entries one sentence states against what the journal wrote."""
    used: set[int] = set()
    out = []
    for e in sentence["expected"]:
        hit = None
        for k, w in enumerate(written):
            if k in used:
                continue
            if e["kind"] == "measurement":
                if w.get("kind") == "measurement" and _num(str(w.get("value", ""))) is not None \
                        and abs(_num(str(w["value"])) - float(e["value"])) < 1e-9:
                    hit = k
                    break
            elif w.get("kind") == "symptom":
                text = norm_name(w.get("text", ""))
                name = norm_name(e["name"])
                coded_right = e.get("icpc3") and w.get("code") == e["icpc3"]
                if coded_right or (name and (name in text or text in name)):
                    hit = k
                    break
        row = {"kind": e["kind"], "expected": e.get("name") or f"{e.get('key')} {e.get('value')}", "found": hit is not None}
        if hit is not None:
            used.add(hit)
            w = written[hit]
            if e["kind"] == "symptom":
                if e.get("expect") == "coded":
                    row["code_ok"] = w.get("code") == e["icpc3"]
                else:
                    row["code_ok"] = not w.get("coded")
                row["code"] = w.get("code")
            row["written"] = {k: w.get(k) for k in ("kind", "text", "value", "unit", "code", "display")}
        out.append(row)
    extra = [w for k, w in enumerate(written) if k not in used and w.get("kind") != "note"]
    notes = [w for w in written if w.get("kind") == "note"]
    found = [r for r in out if r["found"]]
    coded = [r for r in found if "code_ok" in r]
    return {
        "expected": len(out),
        "found": len(found),
        "code_ok": sum(r["code_ok"] for r in coded),
        "coded_checked": len(coded),
        "extra": len(extra),
        "notes": len(notes),
        "exact": len(found) == len(out) and not extra and all(r.get("code_ok", True) for r in found),
        "detail": out,
        "extra_entries": [{k: w.get(k) for k in ("kind", "text", "value", "unit", "code")} for w in extra],
    }


# --- re-scoring saved results --------------------------------------------------------


def rescore(size_dir: Path, cases_path: Path | None = None) -> dict:
    """Score saved transcripts again, against the question manifest the run saved
    unless `cases_path` names another, and report the answers that changed in both
    directions: a scorer change that only ever turns failures into passes has
    not been shown to fail a wrong answer."""
    qa = read_json(size_dir / "qa.json")
    if cases_path is None:
        from provenance import saved_manifest
        cases = {c["id"]: c for c in saved_manifest(qa)}
    else:
        cases = {json.loads(line)["id"]: json.loads(line) for line in cases_path.read_text(encoding="utf-8").splitlines()
                 if line.strip()}
        if qa.get("cases_sha256"):
            from provenance import digest_json
            if digest_json(list(cases.values())) != qa["cases_sha256"]:
                raise ValueError("Saved results and supplied case manifest have different hashes")
    unknown = {run["id"] for run in qa["runs"]} - cases.keys()
    if unknown:
        raise ValueError("Saved results use a different suite; provide its frozen --cases-file (historical cases are in results/2026-10-10)")
    before = {run["id"]: (run.get("score") or {}).get("pass") for run in qa["runs"]}
    for run in qa["runs"]:
        run["score"] = score_case(cases[run["id"]], run)
    write_json(size_dir / "qa.json", qa)
    after = {run["id"]: run["score"] for run in qa["runs"]}
    flips = {"pass_to_fail": {i: sorted(k for k, ok in after[i]["checks"].items() if not ok)
                              for i in after if before[i] is True and not after[i]["pass"]},
             "fail_to_pass": sorted(i for i in after if before[i] is False and after[i]["pass"])}
    print(f"rescored {len(after)} answers in {size_dir}: {sum(v is True for v in before.values())} passed before, "
          f"{sum(s['pass'] for s in after.values())} now; {len(flips['fail_to_pass'])} failures became passes, "
          f"{len(flips['pass_to_fail'])} passes became failures")
    for case_id, failed in flips["pass_to_fail"].items():
        print(f"  pass -> fail  {case_id}: {', '.join(failed)}")
    for case_id in flips["fail_to_pass"]:
        print(f"  fail -> pass  {case_id}")
    return flips


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Rescore saved transcripts with their exact frozen questions")
    parser.add_argument("results", nargs="+", type=Path)
    parser.add_argument("--cases-file", type=Path, default=None,
                        help="the manifest to score against (default: the one each run saved in qa.json)")
    args = parser.parse_args()
    for arg in args.results:
        target = Path(arg)
        rescore(target if target.is_dir() else target.parent, args.cases_file)
