"""The typed layer of a value: what kind of thing was printed, and its number.

A report prints "5.62", "<0.5", "阴性", "++", "120/80", "见描述". The
original text is stored as printed and never edited; this module derives the
columns an analyst filters on beside it. The kinds follow FHIR Observation's
value[x] choice, collapsed to what a table can hold:

    quantity    a number, optionally with a comparator and a UCUM unit
    ordinal     a graded marker: +, ++, trace, 微量
    nominal     a label: positive, negative, O+, 阴性
    narrative   text that is none of the above, including "120/80"
    absent      nothing printed; `data_absent_reason` says why

A quantity ALWAYS carries a number (the table checks it), and a number is
never invented: "120/80" is two quantities the extractor should have split,
and until it does the row is narrative rather than a blood pressure of 120.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass

from mirobody.kernel.units import (
    conversion_factor, count_unit, normalize_unit, numerals, parse_value_unit, unit_power, written_out,
)
from mirobody.kernel.value_scale import classify_value

KIND_QUANTITY = "quantity"
KIND_ORDINAL = "ordinal"
KIND_NOMINAL = "nominal"
KIND_NARRATIVE = "narrative"
KIND_ABSENT = "absent"
KINDS = (KIND_QUANTITY, KIND_ORDINAL, KIND_NOMINAL, KIND_NARRATIVE, KIND_ABSENT)

#: FHIR data-absent-reason for "the report printed nothing here".
ABSENT_UNKNOWN = "unknown"

_COMPARATORS = {"<": "<", "<=": "<=", "≤": "<=", ">": ">", ">=": ">=", "≥": ">="}
_SCALE_TO_KIND = {"qn": KIND_QUANTITY, "ord": KIND_ORDINAL, "nom": KIND_NOMINAL, "nar": KIND_NARRATIVE}

#: A number whose commas `numerals.fold` has already read. With no zero before
#: its point (`.5-1.5`, `<.5`) and with a typographic minus (`−2.0–2.0`) it
#: was no range.
_NUM = r"[-+−]?(?:\d+(?:\.\d+)?|\.\d+)"
#: What a printed range puts between its two ends, as a regex alternation:
#: dashes and tildes in both widths, and 至. A doubled dash is one separator:
#: check-up books print "120--200", and with a single dash the second number
#: was read as negative, so "35.0--45.0" was stored as -45.0..35.0
#: (benchmarks/local_ocr, 2026-10-06). The table rules read cells with it too.
RANGE_SEPARATOR = r"--|－－|-|~|～|－|–|—|至"
#: The ends of a range or a bound, each with the power of ten after it.
_LAST = rf"(?P<last>{_NUM})(?P<power>{numerals.POWER})?"
_RANGE = re.compile(rf"^\s*(?P<first>{_NUM})(?P<first_power>{numerals.POWER})?\s*(?:{RANGE_SEPARATOR}|to)\s*{_LAST}")
_BOUND = re.compile(rf"^\s*(?P<op>[<>≤≥]=?)\s*{_LAST}")
#: What `numerals.POWER` does not read as a power, after a number: `×104`,
#: `×10E4`, `E400`.
_UNREAD_POWER = re.compile(r"^(?:[xX×*·⋅]\s*10|[eE][-+−]?\d)")
#: The comparator and number a value cell opens with; what follows is the
#: printed unit, or prose. Text that opens with a divisor, a power or a
#: multiplication continues a unit rather than following one. Matched on the
#: cell with its powers of ten written out (`units.written_out`) and its
#: commas as printed: without them `250,000 /uL` kept `,000 /uL` as its
#: printed unit.
_NUMBER_HEAD = re.compile(rf"^\s*[-<>=+~≤≥≈]*\s*[-+−–]?{numerals.DIGITS}")
_CONTINUES_UNIT = re.compile(r"^(?:[/^·×]|[*.](?=[0-9A-Za-z{(]))")


def _split_unit(tail: str, ucum: str) -> tuple[str, str]:
    """`(printed, rest)`: the longest prefix of `tail` that reads as `ucum`,
    and what follows it."""
    for end in range(len(tail), 0, -1):
        if normalize_unit(tail[:end]) == ucum:
            return tail[:end].strip(), tail[end:].strip()
    return tail, ""


@dataclass(frozen=True)
class Parsed:
    """The typed layer of one value. `unit_ucum` is `""` when the reading has
    no unit or its unit did not normalize; the printed unit is kept by the
    caller either way."""

    value_kind: str
    value_num: float | None = None
    comparator: str = ""
    unit_ucum: str = ""
    data_absent_reason: str = ""
    #: The unit as printed inside the value cell ("5.62 mmol/L" gives
    #: "mmol/L"), for the caller to keep as the verbatim unit when the unit
    #: column was empty. Empty when the unit came from its own column.
    unit_tail: str = ""


def parse_value(value_text: str, unit_text: str = "") -> Parsed:
    """`value_text` as printed (with or without its unit inside) and the unit
    column as printed, to the typed layer.

    The unit printed in its own column wins over one glued to the value:
    "5.62" + "mmol/L" and "5.62 mmol/L" + "" both give `mmol/L`. A value that
    parses as a number followed by something that is NOT a unit ("120/80",
    "5.6 (H)") is not a quantity: the trailing text is information this
    function must not discard by keeping only the number.

    A power of ten printed after the number is part of it ("1.811E4",
    "2.61×10⁴"), unless it is the count unit's ("5.2×10^9/L", or "5.2×10^9"
    beside a "/L" column): `units.written_out` tells the two apart.
    """
    text = (value_text or "").strip()
    unit_ucum = (normalize_unit(unit_text) or "") if unit_text else ""
    if not text:
        return Parsed(KIND_ABSENT, data_absent_reason=ABSENT_UNKNOWN)

    text = written_out(text, unit_text)
    parsed = parse_value_unit(text, unit_text)
    if parsed.value is not None and math.isfinite(parsed.value):
        comparator = _COMPARATORS.get(parsed.comparator, "")
        if unit_ucum:
            # "5.2×10^9/L" beside a "/L" column: the cell's unit is whole and
            # the column's is its tail, and 5.2 /L is a billionth of the count.
            if (unit_power(parsed.unit or "") is not None and unit_power(unit_ucum) is None
                    and conversion_factor(parsed.unit or "", unit_ucum) is not None):
                unit_ucum = parsed.unit or ""
            return Parsed(KIND_QUANTITY, parsed.value, comparator, unit_ucum)
        head = _NUMBER_HEAD.match(text)
        tail = text[head.end():].strip() if head else ""
        if not tail:
            return Parsed(KIND_QUANTITY, parsed.value, comparator, parsed.unit or "")
        whole = normalize_unit(tail) or ""
        if whole or not parsed.unit:
            return Parsed(KIND_QUANTITY, parsed.value, comparator, whole, unit_tail=tail if whole else "")
        printed, rest = _split_unit(tail, parsed.unit)
        # "150 mg/dL ↑" and "70克葡萄糖" read a unit and then a flag or a noun.
        # "88 mL/(min.1,73 m2)" reads "mL" and then MORE UNIT: the longest
        # readable prefix is a different unit, not a reading of this one, so
        # the typed unit stays empty and the tail is kept for the verbatim
        # column.
        if _CONTINUES_UNIT.match(rest):
            return Parsed(KIND_QUANTITY, parsed.value, comparator, "", unit_tail=tail)
        return Parsed(KIND_QUANTITY, parsed.value, comparator, parsed.unit, unit_tail=printed)

    kind = _SCALE_TO_KIND.get(classify_value(text) or "", KIND_NARRATIVE)
    if kind == KIND_QUANTITY:
        # A digit-led value the unit parser refused: a pair, a date, a code.
        kind = KIND_NARRATIVE
    return Parsed(kind, unit_ucum=unit_ucum)


def parse_range(ref_text: str, value_text: str = "", unit_text: str = "") -> tuple[float | None, float | None]:
    """`(low, high)` read off a printed reference range, either bound `None`
    when the text does not state it. "4.0-10.0", "120--200", "4.0～10.0 ×10⁹/L",
    "<5.0", "≥ 60", "40 to 60", "150,000-400,000", "2,15-2,55". Prose ("阴性",
    "see report") gives `(None, None)`. Commas are read as the value is
    (`numerals`): a range in either convention used to read as no range.

    The bounds are compared with the number `parse_value` stores, so a power
    of ten in them is read beside `value_text` and `unit_text`, the reading
    the range is printed for: `<1.0×10^3` IU/mL is a bound of 1000, not 1.0
    with 500 IU/mL above it (`_ends`)."""
    text = numerals.fold((ref_text or "").strip())
    m = _RANGE.match(text) or _BOUND.match(text)
    ends = _ends(m, text[m.end():].strip(), value_text, unit_text) if m else None
    if m is None or ends is None:
        return None, None
    if m.re is _RANGE:
        return min(ends), max(ends)
    return (None, ends[-1]) if m.group("op").startswith(("<", "≤")) else (ends[-1], None)


def _ends(m: re.Match[str], after: str, value_text: str, unit_text: str) -> list[float] | None:
    """The numbers of a matched range or bound on the scale of its value, or
    None when a power of ten in it has no single reading there.

    A power that makes a count unit (`4.0-10.0×10^9/L`) scales neither end,
    and the bounds are converted when the value is in another count unit
    (5200 /uL). Any other is the number's own, except a factor printed once,
    after both ends: `1.0-5.0×10^3` may scale one of them or both."""
    ranged = m.re is _RANGE
    printed = [n.replace("−", "-") for n in ([m.group("first"), m.group("last")] if ranged else [m.group("last")])]
    marks = [m.group("first_power"), m.group("power")] if ranged else [m.group("power")]
    unread = not marks[-1] and _UNREAD_POWER.match(after) is not None
    if not any(marks) and not unread:
        return [float(n) for n in printed]

    value = parse_value(value_text, unit_text)
    unit = unit_text or value.unit_ucum
    column = unit_power(unit)
    powers = [numerals.exponent(p) if p else None for p in marks]
    first, last = powers[0], powers[-1]
    factor = bool(marks[-1]) and numerals.is_factor(marks[-1])
    if last is not None:
        counted = count_unit(last, after or (unit if factor else ""))
    else:
        counted = normalize_unit(after) if unread else None
    counts_in = unit_power(counted or "")
    if counts_in is not None:
        if first not in (None, counts_in):
            return None
        ratio = conversion_factor(counted or "", value.unit_ucum) or 1.0
        return [float(f"{float(n) * ratio:.15g}") for n in printed]
    shared = ranged and first is None and float(printed[0]) != 0
    if unread or (factor and (shared or last == column)):
        # The power is the unit's, printed without the rest of it, when the
        # value's unit has it too, or when the row prints no unit and the
        # value no power (`5.2`, `4.0-10.0×10^9`).
        lent = column is not None and (unread or last == column) and first in (None, column)
        bare = ranged and not unit and written_out(value_text) == value_text
        return [float(n) for n in printed] if lent or bare else None
    if column is not None and column in powers:
        return None
    ends = [numerals.scaled(n.lstrip("+-"), p) if p else n.lstrip("+-") for n, p in zip(printed, marks, strict=True)]
    if None in ends:
        return None
    return [float(f"{'-' if n.startswith('-') else ''}{end}") for n, end in zip(printed, ends, strict=True)]


__all__ = [
    "ABSENT_UNKNOWN",
    "KINDS",
    "KIND_ABSENT",
    "KIND_NARRATIVE",
    "KIND_NOMINAL",
    "KIND_ORDINAL",
    "KIND_QUANTITY",
    "Parsed",
    "parse_range",
    "parse_value",
]
