"""A number printed without the zero before its point (`units.numerals`).

`numerals.DIGITS` needed a digit before the point, so `.5 mg/dL` did not
match as a value at the start of the cell, and the parser's last fallback,
a number anywhere in the text, took the `5` after the point: `.5 mg/dL` was
stored as 5.0, `<.01 ng/mL` as 1.0 with no comparator, `-.5 mmol/L` as plus
5.0. The same fallback dropped a typographic minus (U+2212), so a base excess
printed `−2.5 mmol/L` was stored as plus 2.5. With the unit in its own column
the value was kept as text with no number, and a range such as `.5-1.5` was
read as no range.
"""

from __future__ import annotations

import pytest

from mirobody import standardize
from mirobody.kernel.units import ParsedQuantity, parse_value_unit
from mirobody.kernel.value_scale import classify_value
from mirobody.standardize.parse import KIND_QUANTITY

#: printed value, its unit, comparator and number
LEADING_POINT = [
    (".5 mg/dL", "mg/dL", "", 0.5),
    ("<.5 mg/dL", "mg/dL", "<", 0.5),
    ("< .01 ng/mL", "ng/mL", "<", 0.01),
    ("<.01ng/mL", "ng/mL", "<", 0.01),
    (".25 mg", "mg", "", 0.25),
    (".9%", "%", "", 0.9),
    ("-.5 mmol/L", "mmol/L", "", -0.5),
    ("≤.5 mg/L", "mg/L", "<=", 0.5),
    # A typographic minus or an en dash where the value starts is its sign.
    ("−2.5 mmol/L", "mmol/L", "", -2.5),
    ("–2.5 mmol/L", "mmol/L", "", -2.5),
]


@pytest.mark.parametrize("printed,unit,comparator,number", LEADING_POINT)
def test_the_unit_in_the_cell(printed, unit, comparator, number):
    parsed = standardize.parse_value(printed)
    assert (parsed.value_kind, parsed.comparator, parsed.value_num, parsed.unit_ucum) == (
        KIND_QUANTITY, comparator, number, unit)


@pytest.mark.parametrize("printed,unit,comparator,number", LEADING_POINT)
def test_the_unit_in_its_own_column(printed, unit, comparator, number):
    value = printed.removesuffix(unit).strip()
    parsed = standardize.parse_value(value, unit)
    assert (parsed.value_kind, parsed.comparator, parsed.value_num, parsed.unit_ucum) == (
        KIND_QUANTITY, comparator, number, unit)


def test_a_bare_leading_point_is_a_number():
    assert parse_value_unit(".5") == ParsedQuantity("", 0.5, None)
    parsed = standardize.parse_value(".5")
    assert (parsed.value_kind, parsed.value_num, parsed.unit_ucum) == (KIND_QUANTITY, 0.5, "")
    assert classify_value(".5") == "qn"


@pytest.mark.parametrize("printed", [
    "..5 mg/dL", "No.5 mg", ".5.5", "Hb .5 mg/dL",
    # Not the number after it either: 1.5, and the 9 of the unit.
    ".5-1.5 mg/dL", "WBC .5 10^9/L",
])
def test_the_digits_after_a_point_are_not_a_whole_number(printed):
    assert parse_value_unit(printed).value is None
    assert standardize.parse_value(printed).value_num is None


@pytest.mark.parametrize("printed,number,unit", [
    ("每分钟90次", 90.0, "/min"),
    ("葡萄糖70克", 70.0, "g"),
    ("Ca.2.5 mmol/L", 2.5, "mmol/L"),
])
def test_the_number_anywhere_still_reads(printed, number, unit):
    assert parse_value_unit(printed) == ParsedQuantity("", number, unit)


@pytest.mark.parametrize("printed", [".5E3 IU/mL", ".5×10^3 IU/mL"])
def test_a_power_of_ten_after_a_leading_point(printed):
    parsed = standardize.parse_value(printed)
    assert (parsed.value_num, parsed.unit_ucum) == (500.0, "[IU]/mL")


@pytest.mark.parametrize("printed,bounds", [
    (".5-1.5", (0.5, 1.5)),
    ("<.5", (None, 0.5)),
    ("0-.5", (0.0, 0.5)),
    ("−2.0–2.0", (-2.0, 2.0)),
    # Unchanged readings beside them.
    ("7.35-7.45", (7.35, 7.45)),
    ("-2.0-2.0", (-2.0, 2.0)),
    (".5.5", (None, None)),
    ("2026.08.01", (None, None)),
])
def test_a_range(printed, bounds):
    assert standardize.parse_range(printed) == bounds


@pytest.mark.parametrize("printed,number,unit", [
    ("7.35", 7.35, ""),
    ("<-2.5", -2.5, ""),
    ("5.62 mmol/L", 5.62, "mmol/L"),
    ("250,000 /uL", 250000.0, "/uL"),
])
def test_other_printed_values_keep_their_reading(printed, number, unit):
    parsed = standardize.parse_value(printed)
    assert (parsed.value_num, parsed.unit_ucum) == (number, unit)


@pytest.mark.parametrize("printed", ["120/80", "72,66,65", "1.250,5", "5.6/3.2 mmol/L", "2026.08.01"])
def test_other_printed_text_stays_text(printed):
    assert standardize.parse_value(printed).value_num is None
