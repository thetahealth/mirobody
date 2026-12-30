"""Everyday spellings of units the engine already knows (#498)."""

from __future__ import annotations

import pytest

from mirobody.kernel.units import ParsedQuantity, convert_value, normalize_unit, parse_value_unit, unit_families


@pytest.mark.parametrize(
    ("printed", "read_today"),
    [
        *((p, "10^3/uL") for p in ("x10^3/uL", "×10^3/μL", "X10^3/uL", "x10*3/uL", "x1000/µL", "1000/uL")),
        ("x10e9/L", "x10^9/L"), ("X10^9/L", "x10^9/L"),
        ("thou/uL", "K/uL"), ("K/cumm", "K/uL"),
        ("Mg/dL", "mg/dL"), ("Mg/dl", "mg/dL"), ("Mmol/L", "MMOL/L"),
        ("mg/dl.", "mg/dl"), ("g/dl.", "g/dl"),
        ("Kg", "kg"), ("kgs", "kg"), ("lbs.", "lbs"), ("lb.", "lbs"), ("Cm", "CM"),
        ("Kg/m2", "kg/m2"), ("KG/M2", "kg/m2"),
        ("mmHG", "mmHg"), ("mmhg", "mmHg"),
        *((p, "beats/min") for p in ("beat/min", "beats per minute", "beats/minute", "BPM")),
        ("mL/min per 1.73 m2", "mL/min/1.73 m2"),
        *((p, "mg/g") for p in ("mg/g Cr", "mg/gCr", "mg/gCre")),
        ("ng/mL/hour", "ng/mL/h"), ("cm/second", "cm/s"), ("ml/kg/min", "mL/kg/min"),
    ],
)
def test_a_printed_spelling_reads_as_its_unit(printed, read_today):
    assert normalize_unit(read_today) is not None
    assert normalize_unit(printed) == normalize_unit(read_today)


@pytest.mark.parametrize("printed", ["uU/mL", "μU/mL", "µU/mL"])
def test_micro_units_per_millilitre_are_read_and_stay_apart_from_international_units(printed):
    assert normalize_unit(printed) == "uU/mL"
    assert unit_families("uU/mL") == unit_families("mU/mL")
    assert convert_value(1, "uU/mL", "mU/L") == pytest.approx(1)
    assert convert_value(1, "uU/mL", "u[IU]/mL") is None


def test_a_count_per_thousand_is_not_stripped_as_a_value():
    # `1000/uL` answered `/uL`, a thousandth of the count.
    assert convert_value(1, normalize_unit("1000/uL"), "/uL") == pytest.approx(1000)


@pytest.mark.parametrize("text", ["D.", "S.", "Mg", "x/L", "beats per", "mg Cr", "mL/hr Cr"])
def test_the_repairs_do_not_make_a_unit_out_of_something_else(text):
    assert normalize_unit(text) is None


def test_a_value_printed_in_front_is_still_split_off():
    assert parse_value_unit("150 Kg").unit == "kg"
    assert parse_value_unit("1000 /uL") == ParsedQuantity("", 1000.0, "/uL")


@pytest.mark.parametrize("printed", [
    "copies/mL", "copies/ml", "Copies/mL", "copies per mL", "cp/mL", "cp/ml", "拷贝/mL", "拷贝/毫升", "拷貝/mL",
    "CFU/mL", "cfu/ml", "cfu/mL",
])
def test_copies_and_colony_forming_units_are_a_count_per_volume(printed):
    """As `cells/uL` is (#514). In one cell with its value the number was lost too."""
    assert normalize_unit(printed) == "/mL"
    assert parse_value_unit(f"2000000 {printed}") == ParsedQuantity("", 2000000.0, "/mL")
    assert parse_value_unit(f"<20 {printed}") == ParsedQuantity("<", 20.0, "/mL")


@pytest.mark.parametrize("printed", ["log copies/mL", "log10 copies/mL", "log₁₀ copies/mL", "lg copies/mL", "copies/cell"])
def test_a_logarithm_of_copies_is_not_read_as_copies(printed):
    assert normalize_unit(printed) is None
    assert parse_value_unit(f"5.2 {printed}").unit != "/mL"


@pytest.mark.parametrize("unit", ["copies/mL", "IU/mL", "cells/uL"])
def test_a_superscript_power_apart_from_its_number_is_not_glued_to_it(unit):
    # `2.5 10³ IU/mL` was 2.5103, and `10³ IU/mL` in the unit column lost its power.
    assert parse_value_unit(f"2.5 10³ {unit}") == parse_value_unit(f"2.5 10^3 {unit}") == ParsedQuantity("", None, None)
    assert normalize_unit(f"10³ {unit}") is None
    assert parse_value_unit(f"2.5×10³ {unit}").value == 2500.0


@pytest.mark.parametrize(("printed", "ucum"), [("10³/uL", "10*3/uL"), ("10⁴/μL", "10*4/uL"), ("×10⁹/L", "10*9/L"), ("10¹²/L", "10*12/L")])
def test_a_superscript_power_of_a_count_unit_is_still_the_units(printed, ucum):
    assert normalize_unit(printed) == ucum
    assert parse_value_unit(f"450 {printed}") == ParsedQuantity("", 450.0, ucum)


@pytest.mark.parametrize(
    "cell",
    [
        "T3 1.2 nmol/L",
        "T3\t1.2 nmol/L",
        "T3\u30001.2 nmol/L",
        "游离T3 4.5 pmol/L",
        "FT4 12.5 pmol/L",
        "CA199 35 U/mL",
        "CA125 20 U/mL",
        "B12 300 pg/mL",
        "维生素B12 300 pg/mL",
        "Vitamin D3 30 ng/mL",
        "IL-6 5.2 pg/mL",
        "CD4 500 /uL",
        "FEV1 2.5 L",
        "P50 26 mmHg",
        "PM2.5 35 ug/m3",
    ],
)
def test_trailing_digit_in_name_is_not_glued_to_value_across_whitespace(cell):
    """A digit at the end of a test name must not merge with the value (#522)."""
    assert parse_value_unit(cell) == ParsedQuantity("", None, None)


@pytest.mark.parametrize(
    ("cell", "expected"),
    [
        ("Hb 13.5 g/dL", ParsedQuantity("", 13.5, "g/dL")),
        ("Glucose 5.4 mmol/L", ParsedQuantity("", 5.4, "mmol/L")),
        ("TSH 2.1 mIU/L", ParsedQuantity("", 2.1, "m[IU]/L")),
        ("1.2 nmol/L", ParsedQuantity("", 1.2, "nmol/L")),
        ("每分钟90次", ParsedQuantity("", 90.0, "/min")),
        ("每分钟 90 次", ParsedQuantity("", 90.0, "/min")),
        ("葡萄糖70克", ParsedQuantity("", 70.0, "g")),
    ],
)
def test_name_without_trailing_digit_and_cjk_svo_still_parse(cell, expected):
    assert parse_value_unit(cell) == expected
