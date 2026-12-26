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
