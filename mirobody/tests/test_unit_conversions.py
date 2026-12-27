"""Mass <-> substance conversions must give the physiologically right number.

`normalize_unit` answering UCUM only says the unit was recognised. Whether a
value becomes the right number is a different mechanism: mass <-> substance
needs the analyte's molar mass, keyed by LOINC code in `units.convert`.
A wrong molar mass turned 150 mg/dL of triglyceride into 3.88 mmol/L instead of
1.69 — the module comments record that exact bug, which is why this test exists.

Every expected value below is chemistry (IUPAC atomic weights), not a
measurement from any dataset: the same conversion rules hold for a hospital
report and for a research spreadsheet.
"""

from __future__ import annotations

from mirobody.standardize import terminology

#: analyte, from, to, value, expected, loinc ("" when no code is needed)
CONVERSIONS = (
    ("glucose", "mg/dL", "mmol/L", 90.0, 4.995, "2339-0", "MW 180.16"),
    ("cholesterol", "mg/dL", "mmol/L", 200.0, 5.172, "2093-3", "MW 386.65"),
    ("triglycerides", "mg/dL", "mmol/L", 150.0, 1.693, "2571-8", "MW 885.4, TG-specific"),
    ("HDL", "mg/dL", "mmol/L", 50.0, 1.293, "2085-9", "MW 386.65"),
    ("LDL", "mg/dL", "mmol/L", 130.0, 3.362, "2089-1", "MW 386.65"),
    ("creatinine", "mg/dL", "umol/L", 1.0, 88.4, "2160-0", "MW 113.12"),
    ("calcium", "mg/dL", "mmol/L", 9.5, 2.371, "17861-6", "MW 40.08"),
    ("hemoglobin", "g/dL", "g/L", 14.0, 140.0, "718-7", "decimal prefix"),
    ("weight", "lb", "kg", 154.0, 69.85, "", "0.45359237"),
    ("height", "in", "cm", 70.0, 177.8, "", "2.54"),
    ("temperature", "Cel", "[degF]", 37.0, 98.6, "8310-5", "affine, not a factor"),
)

TOLERANCE = 0.01


def _convert(frm, to, value, loinc):
    return terminology.convert_unit(value, frm, to, loinc)


def test_physiological_conversions_are_correct():
    """Each pair must land within 1% of its textbook equivalence."""
    wrong = []
    for name, frm, to, value, expected, loinc, _note in CONVERSIONS:
        out = _convert(frm, to, value, loinc)
        if not out.get("success"):
            wrong.append((name, frm, to, "conversion refused", out.get("error")))
            continue
        got = out["converted"]
        rel = abs(got - expected) / abs(expected)
        if rel > TOLERANCE:
            wrong.append((name, frm, to, round(got, 4), round(expected, 4)))
    assert not wrong, f"conversions outside 1%: {wrong}"


def test_molar_mass_is_per_analyte():
    """Triglyceride must not borrow the cholesterol molar mass.

    150 mg/dL of TG is 1.69 mmol/L; with cholesterol's 386.65 it would read 3.88,
    which is the difference between "normal" and "severely elevated".
    """
    out = _convert("mg/dL", "mmol/L", 150.0, "2571-8")
    assert out.get("success"), out
    assert 1.6 < out["converted"] < 1.8, out["converted"]


def test_affine_conversion_is_not_a_factor():
    """Temperature is affine: 37 C is 98.6 F, and 0 C must be 32 F, not 0."""
    out = _convert("Cel", "[degF]", 0.0, "")
    assert out.get("success"), out
    assert abs(out["converted"] - 32.0) < 0.5, out["converted"]


def test_unknown_unit_is_refused_not_guessed():
    """A unit we do not know must leave the value unconverted, with a reason.

    `success` reports that the CALL was well formed; `converted is None` plus a
    `reason` is how a refusal is expressed. A number that passed through
    unchanged would be the dangerous outcome.
    """
    out = _convert("furlongs", "m", 1.0, "")
    assert out.get("converted") is None, out
    assert out.get("reason"), out


def test_printed_unit_spellings_normalize_without_changing_their_scale():
    from mirobody.kernel.units import normalize_unit, parse_value_unit

    spellings = {
        "kg/m**2": "kg/m2", "ｋｇ／ｍ＊＊２": "kg/m2", "Novolin R, IU": "[IU]",
        "胰岛素，IU": "[IU]", "ohms": "Ohm", "1000 cell/uL": "10*3/uL",
        "million cells/uL": "10*6/uL", "mmol/Kg": "mmol/kg", "kcal/day": "kcal/d",
    }
    for printed, expected in spellings.items():
        assert normalize_unit(printed) == expected, printed
    for printed, expected in (("24 kg/m**2", "kg/m2"), ("240 1000 cell/uL", "10*3/uL"),
                              ("4.5 million cells/uL", "10*6/uL")):
        assert parse_value_unit(printed).unit == expected, printed


def test_a_volume_fraction_is_one_series_in_percent_or_l_per_l():
    """Hematocrit prints as `45 %` or `0.45 L/L`: one quantity, a factor of
    100 apart (#202). Both fold to the pair a stored percent already has."""
    from mirobody.kernel.units import (canonicalize, conversion_factor, convert_value, normalize_unit,
                                partition_units)

    assert {normalize_unit(u) for u in ("L/L", "l/l", "L/l", "升/升")} == {"L/L"}
    assert conversion_factor("L/L", "%") == 100 and conversion_factor("%", "L/L") == 0.01
    assert convert_value(0.45, "L/L", "%") == 45.0 and convert_value(45.0, "%", "L/L") == 0.45
    assert partition_units(["%", "L/L", "/uL"], loinc_code="4544-3") == [["%", "L/L"], ["/uL"]]
    assert canonicalize(0.45, "L/L") == canonicalize(45, "%") == (45.0, "%")


def test_a_percent_is_not_every_dimensionless_unit():
    """A percent is a hundredth of whichever whole its analyte names. HbA1c
    6.5 % (NGSP) is 48 mmol/mol (IFCC), not 65; a count, a dose per body mass,
    a time per day and a bare index (`1`) are dimensionless too."""
    from mirobody.kernel.units import convertible

    for other in ("mmol/mol", "10*9", "10*9/L", "mg/kg", "h/d", "1", "mg/g"):
        assert not convertible("%", other), other
        assert not convertible("L/L", other), other
    assert _convert("%", "mmol/mol", 6.5, "4548-4")["converted"] is None


def test_comma_separated_competing_units_are_refused():
    from mirobody.kernel.units import normalize_unit

    for printed in ("mg/dL, mmol/L", "mmol/L, mg/dL", "mg/dL, mg/L", "mg/dL，mmol/L"):
        assert normalize_unit(printed) is None, printed
        assert _convert(printed, "mg/dL", 90.0, "2339-0")["converted"] is None



def test_a_molar_conversion_without_a_code_asks_for_the_code():
    """212 mg/dL and 4.90 mmol/L of cholesterol convert, through its molar
    mass. Called without `loinc_code`, the refusal said "not interconvertible,
    report the readings separately", and a small model told the person their
    two results could not be compared (#271). It names the missing input."""
    from mirobody.kernel.units import needs_molar_mass

    assert needs_molar_mass("mg/dL", "mmol/L") and needs_molar_mass("umol/L", "g/L")
    assert not needs_molar_mass("mg/dL", "g/L") and not needs_molar_mass("%", "mmol/L")
    assert not needs_molar_mass("kg/m2", "mmol/L")

    bare = _convert("mg/dL", "mmol/L", 212.0, "")
    assert bare["converted"] is None and "loinc_code" in bare["reason"], bare
    assert "separately" not in bare["reason"], bare
    coded = _convert("mg/dL", "mmol/L", 212.0, "2093-3")
    assert abs(coded["converted"] - 5.483) < 0.001, coded
    # The moles code of the same analyte bridges as well: the mmol/L reading's row carries it.
    assert abs(_convert("mmol/L", "mg/dL", 4.9, "14647-2")["converted"] - 189.46) < 0.01

    # 33863-2 is cystatin C, a protein the molar table does not carry.
    unknown = _convert("mg/dL", "mmol/L", 1.0, "33863-2")
    assert unknown["converted"] is None and "33863-2" in unknown["reason"], unknown
    assert "loinc_code" not in unknown["reason"], unknown
    # Hemoglobin converts through the monomer convention (#382) since its
    # analyte joined the table; it used to stand in for an unknown one here.
    assert abs(_convert("g/dL", "mmol/L", 14.0, "718-7")["converted"] - 8.688) < 0.001
    # Units that no molar mass bridges keep the plain refusal.
    assert "loinc_code" not in _convert("%", "mmol/mol", 6.5, "")["reason"]


def test_signed_value_with_comparator_keeps_sign_and_comparator():
    """Negative readings with comparators (DEXA T-score `≤-2.5`, base excess
    `<-2.0 mmol/L`) must keep both the sign and the comparator rather than
    silently flipping to positive with a dropped comparator."""
    from mirobody.standardize.parse import parse_value
    from mirobody.kernel.units import ParsedQuantity, parse_value_unit

    cases = (
        ("<-2.5", ParsedQuantity("<", -2.5, None), "<"),
        ("< -2.5", ParsedQuantity("<", -2.5, None), "<"),
        ("≤-2.5", ParsedQuantity("≤", -2.5, None), "<="),
        (">-1.0", ParsedQuantity(">", -1.0, None), ">"),
        (">= -3.0 mmol/L", ParsedQuantity(">=", -3.0, "mmol/L"), ">="),
        ("<-2.0 mmol/L", ParsedQuantity("<", -2.0, "mmol/L"), "<"),
        ("<+5.0", ParsedQuantity("<", 5.0, None), "<"),
        ("~-0.5 Cel", ParsedQuantity("~", -0.5, "Cel"), ""),
        ("-2.5 mmol/L", ParsedQuantity("", -2.5, "mmol/L"), ""),
        ("+2.5 mmol/L", ParsedQuantity("", 2.5, "mmol/L"), ""),
    )
    for raw, expected, expected_cmp in cases:
        assert parse_value_unit(raw) == expected, raw
        parsed = parse_value(raw)
        assert parsed.value_num == expected.value, raw
        assert parsed.comparator == expected_cmp, raw
        assert parsed.unit_ucum == (expected.unit or ""), raw


def test_a_value_in_e_notation_keeps_its_exponent():
    """Viral loads print as ``2.0E+01 IU/mL`` or ``1.0E+03 copies/mL``. The
    exponent is part of the number: read as a unit, ``E`` is the German
    Einheit, and ``2E+06 copies/mL`` was stored as 2 U."""
    from mirobody.standardize.parse import parse_value
    from mirobody.kernel.units import ParsedQuantity, parse_value_unit

    cases = (
        ("<2.0E+01 IU/mL", ParsedQuantity("<", 20.0, "[IU]/mL"), "<", "[IU]/mL"),
        ("2.5E3 IU/mL", ParsedQuantity("", 2500.0, "[IU]/mL"), "", "[IU]/mL"),
        ("1.2e-3 mg/L", ParsedQuantity("", 0.0012, "mg/L"), "", "mg/L"),
        ("2E+06 copies/mL", ParsedQuantity("", 2000000.0, None), "", ""),
        ("1.0E+03", ParsedQuantity("", 1000.0, None), "", ""),
    )
    for raw, expected, expected_cmp, expected_ucum in cases:
        assert parse_value_unit(raw) == expected, raw
        parsed = parse_value(raw)
        assert parsed.value_kind == "quantity", raw
        assert parsed.value_num == expected.value, raw
        assert parsed.comparator == expected_cmp, raw
        assert parsed.unit_ucum == expected_ucum, raw


def test_a_spaced_e_unit_is_still_a_unit_not_an_exponent():
    """``4.5 E9/L`` is an analyser's spelling of 4.5 x 10*9/L, and ``5 E``
    is five Einheiten: the space keeps the E with the unit."""
    from mirobody.standardize.parse import parse_value

    assert parse_value("4.5 E9/L").value_num == 4.5
    assert parse_value("4.5 E9/L").unit_ucum == "10*9/L"
    assert parse_value("5 E").value_num == 5.0
    assert parse_value("5 E").unit_ucum == "U"


def test_reconcile_unit_crosses_the_molar_bridge_with_the_metric_code():
    """`quality.reconcile_unit` reported a glucose in mmol/L as a dimension
    conflict against `bloodGlucoses` (mg/dL, 2339-0), where `convert_value`
    with the same code gives the number."""
    from mirobody.kernel import quality

    got = quality.reconcile_unit("mmol/L", "mg/dL", 5.6, loinc_code="2339-0")
    assert got.flag == quality.FLAG_UNIT_CONVERTED and got.error == "", got
    assert got.unit == "mg/dL" and abs(got.value - 100.89) < 0.01, got
    # Without the code the bridge is unknown, and the answer is unchanged.
    assert quality.reconcile_unit("mmol/L", "mg/dL", 5.6).error == quality.ERR_UNIT_DIMENSION_CONFLICT


if __name__ == "__main__":  # runs without pytest, same as the axis test
    failures = 0
    for name, fn in sorted(globals().items()):
        if not name.startswith("test_") or not callable(fn):
            continue
        try:
            fn()
            print(f"  PASS {name}")
        except AssertionError as exc:
            failures += 1
            print(f"  FAIL {name}: {str(exc)[:200]}")
        except Exception as exc:
            failures += 1
            print(f"  ERROR {name}: {exc!r}")
    raise SystemExit(1 if failures else 0)
