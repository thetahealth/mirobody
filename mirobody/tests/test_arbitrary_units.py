"""An arbitrary unit is commensurable with nothing but itself (UCUM §24, step 1 of #390).

`[IU]` shared the dimension of the enzyme unit `U`, so 5 [IU]/L of FSH
converted 1:1 to U/L and, once katal read as `U` (#384), to 0.083 ukat/L. An
international unit is defined per substance by a reference preparation; no
factor takes it to an enzyme's umol/min.
"""

from __future__ import annotations

import pytest

from mirobody.kernel.units import (
    UCUM_FAMILY,
    canonicalize,
    convert_value,
    convertible,
    normalize_unit,
    partition_units,
    scale,
)

IU_UNITS = ("[IU]", "m[IU]", "k[IU]", "[IU]/L", "[IU]/mL", "[IU]/dL", "m[IU]/L", "m[IU]/mL", "k[IU]/L", "u[IU]/mL")
ENZYME_UNITS = ("U", "mU", "kU", "kat", "ukat", "U/L", "U/mL", "mU/L", "kU/L", "kat/L", "ukat/L", "nkat/L")


@pytest.mark.parametrize("iu", IU_UNITS)
@pytest.mark.parametrize("enzyme", ENZYME_UNITS)
def test_an_international_unit_is_neither_an_enzyme_unit_nor_a_katal(iu, enzyme):
    assert not convertible(iu, enzyme) and not convertible(enzyme, iu)
    assert convert_value(1, iu, enzyme) is None and convert_value(1, enzyme, iu) is None


def test_an_international_unit_converts_to_itself():
    assert convert_value(2.5, "u[IU]/mL", "m[IU]/L") == pytest.approx(2.5)
    assert convert_value(1, "[IU]/mL", "[IU]/L") == pytest.approx(1000)
    assert convert_value(1, "k[IU]/L", "[IU]/mL") == pytest.approx(1)
    assert convert_value(400, "[IU]", "k[IU]") == pytest.approx(0.4)
    folded = canonicalize(2.5, "u[IU]/mL")
    assert folded.unit == "[IU]/L" and folded.value == pytest.approx(0.0025)
    assert partition_units(["m[IU]/L", "U/L", "u[IU]/mL", "ukat/L"]) == [["m[IU]/L", "u[IU]/mL"], ["U/L", "ukat/L"]]


def test_katal_and_the_enzyme_unit_still_convert():
    assert convert_value(60, "U/L", "ukat/L") == pytest.approx(1)
    assert convert_value(1, "ukat/L", "U/L") == pytest.approx(60)
    assert convert_value(1, "kat", "U") == pytest.approx(60_000_000)
    assert convert_value(1, "U/L", "mU/mL") == pytest.approx(1)
    folded = canonicalize(1, "ukat/L")
    assert folded.unit == "U/L" and folded.value == pytest.approx(60)
    assert canonicalize(30, "U/L") == (30.0, "U/L")


def test_each_arbitrary_unit_is_a_dimension_of_its_own():
    assert convert_value(1, "[arb'U]/mL", "[arb'U]/L") == pytest.approx(1000)
    for a, b in (("[arb'U]", "[IU]"), ("[arb'U]/mL", "[IU]/mL"), ("[arb'U]/mL", "U/mL"), ("[GPL'U]", "[MPL'U]"),
                 ("[GPL'U]", "[arb'U]"), ("[beth'U]", "[arb'U]"), ("[IU]", "1"), ("[IU]/L", "/L")):
        assert not convertible(a, b) and not convertible(b, a), (a, b)
    for unit in ("[GPL'U]", "[MPL'U]", "[APL'U]"):
        assert normalize_unit(unit) == unit and UCUM_FAMILY[unit] == "ACnc"
        assert scale(unit) == (((unit, 1),), 1.0)


def test_the_arbitrary_units_are_the_ones_ucum_marks_arbitrary():
    """The list in `convert.py` is hand-written and UCUM's own table ships
    beside it: every unit the family table uses that UCUM marks arbitrary has
    a dimension of its own, and nothing else does."""
    from mirobody.kernel.units import convert, essence

    definitions = essence._table()[2]
    arbitrary = set()
    for unit in UCUM_FAMILY:
        for atom in essence.atoms_of(unit):
            split = essence._split(atom)
            if split and definitions.get(split[1], {}).get("arbitrary"):
                arbitrary.add(split[1])
    assert arbitrary == set(convert._ARBITRARY)
    for unit in convert._ARBITRARY:
        assert convert._BASE[unit] == (unit, 1.0)


def test_an_enzyme_printed_in_iu_still_codes_and_keeps_its_own_unit():
    """The resolver admits `IU/L` on a catalytic code (a report's old name
    for the enzyme unit), so the reading is coded; its canonical pair is in
    `[IU]/L`, no longer in `U/L`."""
    from mirobody import standardize

    parsed = standardize.parse_value("30", "IU/L")
    key = standardize.name_key("ALT")
    coding = standardize.code(
        "ALT", name_key=key, local_key=f"{key}|{parsed.unit_ucum}", value_kind=parsed.value_kind,
        value_text="30", value_num=parsed.value_num, unit_text="IU/L", unit_ucum=parsed.unit_ucum,
    )
    assert coding.code == "1742-6"
    assert (coding.value_canonical, coding.unit_canonical) == (30.0, "[IU]/L")


def test_a_unit_of_the_metrics_own_family_is_admitted_not_a_conflict():
    """A report prints an allergen IgE in `kU/L` and the catalogue declares
    `k[IU]/L`. With no factor between them the reading is kept in its own
    unit and marked unverified; two units that share no family still conflict."""
    from mirobody.kernel import quality

    got = quality.reconcile_unit("kU/L", "k[IU]/L", 0.35)
    assert got == quality.ReconciledUnit(0.35, "kU/L", quality.FLAG_UNVERIFIED_UNIT, "")
    assert quality.reconcile_unit("U/L", "[IU]/L", 30).flag == quality.FLAG_UNVERIFIED_UNIT
    same = quality.reconcile_unit("uIU/mL", "m[IU]/L", 2.5)
    assert same.flag == quality.FLAG_UNIT_CONVERTED and same.value == pytest.approx(2.5)
    assert quality.reconcile_unit("mmol/L", "mg/dL", 5.6).error == quality.ERR_UNIT_DIMENSION_CONFLICT
    assert quality.reconcile_unit("kg", "[IU]/L", 1).error == quality.ERR_UNIT_DIMENSION_CONFLICT
