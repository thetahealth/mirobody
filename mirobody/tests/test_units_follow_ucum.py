"""The units engine reads a unit the way UCUM writes it (step 1 of #390).

LOINC's `EXAMPLE_UCUM_UNITS` is the unit a coded series is to be stored in,
and 36 of the 871 quantitative series that hold a top-2000 code had an example
this engine could not read: a bare annotation (`{ratio}`, `{M.o.M}`), an
annotation on a unit (`mg/mg{creat}`, `{#}/(24.h)`), a ratio of two enzyme
activities (`U/U`). A parenthesised time (`mg/(24.h)`) normalized and then
had no dimension. Each test names one rule and the cases it must leave alone.
"""

from __future__ import annotations

import math

import pytest

from mirobody.kernel import units
from mirobody.kernel.units import (
    UCUM_FAMILY,
    canonical_unit,
    canonicalize,
    conversion_factor,
    convert_value,
    convertible,
    normalize_unit,
    parse_value_unit,
    scale,
    unit_families,
    unit_family,
)

DAY = 86400.0


# --- 1. an annotation is the unit 1 ---------------------------------------------------


@pytest.mark.parametrize("unit", ["{ratio}", "{M.o.M}", "{index_val}", "{Index_val}", "{INR}", "{#}", "{score}"])
def test_a_bare_annotation_is_dimensionless(unit):
    assert scale(unit) == ((), 1.0)
    assert convert_value(1.5, unit, "1") == 1.5
    assert canonicalize(1.5, unit) == (1.5, "1")


def test_an_annotation_on_a_unit_adds_nothing_to_its_dimension():
    assert scale("{#}/(24.h)") == scale("/(24.h)") == ((("T", -1),), 1 / DAY)
    assert scale("mg/g{creat}") == scale("mg/g")
    assert scale("mg/mg{creat}") == ((), 1.0)
    assert scale("mL/min/{1.73_m2}") == scale("mL/min")
    assert scale("{cells}/uL") == scale("/uL")
    assert convert_value(7, "{#}/(24.h)", "/d") == pytest.approx(7)


def test_a_bare_annotation_normalizes_to_itself_and_claims_no_property():
    """`{titer}` is the example unit of Titr codes and `{copies}` of Num
    codes. As `1` it would carry the ratio properties into the unit gate and
    refuse 3,800 codes the unit LOINC declares for them."""
    for unit in ("{ratio}", "{M.o.M}", "{INR}", "{titer}", "{Ct_value}", "{Z-score}"):
        assert normalize_unit(unit) == unit
        assert unit_family(unit) is None and unit_families(unit) == frozenset()
    assert parse_value_unit("1.2 {ratio}") == units.ParsedQuantity("", 1.2, "{ratio}")
    # The annotations the family table names keep their own family.
    assert normalize_unit("{#}") == "{#}" and unit_family("{#}") == "Num"
    assert normalize_unit("{score}") == "{score}" and unit_family("{score}") == "Score"
    # On a unit the annotation is dropped, as before.
    assert normalize_unit("mg/g{creat}") == "mg/g"
    assert normalize_unit("{#}/(24.h)") == "/(24.h)" and unit_family("/(24.h)") == "NRat"
    assert normalize_unit("mg/mg{creat}") == "mg/mg" and unit_family("mg/mg") == "MRto"
    assert normalize_unit("g/mmol{creat}") == "g/mmol"


@pytest.mark.parametrize("text", ["{}", "{见报告}", "{a}{b}", "{ratio", "ratio}", "{ra{tio}}"])
def test_braces_that_are_not_one_ucum_annotation_are_not_a_unit(text):
    assert normalize_unit(text) is None


def test_an_annotation_does_not_make_an_unknown_or_atomic_unit_readable():
    # A percent converts to `L/L` only, annotated or not.
    assert scale("%{vol}") is None and scale("%") is None
    assert not convertible("{ratio}", "%")
    # Noise stays noise: the unit under the annotation must be one the table knows.
    assert scale("mgL{creat}") is None and scale("mgL") is None
    # An equivalent has no factor on purpose (valence), a temperature has an offset.
    assert scale("meq/L") is None and scale("Cel") is None
    assert not convertible("{#}", "mg") and not convertible("{#}", "/min")


def test_an_annotation_outside_the_dose_form_table_is_not_a_dose_unit():
    from mirobody.kernel import meds

    assert meds.normalize_dose_unit("{titer}") is None
    assert meds.normalize_dose_unit("{tablet}") == "{tablet}"
    assert meds.normalize_dose_unit("mg/{actuat}") == "mg/{actuat}"
    assert meds.normalize_dose_unit("mg") == "mg"


def test_removing_annotations_keeps_everything_else():
    from mirobody.kernel.units.essence import without_annotations

    for expr, bare in (
        ("mg/g{creat}", "mg/g"), ("mL/min/{1.73_m2}", "mL/min"), ("{#}/(24.h)", "/(24.h)"), ("{ratio}", ""),
        ("{a}{b}", ""), ("{a} {b}", ""), ("mg / {x}", "mg "), ("mg//{x}", "mg/"), ("/{x}/{y}", ""),
        # A brace that is never closed is not an annotation, and neither is a closing one alone.
        ("mg{creat", "mg{creat"), ("mg}", "mg}"), ("a}b{c}d", "a}bd"), ("{a{b}c}", "c}"), ("", ""), ("mg/dL", "mg/dL"),
    ):
        assert without_annotations(expr) == bare, expr


def test_a_long_unit_string_is_read_in_one_pass():
    """`scale` hands the annotation scan whatever unit a caller typed. As a
    regular expression that scan was quadratic: 40,000 spaces sent to
    `convert_value` took three seconds, and CodeQL named it on the PR."""
    import time

    started = time.perf_counter()
    for text in (" " * 200_000, "{" * 200_000, " {a}" * 50_000, "/ " * 100_000 + "{a}", "mg" + " " * 200_000 + "{x}"):
        scale(text)
        assert convert_value(1.0, text, "mg") in (None, 1.0)
    assert time.perf_counter() - started < 2.0


# --- 2. a parenthesised term is one divisor ---------------------------------------------


def test_a_collection_time_in_parentheses_is_a_time():
    assert scale("/(24.h)") == ((("T", -1),), 1 / DAY)
    assert scale("mg/(24.h)") == ((("M", 1), ("T", -1)), 1e-3 / DAY)
    assert scale("mmol/(24.h)") == ((("N", 1), ("T", -1)), 1e-3 / DAY)
    assert convert_value(0.2, "g/(24.h)", "mg/(24.h)") == pytest.approx(200)
    assert convert_value(150, "mg/(24.h)", "mg/d") == pytest.approx(150)
    assert convert_value(120, "mg/(12.h)", "mg/(24.h)") == pytest.approx(240)
    assert convert_value(1440, "mL/(24.h)", "mL/min") == pytest.approx(1)
    assert canonical_unit("mg/(24.h)") == "g/s"


def test_a_24_hour_amount_still_converts_to_nothing_else():
    # Mass to moles needs the analyte, and the bridge is per volume only.
    assert not convertible("mg/(24.h)", "mmol/(24.h)", loinc_code="2889-4")
    assert not convertible("mg/(24.h)", "mg/dL") and not convertible("mg/(24.h)", "mg")
    assert scale("meq/(24.h)") is None
    assert scale("mg/(24.h") is None and scale("mg/24.h)") is None


def test_each_solidus_divides_left_to_right():
    assert scale("mL/min/kg") == ((("M", -1), ("T", -1), ("V", 1)), pytest.approx(1e-3 / 60 / 1e3))
    assert convert_value(3.5, "L/min/m2", "mL/min/m2") == pytest.approx(3500)
    assert convert_value(60, "mL/h/kg", "mL/min/kg") == pytest.approx(1)
    # The canonical unit says so too: `L/g.s` would be litres per gram times seconds.
    assert canonical_unit("mL/min/kg") == "L/g/s"
    assert canonical_unit("kg/m2") == "g/m2" and canonical_unit("mg/dL") == "g/L"


def test_units_that_parsed_before_keep_their_factor():
    for src, dst, factor in (
        ("mg/dL", "g/L", 0.01), ("10*9/L", "/uL", 1000.0), ("kg", "[lb_av]", 1 / 0.45359237),
        ("mm[Hg]", "kPa", 0.133322), ("kcal", "kJ", 4.184), ("cm", "[in_i]", 1 / 2.54),
        ("mmol/mol", "1", 1e-3), ("ukat/L", "U/L", 60.0), ("uV.s", "uV.ms", None),
    ):
        assert conversion_factor(src, dst) == (factor if factor is None else pytest.approx(factor)), (src, dst)
    assert scale("1") == ((), 1.0) and scale("10*6") == ((), 1e6)
    assert scale("mPa.s") == ((("P", 1), ("T", 1)), 1e-3)


# --- 4. a ratio of two enzyme activities ------------------------------------------------


def test_an_enzyme_ratio_is_dimensionless():
    assert normalize_unit("U/U") == "U/U" and unit_family("U/U") == "CRto"
    assert scale("U/U") == ((), 1.0)
    assert convert_value(1.2, "U/U", "1") == 1.2
    # An activity and an activity concentration are what they were.
    assert scale("U") == ((("A", 1),), 1.0)
    assert scale("U/L") == ((("A", 1), ("V", -1)), 1.0)
    assert not convertible("U/U", "U/L") and not convertible("U/U", "U")


# --- the tables as a whole ----------------------------------------------------------------


def test_every_family_unit_reads_as_ucum_reads_it():
    """Every unit `scale` reads is split the way UCUM's grammar splits it and
    is worth what UCUM's own table says, a parenthesised or twice-divided
    unit included. Arbitrary and special units have no UCUM magnitude."""
    from mirobody.kernel.units.essence import magnitude

    reference: dict[tuple, str] = {}
    newly_read = ("mg/(24.h)", "mmol/(24.h)", "/(24.h)", "mL/min/kg", "L/min/m2", "U/U", "mg/mg", "g/mmol", "d/(7.d)")
    for unit in UCUM_FAMILY:
        parsed, ucum = scale(unit), magnitude(unit)
        if parsed is None or ucum is None:
            assert unit not in newly_read, unit
            continue
        ref = reference.setdefault(parsed[0], unit)
        assert ucum[1] == magnitude(ref)[1], (unit, ref)
        assert math.isclose(conversion_factor(unit, ref), ucum[0] / magnitude(ref)[0], rel_tol=1e-9), (unit, ref)


#: Distinct `EXAMPLE_UCUM_UNITS` spellings in the shipped bundle that do not
#: normalize. 250 before the engine read annotations (4,557 uses); what is
#: left is units the family table has no row for (`cm[H2O]/(L/s)`, `mg/(2.h)`).
#: Only ever lowered. The 2026-12 cut (#449) took two away with the codes it
#: dropped (`10^6`, `10*8`) and brought eight only its added codes declare
#: (`[hnsf'U]`, `cd.s/m2`, `mL/(72.h)`, `umho/cm`): 197 -> 203.
UNREAD_EXAMPLE_UNITS_CEILING = 203


def test_loinc_example_units_this_engine_cannot_read_only_shrink():
    from mirobody.standardize.code import _declared_loinc_units, loinc_units

    spellings: set[str] = set()
    for declared in _declared_loinc_units().values():
        spellings.update(t.strip() for t in declared.replace(",", ";").split(";") if t.strip())
    assert len(spellings) > 500, "loinc_units.tsv is missing from the bundle"
    unread = sorted(s for s in spellings if normalize_unit(s) is None)
    assert len(unread) <= UNREAD_EXAMPLE_UNITS_CEILING, unread
    assert not [s for s in unread if s.startswith("{") and s.endswith("}") and s.count("{") == 1]
    # The examples #390 measured as unreadable, by a code that declares each.
    assert loinc_units("6301-6") == ("{INR}",)
    assert loinc_units("1916-6") == ("U/U",)
    assert loinc_units("3097-3") == ("mg/mg",)
    assert loinc_units("34366-5") == ("g/mmol",)
    assert loinc_units("41950-7") == ("/(24.h)",)
    assert loinc_units("3181-5") == ("[GPL'U]",)
    for code in ("6301-6", "1916-6", "3097-3", "34366-5", "41950-7"):
        assert scale(loinc_units(code)[0]) is not None, code
    # A code whose example already read is unchanged.
    assert loinc_units("2345-7") == ("mg/dL",) and loinc_units("1742-6") == ("U/L",)


def test_the_unit_gate_reads_an_annotation_as_no_evidence():
    from mirobody.kernel.resolver import resolve_reading

    named = resolve_reading("AST/ALT", "1.2", "")
    assert named.loinc == "1916-6"
    assert resolve_reading("AST/ALT", "1.2", "{ratio}").loinc == named.loinc
    assert resolve_reading("AST/ALT", "1.2", "U/U").loinc == named.loinc
