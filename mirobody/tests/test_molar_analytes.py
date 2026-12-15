"""The molar-mass bridge keyed by analyte (#382): `res/molar/analytes.tsv`,
the code index generated from the bundle, and the conversions they allow.

The table's masses are checked two independent ways: against the formula
each row names (IUPAC 2021 standard atomic weights, abridged), and against
the clinical conversion factor its note quotes (`1 ug/dL = 27.59 nmol/L`).
A wrong formula and a wrong factor would have to agree to pass both."""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path

import pytest

from mirobody.kernel import units
from mirobody.kernel.units.convert import analyte_of, analyte_rows

ROOT = Path(__file__).resolve().parents[2]

#: IUPAC 2021 standard atomic weights, abridged to five significant figures.
ATOMIC = {
    "H": 1.008, "C": 12.011, "N": 14.007, "O": 15.999, "S": 32.06, "P": 30.974, "Cl": 35.45,
    "Na": 22.990, "K": 39.098, "Ca": 40.078, "Mg": 24.305, "Fe": 55.845, "Cu": 63.546, "Zn": 65.38,
    "Se": 78.971, "I": 126.90, "Li": 6.94, "Pb": 207.2, "Hg": 200.59, "As": 74.922, "Cd": 112.41,
    "Cr": 51.996, "Co": 58.933, "Al": 26.982,
}

#: The 42 codes the per-code table carried before #382, with their masses. A
#: stored reading's comparison pair was computed with these; a mass that moved
#: would move every stored glucose, cholesterol and creatinine on `recode`.
BEFORE = {
    "1558-6": 180.16, "2345-7": 180.16, "2339-0": 180.16, "14771-0": 180.16, "14749-6": 180.16,
    "15074-8": 180.16, "2093-3": 386.65, "2089-1": 386.65, "13457-7": 386.65, "2085-9": 386.65,
    "14647-2": 386.65, "22748-8": 386.65, "39469-2": 386.65, "14646-4": 386.65, "2571-8": 885.40,
    "14927-8": 885.40, "2160-0": 113.12, "14682-9": 113.12, "3084-1": 168.11, "14933-6": 168.11,
    "3094-0": 28.02, "6299-2": 28.02, "14937-7": 28.02, "59570-2": 28.02, "3091-6": 60.06,
    "22664-7": 60.06, "1975-2": 584.66, "1968-7": 584.66, "1971-1": 584.66, "14631-6": 584.66,
    "14629-0": 584.66, "14630-8": 584.66, "17861-6": 40.08, "2000-8": 40.08, "2777-1": 30.97,
    "14879-1": 30.97, "19123-9": 24.305, "2601-3": 24.305, "2498-4": 55.845, "14798-3": 55.845,
    "2823-3": 39.098, "2951-2": 22.990,
}

_FACTOR = re.compile(
    r"1 ([a-zA-Z]+/[a-zA-Z]+|mg|ug|mmol) = ([0-9.]+) ([a-zA-Z]+/[a-zA-Z]+|umol|mmol|mg)"
)


def _formula_mass(formula: str) -> float:
    return sum(ATOMIC[el] * (int(n) if n else 1) for el, n in re.findall(r"([A-Z][a-z]?)(\d*)", formula))


def test_every_row_is_well_formed():
    raw = [line.split("\t") for line in (ROOT / "mirobody/res/molar/analytes.tsv").read_text(encoding="utf-8").splitlines()
           if line.strip() and not line.startswith("#")][1:]
    heads = {cells[0] for cells in raw}
    assert len(heads) == len(raw), "an analyte is listed twice"
    for cells in raw:
        head, status = cells[0], cells[1]
        if status.startswith("="):
            target = next(c for c in raw if c[0] == status[1:])
            assert not target[1].startswith("="), f"{head}: a fold must name a molecule, not another fold"
    for row in analyte_rows().values():
        assert row.status in ("convert", "convention", "refuse"), row
        assert row.si in ("substance", "mass"), row
        assert (row.grams_per_mol is None) == (row.status == "refuse"), row
        assert row.status != "refuse" or row.note, f"{row.head}: a refusal must say why"


@pytest.mark.parametrize("row", [r for r in analyte_rows().values() if r.status == "convert"], ids=lambda r: r.head)
def test_a_converting_mass_is_its_formulas(row):
    assert row.grams_per_mol == pytest.approx(_formula_mass(row.formula), rel=5e-4)


def _quoted_factors():
    for row in analyte_rows().values():
        for src, number, dst in _FACTOR.findall(row.note):
            if "/" not in src:
                src, dst = src + "/L", dst + "/L"
            yield pytest.param(row, src, float(number), dst, id=f"{row.head}: 1 {src} = {number} {dst}")


@pytest.mark.parametrize(("row", "src", "factor", "dst"), list(_quoted_factors()))
def test_the_clinical_factor_each_note_quotes_agrees_with_the_mass(row, src, factor, dst):
    """Each factor is the one clinical conversion tables print; the mass
    must reproduce it within 0.6% (gentamicin's convention is the loosest,
    0.2%)."""
    from_ucum, to_ucum = units.normalize_unit(src), units.normalize_unit(dst)
    (src_sig, src_scale), (dst_sig, dst_scale) = units.scale(from_ucum), units.scale(to_ucum)
    if src_sig == dst_sig:
        pytest.skip("same dimension, no molar mass involved")
    mass_first = dict(src_sig).get("M") == 1
    got = src_scale / row.grams_per_mol / dst_scale if mass_first else src_scale * row.grams_per_mol / dst_scale
    assert got == pytest.approx(factor, rel=6e-3)


def test_no_mass_that_predates_the_table_moved():
    assert {code: units.MOLAR_MASS[code][0] for code in BEFORE} == BEFORE


def test_the_code_index_is_what_the_bundle_gives():
    spec = importlib.util.spec_from_file_location("molar_codes", ROOT / "scripts" / "molar_codes.py")
    script = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(script)
    shipped = (ROOT / "mirobody/res/molar/codes.tsv").read_text(encoding="utf-8")
    assert shipped == script.render(), "res/molar/codes.tsv is stale: run python scripts/molar_codes.py"
    indexed = {head for _, head in script.rows()}
    assert set(analyte_rows()) <= indexed, set(analyte_rows()) - indexed


# Golden vectors from published factors, both directions, with the mass code
# and with the moles code of each analyte.
GOLDEN = [
    ("cortisol", "2143-6", "14675-3", 1, "ug/dL", 27.59, "nmol/L"),
    ("25-OH vitamin D", "1989-3", "14635-7", 1, "ng/mL", 2.496, "nmol/L"),
    ("testosterone", "2986-8", "14913-8", 1, "ng/dL", 0.0347, "nmol/L"),
    ("capillary glucose", "32016-8", "14743-9", 95, "mg/dL", 5.273, "mmol/L"),
    ("C-peptide", "1986-9", "14633-2", 1, "ng/mL", 0.331, "nmol/L"),
    ("free T4", "3024-7", "14920-3", 1, "ng/dL", 12.87, "pmol/L"),
    ("vitamin B12", "2132-9", "14685-2", 1, "pg/mL", 0.7378, "pmol/L"),
]


@pytest.mark.parametrize(("name", "mass_code", "moles_code", "value", "src", "expected", "dst"), GOLDEN,
                         ids=[g[0] for g in GOLDEN])
def test_published_factors_convert_both_ways_with_either_code(name, mass_code, moles_code, value, src, expected, dst):
    for code in (mass_code, moles_code):
        assert analyte_of(code) is not None, f"{name}: {code} is not indexed"
        assert units.convert_value(value, src, dst, loinc_code=code) == pytest.approx(expected, rel=2e-3)
        assert units.convert_value(expected, dst, src, loinc_code=code) == pytest.approx(value, rel=2e-3)


def test_every_indexed_concentration_and_rate_converts_both_ways():
    """#382 "done when": every code of an analyte that converts converts, by
    its property's own units; 20 of 2,564 pairs did before."""
    for code, row in ((c, analyte_of(c)) for c in units.MOLAR_MASS):
        assert row.status in ("convert", "convention")
        for mass, moles in (("mg/dL", "mmol/L"), ("mg/(24.h)", "mmol/(24.h)")):
            there = units.convert_value(1.0, mass, moles, loinc_code=code)
            assert there == pytest.approx(10 / row.grams_per_mol if mass == "mg/dL" else 1 / row.grams_per_mol)
            assert units.convert_value(there, moles, mass, loinc_code=code) == pytest.approx(1.0)


def test_a_24_hour_urine_rate_converts_and_folds_to_moles():
    # 2162-6 is creatinine in 24-hour urine: 1,500 mg/(24.h) is 13.26 mmol/(24.h).
    assert units.convert_value(1500, "mg/(24.h)", "mmol/(24.h)", loinc_code="2162-6") == pytest.approx(13.26, rel=1e-3)
    assert units.canonical_unit("mg/(24.h)", loinc_code="2162-6") == "mol/s"
    assert units.canonical_unit("mmol/(24.h)", loinc_code="2162-6") == "mol/s"


def test_a_content_is_not_bridged():
    # ug/g folds to dimensionless before the analyte's mass can be told from
    # the specimen's, so a hair or tissue content stays where it is.
    code = next(c for c in units.MOLAR_MASS if analyte_of(c).head == "zinc")
    assert units.convert_value(1, "ug/g", "nmol/g", loinc_code=code) is None


@pytest.mark.parametrize(("code", "why"), [("10835-7", "apo(a) isoform"), ("9426-8", "drug class")])
def test_a_refused_analyte_says_why(code, why):
    from mirobody.standardize.terminology import convert_unit

    assert units.molar_refusal(code) and why in units.molar_refusal(code)
    assert units.convert_value(30, "mg/dL", "nmol/L", loinc_code=code) is None
    answer = convert_unit(30, "mg/dL", "nmol/L", code)
    assert answer["converted"] is None
    assert why in answer["reason"] and "does not carry" not in answer["reason"]


def test_an_analyte_the_table_lacks_is_named_as_such():
    from mirobody.standardize.terminology import convert_unit

    # 2324-2 is GGT in serum: an enzyme, never in a mass/moles analyte table.
    answer = convert_unit(30, "mg/dL", "mmol/L", "2324-2")
    assert answer["converted"] is None and "does not carry one yet" in answer["reason"]
