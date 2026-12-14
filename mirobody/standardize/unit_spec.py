"""Which unit a coded series is read in, and which unit its reader sees (#390).

Both answers come from the shipped vocabulary and this module, never from a
person's readings. The rule they replace for coded series,
`units.pick_display_unit`, took the unit a person's reports printed most
often: two glucose readings in mg/dL and two in mmol/L tie, the newest wins,
and one more reading turned a whole history, its chart axis and the model's
next answer into the other unit. Two people saw one indicator in two units.

**The reference unit** of a series: of the codes it holds (`code.series_of`:
mass and moles twins and every method together), the one LOINC ranks as most
commonly ordered (`COMMON_TEST_RANK`, `res/loinc/common_test_rank.tsv`;
unranked codes after every ranked one, lowest number first), and the first
unit its `EXAMPLE_UCUM_UNITS` lists (`code.loinc_units`, with that function's
repairs). A member that lists no unit this package reads is passed over for
the next. Glucose (2345-7) is mg/dL, hemoglobin (718-7) g/dL, body weight
(29463-7) [lb_av]. It changes with the vocabulary or this module, never with
the data. Storage does not change: a reading keeps its printed value and its
base-unit comparison pair, and the read side converts.

**The display unit** is the reference unit as a reader of a language reads it.
LOINC's examples are mostly US practice, so the table is keyed by the
reference unit, not by indicator:

    reference  the reference unit itself: MCP, and anything that computes
    us         English (the default): the reference unit
    metric     a language whose labs print mass units but whose readers weigh
               themselves in kg (ja, zh-TW): US customary units in metric
    si         Simplified Chinese, Russian, and the English of SI regions:
               metric, then g/dL as g/L, a cell count per litre, and a mass
               concentration in the moles code's unit when SI practice
               reports its analyte by substance (the `si` column of
               `res/molar/analytes.tsv`: glucose mmol/L, creatinine umol/L),
               else per litre (IgG 1,200 mg/dL is 12 g/L, not 12,000 mg/L)

ECG intervals are `s` in LOINC and `ms` on every ECG report, so every profile
but `reference` shows them in ms.
"""

from __future__ import annotations

import re
from functools import lru_cache
from importlib import resources
from typing import NamedTuple

from mirobody.kernel import units
from .code import axes_for, loinc_units, series_of

PROFILE_REFERENCE = "reference"
PROFILE_US = "us"
PROFILE_METRIC = "metric"
PROFILE_SI = "si"
PROFILES = (PROFILE_REFERENCE, PROFILE_US, PROFILE_METRIC, PROFILE_SI)


class UnitChoice(NamedTuple):
    """A unit, and the member code a value in it is named by, with that code's
    LOINC long common name: 5.6 mmol/L of glucose is a [Moles/volume] value,
    14749-6, not the mass code 2345-7 the series' reference unit came from."""

    unit: str
    code: str
    display: str = ""


#: US customary units as a metric reader reads them. Inches are a body
#: height (8302-2) and feet a distance walked (103208-5, 112427-0), so they
#: land in cm and m. Only units `units` reads can be a reference unit at all.
_METRIC = {
    "[lb_av]": "kg",
    "[oz_av]": "g",
    "[in_us]": "cm",
    "[in_i]": "cm",
    "[ft_i]": "m",
    "[ft_us]": "m",
    "[foz_us]": "mL",
    "[degF]": "Cel",
}

#: Reference units an SI report prints another way, the value's dimension kept.
_SI = {
    "g/dL": "g/L",
    "10*3/uL": "10*9/L",
    "10*6/uL": "10*12/L",
}

#: Proteins SI practice reports in g/L: 1,200 mg/dL of IgG is 12 g/L on a
#: Chinese or Russian report, never 12,000 mg/L. Keyed by LOINC COMPONENT as
#: `axes_for` spells it. Any other mass per decilitre is shown per litre with
#: its own prefix (mg/dL as mg/L).
_GRAMS_PER_LITRE = frozenset({
    "alpha 1 antitrypsin",
    "apolipoprotein a-i",
    "apolipoprotein b",
    "ceruloplasmin",
    "complement c3",
    "complement c4",
    "fibrinogen",
    "haptoglobin",
    "iga",
    "igg",
    "igg subclass 1",
    "igg subclass 2",
    "igg subclass 3",
    "igg subclass 4",
    "igm",
    "immunoglobulin light chains.kappa",
    "immunoglobulin light chains.lambda",
    "protein",
    "transferrin",
})

#: The moles unit a molecule is shown in where a moles code's own example is
#: not the one SI reports print: LOINC lists non-HDL cholesterol (70204-0) in
#: nmol/L and bilirubin in body fluid (29767-1) in mmol/L. Keyed by the
#: analyte table's molecule, so every fraction of it follows.
_SUBSTANCE_UNITS = {
    "cholesterol": "mmol/L",
    "bilirubin": "umol/L",
}

#: Request languages whose readers see SI units, lowercased. A bare `zh` is
#: Simplified Chinese, as `names.is_chinese` reads it; `zh-TW` and `zh-Hant`
#: are not (Taiwanese labs print glucose in mg/dL).
_SI_LANGUAGES = frozenset({
    "zh", "zh-cn", "zh-sg", "zh-my", "zh-hk", "zh-mo",
    "en-gb", "en-au", "en-nz", "en-ie", "en-za", "en-ca", "en-in", "en-sg",
})
_SI_PRIMARY = frozenset({"ru", "uk", "be", "kk"})


def unit_profile(language: str) -> str:
    """The display profile of a request language (`zh-CN`, `en`, `ja-JP`, an
    Accept-Language entry). English and an empty language read the reference
    unit as US practice prints it."""
    lang = (language or "").strip().lower().replace("_", "-")
    primary = lang.split("-", 1)[0]
    if lang in _SI_LANGUAGES or primary in _SI_PRIMARY or (primary == "zh" and "hans" in lang):
        return PROFILE_SI
    if primary in ("", "en"):
        return PROFILE_US
    return PROFILE_METRIC


@lru_cache(maxsize=1)
def _ranks() -> dict[str, int]:
    text = resources.files("mirobody").joinpath("res", "loinc", "common_test_rank.tsv").read_text(encoding="utf-8")
    out: dict[str, int] = {}
    for line in text.splitlines()[1:]:
        code, _, rank = line.partition("\t")
        if rank.isdigit() and not code.startswith("#"):
            out[code] = int(rank)
    return out


def _order(code: str) -> tuple:
    rank = _ranks().get(code)
    if rank:
        return (0, rank, ())
    return (1, 0, tuple(int(part) if part.isdigit() else 0 for part in code.split("-")))


_MEMBERS: dict[str, tuple[str, ...]] = {}


def series_members(code: str) -> tuple[str, ...]:
    """The codes of `code`'s series, best-ranked first; empty for a code the
    shipped bundle lacks."""
    series = series_of(code)
    if not series:
        return ()
    found = _MEMBERS.get(series)
    if found is None:
        from mirobody.kernel.resolver import get_resolver

        siblings = get_resolver().component_codes(code)
        found = _MEMBERS[series] = tuple(sorted((c for c in siblings if series_of(c) == series), key=_order))
    return found


def _readable(unit: str) -> bool:
    """Whether `units` converts anything to `unit`: it parses, or it is a
    percent or a temperature, which convert only among their own kind.
    `convertible(unit, unit)` is no test, it is True for any string."""
    return units.scale(unit) is not None or units.convertible(unit, "%") or units.convertible(unit, "Cel")


def _choice(unit: str, code: str) -> UnitChoice:
    found = axes_for(code)
    return UnitChoice(unit, code, found[1] if found else "")


@lru_cache(maxsize=8192)
def reference_unit(code: str) -> UnitChoice | None:
    """The reference unit of `code`'s series and the member it came from, or
    None when no member lists a unit this package reads."""
    for member in series_members(code):
        declared = [u for u in loinc_units(member) if _readable(u)]
        if declared:
            return _choice(declared[0], member)
    return None


def _axes(code: str):
    found = axes_for(code)
    return found[0] if found else None


def _substance(code: str, ref: UnitChoice) -> UnitChoice | None:
    """The moles unit SI practice shows a mass reference in, when its analyte
    is reported by substance and converts: the best-ranked moles member's own
    first example unit, or its molecule's entry in `_SUBSTANCE_UNITS`. None
    when the series has no moles member to name such a value by."""
    analyte = units.analyte_of(ref.code)
    if analyte is None or analyte.si != "substance" or ref.code not in units.MOLAR_MASS:
        return None
    override = _SUBSTANCE_UNITS.get(analyte.molecule)
    for member in series_members(code):
        axes = _axes(member)
        if axes is None or not axes.property.startswith("S"):
            continue
        for unit in (override,) if override else [u for u in loinc_units(member) if _readable(u)][:1]:
            if units.convert_value(1.0, ref.unit, unit, loinc_code=ref.code) is not None:
                return _choice(unit, member)
    return None


_PER_DECILITRE = re.compile(r"^([a-z]?g)/dL$")


def _per_litre(ref: UnitChoice) -> UnitChoice | None:
    found = _PER_DECILITRE.match(ref.unit)
    if found is None:
        return None
    axes = _axes(ref.code)
    if found.group(1) == "mg" and axes is not None and axes.component in _GRAMS_PER_LITRE:
        return _choice("g/L", ref.code)
    return _choice(f"{found.group(1)}/L", ref.code)


@lru_cache(maxsize=16384)
def display_unit(code: str, profile: str) -> UnitChoice | None:
    """The unit a reader of `profile` (`unit_profile`) sees `code`'s series in,
    and the member code that names a value in it. None when the series has
    no reference unit."""
    ref = reference_unit(code)
    if ref is None or profile == PROFILE_REFERENCE:
        return ref
    axes = _axes(ref.code)
    if ref.unit == "s" and axes is not None and axes.system == "Heart" and axes.property == "Time":
        return _choice("ms", ref.code)
    if profile == PROFILE_US:
        return ref
    if ref.unit in _METRIC:
        return _choice(_METRIC[ref.unit], ref.code)
    if profile != PROFILE_SI:
        return ref
    if ref.unit in _SI:
        return _choice(_SI[ref.unit], ref.code)
    signature = units.scale(ref.unit)
    dims = dict(signature[0]) if signature else {}
    if dims.get("M") == 1 and "N" not in dims:
        return _substance(code, ref) or _per_litre(ref) or ref
    return ref


#: How a UCUM unit is written for a person, where the generic rule in
#: `unit_label` would not: `Cel` is °C and `[lb_av]` is lb on every report.
_LABELS = {
    "[degF]": "°F",
    "Cel": "°C",
    "cm[H2O]": "cmH2O",
    "{#}": "",
}


def unit_label(ucum: str) -> str:
    """`ucum` as a report prints it, for a series whose person has no reading
    printed in it: `10*9/L` as 10^9/L, `[lb_av]` as lb, `mm[Hg]` as mmHg,
    `m[IU]/L` as mIU/L, an annotation's braces dropped, `mg/(24.h)` as
    mg/24h."""
    if ucum in _LABELS:
        return _LABELS[ucum]
    out = re.sub(r"10\*(-?\d+)", r"10^\1", ucum)
    out = out.replace("[Hg]", "Hg").replace("[IU]", "IU").replace("[iU]", "IU")
    out = re.sub(r"\{([^}]*)\}", r"\1", out)
    out = re.sub(r"\[([a-z]+)_[a-z]+\]", r"\1", out)
    return out.replace("(24.h)", "24h")


__all__ = [
    "PROFILES",
    "PROFILE_METRIC",
    "PROFILE_REFERENCE",
    "PROFILE_SI",
    "PROFILE_US",
    "UnitChoice",
    "display_unit",
    "reference_unit",
    "series_members",
    "unit_label",
    "unit_profile",
]
