"""UCUM unit conversion, so one indicator can be one series in one unit.

Three tiers, degrading in order:

    T1  same dimension    :func:`scale` parses UCUM prefix × base unit into a
                          (dimension signature, factor). Zero domain knowledge:
                          cm↔m, kg↔[lb_av], mg/dL↔g/L, U/L↔ukat/L,
                          mg/(24.h)↔g/d, 10*9/L↔/uL, kcal↔kJ, mm[Hg]↔kPa
                          all live here.
    T2  mass ↔ substance  Off by a molar mass. :data:`MOLAR_MASS` is keyed by
                          LOINC code (see the three conventions in its comment).
                          Not in the table ⇒ no conversion, degrade to T3.
    T3  genuinely not     `%` (a fraction) vs `10*9/L` (an absolute count) needs
                          that draw's own WBC total: a DERIVED calculation, not
                          a unit conversion. Callers keep those as two series.

**Do not use** :func:`~.families.unit_family` **to decide convertibility.** It
is a LOINC PROPERTY classifier, not a dimension table, and it is wrong in both
directions for this purpose: measured, not supposed:

    kg/m2 (BMI)  -> MCnc      mg/dL -> MCnc      same family, NOT convertible
    pg (MCH)     -> EntMass   ng    -> Mass      different families, convertible

"Same family ⇒ convertible" therefore turns a BMI of 24 into a mass
concentration, and refuses a picogram its nanograms. A dimension signature
rejects the first and accepts the second by construction.

An arbitrary unit (UCUM §24: `[IU]`, `[arb'U]`, `[beth'U]`) is commensurable
with nothing but itself, so each is a dimension of its own: `m[IU]/L`
converts to `u[IU]/mL`, and `[IU]/L` converts to neither `U/L` nor `kat/L`.
An international unit is defined per substance by a reference preparation,
and no factor takes one to an enzyme's µmol/min. An annotation (`{ratio}`,
`{#}`, the `{creat}` of `mg/g{creat}`) is the unit 1 and adds nothing to a
dimension.

`None` from :func:`scale` is **not an error**, it means "atomic unit": equal
only to a unit spelled exactly the same way. `个/HP` and `meq/L` take that
path, and so does `%`, with one exception: it converts to `L/L`, the other
spelling of a fraction of a whole (:data:`_PERCENT`). Better to decline than
to guess.

Temperature is the one scale with an offset, so no factor converts it:
:func:`convert_value` and :func:`convertible` cross between `Cel`, `[degF]`
and `K`, while :func:`scale`, :func:`conversion_factor` and
:func:`canonicalize` keep each of them atomic.

Original values are never rewritten. Provenance, right-to-be-forgotten and FHIR
fidelity all depend on the reading as recorded; conversion is for the caller
that is about to compare or chart, and it hands back a number rather than
editing one.

The tier split and the conventions below come from a design worked out and
validated against real unit-conversion cases, not invented for this module.

**Not to be confused with** :func:`mirobody.standardize.canonical_units.convert_to_standard`.
That one takes a ``StandardIndicator`` and converts to the unit that indicator
declares, one target per indicator, and it builds on this module: it normalizes
both spellings and converts with :func:`convert_value`, rather than carrying
its own numbers, which it used to and they had drifted.

This module takes two arbitrary UCUM strings and asks whether they are
interconvertible at all, with no target in mind. Use that one to canonicalize a
device sample; use this one to compare two readings.

Both stay where they are. This one is the LIBRARY layer, named in four
import-linter contracts, because `pip install mirobody` with nothing but numpy
has to resolve a name and pick a code by unit. `mirobody.standardize` is not that
layer: `standardize.aggregate.service` reaches aiohttp and a database.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping
from functools import lru_cache
from importlib import resources
from typing import NamedTuple

from .essence import symbols, without_annotations
from .families import UCUM_FAMILY

__all__ = [
    "DimScale",
    "scale",
    "canonical_unit",
    "canonicalize",
    "CanonicalQuantity",
    "convertible",
    "conversion_factor",
    "convert_value",
    "partition_units",
    "pick_display_unit",
    "MOLAR_MASS",
    "Analyte",
    "analyte_of",
    "molar_refusal",
]

#: SI prefix → power of ten. `da` must be tried before `d`; `_atom` sorts by
#: length descending to guarantee longest-match.
_PREFIX: dict[str, float] = {
    "y": 1e-24, "z": 1e-21, "a": 1e-18, "f": 1e-15, "p": 1e-12, "n": 1e-9,
    "u": 1e-6, "m": 1e-3, "c": 1e-2, "d": 1e-1, "da": 1e1, "h": 1e2,
    "k": 1e3, "M": 1e6, "G": 1e9, "T": 1e12,
}

#: Base unit → (dimension tag, relative factor). The tags are private notation
#: whose only job is deciding whether two units can convert:
#:   M mass · V volume · N amount of substance · L length · T time
#:   A catalytic activity · E energy · P pressure
#: A count (`10*9`, a bare integer) and an annotation carry no tag: their
#: factor folds into the scalar and stays OUT of the signature, otherwise
#: `10*9/L` and `/L` would read as different dimensions.
_BASE: dict[str, tuple[str, float]] = {
    "g": ("M", 1.0),
    "L": ("V", 1.0),
    "l": ("V", 1.0),
    "mol": ("N", 1.0),
    # `eq` (equivalents) is deliberately ABSENT: mEq↔mmol differs by valence
    # (1 mmol Ca2+ = 2 mEq), so a 1:1 conversion is silently off by a factor of
    # two. `meq/L` therefore parses as None: equal only to itself.
    "m": ("L", 1.0),
    "s": ("T", 1.0),
    "min": ("T", 60.0),
    "h": ("T", 3600.0),
    "d": ("T", 86400.0),
    "U": ("A", 1.0),
    "kat": ("A", 60_000_000.0),  # UCUM defines kat as mol/s and U as umol/min.
    "[lb_av]": ("M", 453.59237),
    "[oz_av]": ("M", 28.349523125),
    "[in_i]": ("L", 0.0254),
    "[ft_i]": ("L", 0.3048),
    # The US survey foot, exactly 1200/3937 m, is what `ft` and `in`
    # normalize to; it is 2 ppm longer than the international foot.
    "[ft_us]": ("L", 1200 / 3937),
    "[in_us]": ("L", 100 / 3937),
    # US customary volumes in litres, exact: the gallon is 231 cubic inches.
    "[gal_us]": ("V", 3.785411784),
    "[qt_us]": ("V", 0.946352946),
    "[pt_us]": ("V", 0.473176473),
    "[cup_us]": ("V", 0.2365882365),
    "[foz_us]": ("V", 0.0295735295625),
    "[tbs_us]": ("V", 0.01478676478125),
    "[tsp_us]": ("V", 0.00492892159375),
    # Energy in joules and pressure in pascals, as UCUM defines them: `cal` is
    # the thermochemical calorie, `[psi]` a pound-force per square inch. The
    # prefixed forms (`kcal`, `kPa`, `mm[Hg]`, `cm[H2O]`, `mbar`) compose.
    "J": ("E", 1.0),
    "cal": ("E", 4.184),
    "Pa": ("P", 1.0),
    "bar": ("P", 100000.0),
    "m[Hg]": ("P", 133322.0),
    "m[H2O]": ("P", 9806.65),
    "[psi]": ("P", 6894.757293168361),
}

#: UCUM's arbitrary units (§24), each a dimension of its own, tagged by its
#: own symbol: a unit defined by a reference preparation or a procedure is
#: commensurable with itself and nothing else. `[IU]` shared `U`'s tag until
#: #390, so 5 [IU]/L of FSH converted 1:1 to U/L and, once katal read as `U`
#: (#384), to 0.083 ukat/L, a catalytic activity FSH does not have.
_ARBITRARY: tuple[str, ...] = ("[IU]", "[arb'U]", "[beth'U]", "[GPL'U]", "[MPL'U]", "[APL'U]")
_BASE.update({unit: (unit, 1.0) for unit in _ARBITRARY})

#: A fraction in percent: `L/L` is 100 %. In `_BASE`, `%` would join the
#: dimensionless class `scale` builds, which holds `mmol/mol` (HbA1c 6.5 %
#: NGSP is 48 mmol/mol IFCC, not 65), counts, `mg/kg` and `h/d`. A percent is
#: a hundredth of whichever whole its analyte names, so it converts only to
#: the other spelling reports print it in: hematocrit is `45 %` or `0.45 L/L`.
#: Both fold to `%`, the pair every stored percent already carries: `recode`
#: skips a row whose coding is unchanged, so a new pair for `%` would never
#: reach the readings already stored.
_PERCENT: dict[str, float] = {"%": 1.0, "L/L": 100.0}

#: Temperature scales, as (to Celsius, from Celsius). Kept out of `_BASE`: a
#: scale with an offset has no conversion factor, so only `convert_value`,
#: which has the number, crosses between them.
_TEMPERATURE: dict[str, tuple[Callable[[float], float], Callable[[float], float]]] = {
    "Cel": (lambda v: v, lambda c: c),
    "K": (lambda v: v - 273.15, lambda c: c + 273.15),
    "[degF]": (lambda v: (v - 32) * 5 / 9, lambda c: c * 9 / 5 + 32),
}

#: (dimension signature, factor to that dimension's own base). Equal signatures
#: convert directly (T1).
DimScale = tuple[tuple[tuple[str, int], ...], float]


def _atom(token: str) -> tuple[str, float] | None:
    """One UCUM atom → (dimension tag, factor); None when unrecognized."""
    if token in _BASE:
        return _BASE[token]
    # Longest prefix first: `da` before `d`, and `m` (milli) must not eat
    # `min` / `mol`: both already matched in _BASE above.
    for prefix in sorted(_PREFIX, key=len, reverse=True):
        if token.startswith(prefix):
            rest = token[len(prefix):]
            if rest in _BASE:
                dim, factor = _BASE[rest]
                return (dim, factor * _PREFIX[prefix])
    return None


def _known(ucum: str) -> bool:
    """Whether :func:`scale` may read `ucum`: a unit the family table knows,
    with or without annotations of its own. `mg/g{creat}` is `mg/g` to that
    table, and a unit that is all annotation (`{ratio}`) is the unit 1."""
    if ucum in UCUM_FAMILY:
        return True
    bare = without_annotations(ucum)
    return bare != ucum and bare not in _PERCENT and (not bare or bare in UCUM_FAMILY)


def scale(ucum: str | None) -> DimScale | None:
    """UCUM string → (dimension signature, factor), or None when unparseable.

    Only units :data:`~.families.UCUM_FAMILY` already knows are parsed, so noise
    like `mgL` cannot be composed into a plausible-looking factor. That is the
    same guard :func:`~.normalize.normalize_unit` applies. A percent and
    `L/L` are None too: they convert to each other only (:data:`_PERCENT`).

    The expression is read as UCUM writes it (:func:`~.essence.symbols`):
    left to right, so `mL/min/kg` divides by both; a parenthesised term is one
    divisor, so `mg/(24.h)` is a mass per 86400 s (it read as nothing while
    the denominator was split at its `.`); an annotation is the unit 1.
    """
    if not ucum or ucum in _PERCENT or not _known(ucum):
        return None
    try:
        parts = symbols(ucum)
    except ValueError:
        return None
    dims: dict[str, int] = defaultdict(int)
    factor = 1.0
    for symbol, exponent in parts:
        if symbol.isdigit():                 # `24` in `(24.h)`, and the unit `1`
            factor *= float(symbol) ** exponent
            continue
        if symbol == "10*":                  # count scales: 10*9, 10*12, 10*3
            factor *= 10.0 ** exponent
            continue
        atom = _atom(symbol)
        if atom is None:
            return None
        dim, atom_factor = atom
        dims[dim] += exponent
        factor *= atom_factor ** exponent
    signature = tuple(sorted((d, e) for d, e in dims.items() if e))
    return (signature, factor)


class Analyte(NamedTuple):
    """One row of `res/molar/analytes.tsv`, with a `=<head>` row resolved to
    the molecule it names."""

    head: str
    status: str            # convert | convention | refuse
    grams_per_mol: float | None
    formula: str
    si: str                # substance | mass
    note: str
    molecule: str = ""     # the head a `=<head>` row folds to; its own head otherwise


_RES = resources.files("mirobody").joinpath("res", "molar")


def _table(name: str) -> list[list[str]]:
    lines = _RES.joinpath(name).read_text(encoding="utf-8").splitlines()
    rows = [line.split("\t") for line in lines if line.strip() and not line.startswith("#")]
    return rows[1:]                                          # the header row


@lru_cache(maxsize=1)
def analyte_rows() -> dict[str, Analyte]:
    """Analyte head -> its row. A row whose status is `=<head>` takes that
    head's mass, basis, status and reporting practice, and keeps its own note
    when it has one."""
    raw = {cells[0]: (cells + [""] * 6)[:6] for cells in _table("analytes.tsv")}
    out: dict[str, Analyte] = {}
    for head, (_, status, grams, formula, si, note) in raw.items():
        molecule = head
        if status.startswith("="):
            molecule = status[1:]
            _, status, grams, formula, si, own = raw[molecule]
            note = note or own
        out[head] = Analyte(head, status, float(grams) if grams else None, formula, si, note, molecule)
    return out


@lru_cache(maxsize=1)
def _code_heads() -> dict[str, str]:
    return {code: head for code, head, *_ in _table("codes.tsv")}


def analyte_of(loinc_code: str) -> Analyte | None:
    """The analyte a LOINC code measures, when the molar table knows it; None
    for a code it does not index (a count, a ratio, an analyte not yet
    tabled)."""
    head = _code_heads().get(loinc_code or "")
    return None if head is None else analyte_rows()[head]


class _MolarMasses(Mapping[str, tuple[float, str, str]]):
    """LOINC code -> (g_per_mol, basis, note), for every code whose analyte
    converts. Built from `res/molar/` on first use.

    Keyed by code because callers hold a code, but the chemistry belongs to
    the analyte: one row in the analyte table serves every specimen, method
    and challenge code of it (#382; the table this replaced listed 42 codes,
    and 20 of LOINC's 2,564 mass/moles code pairs converted). Three things
    the table encodes that are got wrong otherwise: triglyceride converts
    through a conventional mass (triolein, 885.40), not a computed one; urea
    nitrogen is reported as its two nitrogen atoms and urea as the whole
    molecule, 2.14 apart, so they are two analytes and never share; and a
    conversion crosses mass and substance of ONE analyte only, never
    analytes, which is concept mapping."""

    @staticmethod
    @lru_cache(maxsize=1)
    def _built() -> dict[str, tuple[float, str, str]]:
        rows = analyte_rows()
        return {
            code: (row.grams_per_mol, row.formula, row.note)
            for code, head in _code_heads().items()
            if (row := rows[head]).grams_per_mol is not None and row.status in ("convert", "convention")
        }

    def __getitem__(self, code: str) -> tuple[float, str, str]:
        return self._built()[code]

    def __iter__(self) -> Iterator[str]:
        return iter(self._built())

    def __len__(self) -> int:
        return len(self._built())


MOLAR_MASS: Mapping[str, tuple[float, str, str]] = _MolarMasses()


def molar_refusal(loinc_code: str) -> str | None:
    """Why a code's analyte never crosses mass and substance (a drug class, a
    polyclonal immunoglobulin, Lp(a)), or None when it is not refused."""
    row = analyte_of(loinc_code)
    return row.note if row is not None and row.status == "refuse" else None


Signature = tuple[tuple[str, int], ...]


def _as_substance(signature: Signature) -> Signature | None:
    """The signature with its mass (`M`, exponent 1) replaced by an amount of
    substance (`N`): `mg/dL` -> `mol/L`, `mg/(24.h)` -> `mol/s`. None when the
    signature carries no single mass to replace, or already has a substance.

    A mass that appears only once is the analyte's own, so one molar mass
    converts it: a concentration and a 24-hour urine rate both qualify. A
    content (`ug/g`) does not: its masses cancel to dimensionless before the
    analyte's can be told from the specimen's."""
    dims = dict(signature)
    if dims.get("M") != 1 or "N" in dims:
        return None
    del dims["M"]
    dims["N"] = 1
    return tuple(sorted(dims.items()))


def conversion_factor(from_unit: str, to_unit: str, *, loinc_code: str = "") -> float | None:
    """`value_in_to_unit = value_in_from_unit * factor`; None when no factor
    converts them.

    T1 compares factors within one dimension; T2 crosses M/V ↔ N/V when
    `loinc_code` has a molar mass. A percent converts to `L/L` and to
    nothing else (:data:`_PERCENT`). Two temperature scales have no factor
    either (an offset is not one); :func:`convert_value` converts them.
    """
    if from_unit == to_unit:
        return 1.0
    if from_unit in _PERCENT or to_unit in _PERCENT:
        if from_unit in _PERCENT and to_unit in _PERCENT:
            return _PERCENT[from_unit] / _PERCENT[to_unit]
        return None
    src, dst = scale(from_unit), scale(to_unit)
    if src is None or dst is None:
        return None
    (src_sig, src_factor), (dst_sig, dst_factor) = src, dst
    if src_sig == dst_sig:                                   # T1
        return src_factor / dst_factor
    molar = MOLAR_MASS.get(loinc_code or "")
    if molar is None:                                        # no bridge: T3
        return None
    grams_per_mol = molar[0]
    # Base units are grams and moles: grams → moles divides by g/mol.
    if _as_substance(src_sig) == dst_sig:
        return (src_factor / grams_per_mol) / dst_factor
    if _as_substance(dst_sig) == src_sig:
        return (src_factor * grams_per_mol) / dst_factor
    return None


def needs_molar_mass(from_unit: str, to_unit: str) -> bool:
    """Whether the two units are mass and substance concentration (`mg/dL`
    and `mmol/L`): convertible by an analyte's molar mass, and only by it.

    Lets a refusal say which input was missing. Asked to convert 212 mg/dL to
    mmol/L without a code, `convert_unit` used to answer "not interconvertible,
    report the readings separately", and a small model told the person three
    times that their two cholesterol results could not be compared (#271).
    """
    src, dst = scale(from_unit), scale(to_unit)
    if src is None or dst is None:
        return False
    return _as_substance(src[0]) == dst[0] or _as_substance(dst[0]) == src[0]


def convertible(from_unit: str, to_unit: str, *, loinc_code: str = "") -> bool:
    """Whether :func:`convert_value` converts between the two units: T1, T2, or
    two temperature scales."""
    if from_unit in _TEMPERATURE and to_unit in _TEMPERATURE:
        return True
    return conversion_factor(from_unit, to_unit, loinc_code=loinc_code) is not None


def convert_value(value: float, from_unit: str, to_unit: str, *, loinc_code: str = "") -> float | None:
    """Convert one number; None when not convertible.

    **Nothing is rounded.** Full precision is kept; format at the output layer,
    where the display unit's usual precision is known. A None must not be
    treated as zero, it means these readings belong to separate series.
    """
    if from_unit != to_unit and from_unit in _TEMPERATURE and to_unit in _TEMPERATURE:
        to_celsius, from_celsius = _TEMPERATURE[from_unit][0], _TEMPERATURE[to_unit][1]
        return from_celsius(to_celsius(value))
    factor = conversion_factor(from_unit, to_unit, loinc_code=loinc_code)
    return None if factor is None else value * factor


#: Dimension tag → the base unit :func:`scale`'s factor actually lands in. The
#: table is not a preference: `scale` normalizes every parseable unit to exactly
#: this composition, so rendering a signature with these symbols names the unit
#: whose value is `raw * factor`.
_CANONICAL_BASE: dict[str, str] = {
    "M": "g", "V": "L", "N": "mol", "L": "m", "T": "s", "A": "U", "E": "J", "P": "Pa",
    **{unit: unit for unit in _ARBITRARY},
}


class CanonicalQuantity(NamedTuple):
    """A value folded to base units, and the unit it landed in.

    A tuple so it unpacks, named so a stored pair cannot be transposed:
    ``(0.0056, "mol/L")``, never ``("mol/L", 0.0056)``.
    """

    value: float
    unit: str


def _render(signature: tuple[tuple[str, int], ...]) -> str:
    """Dimension signature → its UCUM spelling (`g/L`, `mol/L`, `/s`, `g/m2`,
    `L/g/s`). Each divisor gets its own solidus: UCUM reads left to right, so
    `L/g.s` would be litres per gram TIMES seconds."""
    def part(dim: str, exponent: int) -> str:
        symbol = _CANONICAL_BASE[dim]
        return symbol if exponent == 1 else f"{symbol}{exponent}"

    numerator = ".".join(part(d, e) for d, e in signature if e > 0)
    divisors = "".join("/" + part(d, -e) for d, e in signature if e < 0)
    return f"{numerator}{divisors}" or "1"


def _canonical(ucum: str | None, loinc_code: str) -> tuple[str, float] | None:
    """(base unit, factor to it) after the molar bridge is applied; None if unparseable."""
    if ucum in _PERCENT:
        return ("%", _PERCENT[ucum])
    parsed = scale(ucum)
    if parsed is None:
        return None
    signature, factor = parsed
    substance = _as_substance(signature)
    if substance is not None:
        molar = MOLAR_MASS.get(loinc_code or "")
        if molar is not None:
            return (_render(substance), factor / molar[0])
    return (_render(signature), factor)


def canonical_unit(ucum: str | None, *, loinc_code: str = "") -> str | None:
    """The base unit `ucum` folds to, or None when it does not fold at all.

    `mg/dL` and `g/L` both answer `g/L`; with a `loinc_code` that
    :data:`MOLAR_MASS` bridges, both answer `mol/L` instead. `%` and `L/L`
    answer `%`. None means atomic (`meq/L`, a temperature): see :func:`scale`.
    """
    got = _canonical(ucum, loinc_code)
    return None if got is None else got[0]


def canonicalize(value: float, unit: str | None, *, loinc_code: str = "") -> CanonicalQuantity:
    """A reading folded to base units: the COMPARISON KEY, not a replacement.

    Store it in a second column beside the value as recorded, and two readings
    are comparable when their canonical PAIRS agree: a `SELECT ... GROUP BY`
    rather than a conversion pass per query. The original is never touched;
    provenance and FHIR fidelity depend on the reading as written down, and
    :func:`convert_value` remains the way to answer "in THIS unit, what is it".

    The unit comes back with the number because the canonical basis is not a
    property of the input alone. Without a code, `mg/dL` folds to `g/L`; with
    `2345-7` it folds to `mol/L`, where the mmol/L half of the world's glucose
    readings already is. That is the whole point (a Chinese report's 5.6 mmol/L
    and a US report's 100 mg/dL are one series only across the molar bridge) 
    but it means a bare canonical number is ambiguous. Comparing the pairs is
    not, and the two bases stay distinguishable rather than silently mixing.

        canonicalize(100, "mg/dL", loinc_code="2345-7")   # ≈ (0.005551, 'mol/L')
        canonicalize(5.6, "mmol/L", loinc_code="2345-7")  #   (0.0056,   'mol/L')

    An unparseable unit is returned unchanged rather than raising: a reading
    whose unit this module cannot fold is still a reading, and `meq/L` or
    `Cel` is already its own canonical form: equal only to itself, which is
    exactly what an unchanged pair means to a caller comparing pairs. `%` is
    its own canonical form too, and `L/L` folds into it: `0.45 L/L` is
    `(45.0, '%')`.
    """
    got = _canonical(unit, loinc_code)
    if got is None:
        return CanonicalQuantity(value, unit or "")
    base, factor = got
    return CanonicalQuantity(value * factor, base)


def partition_units(units: Iterable[str], *, loinc_code: str = "") -> list[list[str]]:
    """Split a set of units into mutually-convertible classes.

    Membership propagates (a↔b and b↔c ⇒ one class), so `mg/dL` and `umol/L`
    join `mmol/L` and `mg/L` in one class when a molar-mass bridge exists. Input
    order is preserved inside each class.
    """
    classes: list[list[str]] = []
    for unit in units:
        if not unit:
            continue
        for members in classes:
            if convertible(members[0], unit, loinc_code=loinc_code):
                members.append(unit)
                break
        else:
            classes.append([unit])
    return classes


def pick_display_unit(stats: Iterable[tuple[str, int, object]]) -> str:
    """Display unit = the most frequent one; ties go to the latest measurement.

    One indicator must render as one series in one unit, so the caller
    converts every reading in a convertible class to the unit this picks.
    `stats` rows are ``(unit, reading_count, latest_measured_at)`` triples;
    the timestamp may be None (sorts oldest).
    """
    best: tuple[str, int, object] | None = None
    for unit, count, latest in stats:
        if not unit:
            continue
        if best is None:
            best = (unit, count, latest)
            continue
        if count > best[1]:
            best = (unit, count, latest)
        elif count == best[1]:
            # Same frequency: prefer the most recent measurement; None is oldest.
            if latest is not None and (best[2] is None or latest > best[2]):
                best = (unit, count, latest)
    return best[0] if best else ""
