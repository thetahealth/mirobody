"""Free-text unit string → canonical UCUM.

Pipeline:

  raw input
    └─ unicode NFKC  (full-width digits, ligatures, superscripts)
       └─ symbol fold (µ/μ → u, × → x, etc.)
          └─ whitespace collapse
             └─ flat alias lookup  → canonical UCUM
                └─ if miss: tokenize-compose via morphemes

We deliberately do **not** lowercase indiscriminately. UCUM is
case-sensitive: ``mg`` is milligram, ``MG`` is megagram, ``m`` is meter
versus ``M`` is mega-. Variants like ``MG/DL`` are handled explicitly in
the ``alias`` layer rather than by blanket case folding.

Data lives in :mod:`.tokens` as two Python dicts keyed by
canonical UCUM. Two layers:

* **morpheme**: atomic tokens that the scanner concatenates into a
  composed UCUM string. ``Millimol pro Liter`` is tokenized as
  ``Millimol`` (→ ``mmol``) + ``pro`` (→ ``/``) + ``Liter`` (→ ``L``)
  and composed back to ``mmol/L``. Composed result is only accepted if
  it lands in :data:`UCUM_FAMILY` (so nonsense like ``mgL`` is rejected).

* **alias**: full-string variants that map directly to a canonical
  without decomposition (``mmHg`` → ``mm[Hg]``, ``mg%`` → ``mg/dL``,
  Russian compound digits like ``10⁹/л`` → ``10*9/L``).

Edit :mod:`.tokens` directly to add units or language variants.
"""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass
from functools import lru_cache

from .essence import without_annotations
from .tokens import ALIASES, MORPHEMES
from .families import UCUM_FAMILY
from .numerals import DIGITS, POWER, exponent, is_factor, plain, scaled

__all__ = ["normalize_unit", "parse_value_unit", "count_unit", "unit_power", "written_out", "ParsedQuantity"]


@dataclass(frozen=True)
class ParsedQuantity:
    """Parsed result of a value+unit free-text string.

    Fields are independently optional:

    * ``"5.6 mmol/L"``  → ``ParsedQuantity("", 5.6, "mmol/L")``
    * ``"<5.6"``         → ``ParsedQuantity("<", 5.6, None)``
    * ``"mmol/L"``       → ``ParsedQuantity("", None, "mmol/L")``
    * ``"90次每分钟"``    → ``ParsedQuantity("", 90.0, "/min")``
    * ``"negative"``     → ``ParsedQuantity("", None, None)``
    """

    comparator: str       # '', '<', '<=', '>', '>=', '~', '≤', '≥', '≈', ...
    value: float | None
    unit: str | None


# Symbol normalization applied AFTER NFKC. NFKC handles most things
# (full-width digits, superscript ², ligatures); these are the leftover
# unicode characters NFKC doesn't fold but UCUM cares about.
_SYMBOL_FOLD: dict[str, str] = {
    "µ":  "u",   # U+00B5 MICRO SIGN
    "μ":  "u",   # U+03BC GREEK SMALL LETTER MU
    "×":  "x",   # multiplication sign
    "·":  ".",   # middle dot: UCUM uses . for multiplication
    "⋅":  ".",   # dot operator
    "°":  "deg",
    " ":  "",    # collapse internal whitespace
    "\t": "",
}
_FOLD_TABLE = str.maketrans(_SYMBOL_FOLD)
_FOLD_KEEP_SPACE_TABLE = str.maketrans(
    {k: v for k, v in _SYMBOL_FOLD.items() if k not in (" ", "\t")}
)


# UCUM annotations ``{xxx}`` carry semantic meaning only, they do not
# change the dimension of the unit. Stripped at lookup-time
# (:func:`.essence.without_annotations`, not in :func:`_clean`) so that
# canonicals like ``mL/min/{1.73_m2}`` (eGFR, where the annotation IS the
# denominator) still match themselves exactly and keep their ArVRat family.
#
# A unit that is nothing but an annotation, in the characters UCUM allows
# inside braces: printable ASCII, no space, no brace (:func:`_resolve_strict`).
_BARE_ANNOTATION = re.compile(r"\{[!-z|~]+\}")


# The exponent of a printed ``10³``. NFKC makes it a plain digit, and ``2.5 10³ IU/mL``
# was then 2.5103 IU/mL. Written with a caret it reads as ``10^3`` does.
_SUPERSCRIPT_POWER = re.compile(r"(?<=10)[⁰¹²³⁴⁵⁶⁷⁸⁹]{1,2}")


def _clean(s: str) -> str:
    """Unicode-normalize and symbol-fold without case changes."""
    # NFKC is the identity on ASCII, and space and tab are the only ASCII
    # keys in _SYMBOL_FOLD, so most lab-report units skip the normalizer.
    # ASCII exponent notation: a report prints the BMI unit as `kg/m**2`, which
    # is the same unit as `kg/m^2`. Two characters, so it cannot live in the
    # per-character fold table.
    if s.isascii():
        return s.strip().replace(" ", "").replace("\t", "").replace("**", "^")
    s = _SUPERSCRIPT_POWER.sub(r"^\g<0>", s)
    return unicodedata.normalize("NFKC", s).strip().translate(_FOLD_TABLE).replace("**", "^")


def _clean_spaced(s: str) -> str:
    """Like :func:`_clean`, preserving spaces and tabs to detect glued digits."""
    if s.isascii():
        return s.strip().replace("**", "^")
    s = _SUPERSCRIPT_POWER.sub(r"^\g<0>", s)
    return unicodedata.normalize("NFKC", s).strip().translate(_FOLD_KEEP_SPACE_TABLE).replace("**", "^")


# Leading value pattern with capture groups. ``.sub("", s)`` strips the
# whole match (used by :func:`normalize_unit` as a fallback); ``.match()``
# exposes the comparator and number separately for :func:`parse_value_unit`.
# Canonical UCUM forms that legitimately start with digits (``10*9/L``,
# ``10*12/L``) hit the alias table before this pattern runs, so they're not
# clobbered. A comma in the number is read by :func:`.numerals.plain`; an
# exponent is already in the number, put there by :func:`written_out`.
_VALUE_PREFIX = re.compile(rf"^([<>=~≤≥≈]*[-+]?)({DIGITS})")

# A power-of-ten COUNT unit (``10*9/L``, ``10^4/uL``, ``10⁴/μL`` once NFKC has
# folded the superscript to a digit) must never reach ``_VALUE_PREFIX``, whose
# job is to strip a leading VALUE. Only the exponents the alias table carries
# (3, 6, 9, 12) were safe; every other one was silently eaten:
#     normalize_unit("10⁴/μL")        -> "/uL"          the exponent, gone
#     parse_value_unit("450 10⁴/μL")  -> value 450104   the two numbers, glued
# Refusing here turns both into an honest ``None``. ``10E4/uL`` is the same
# unit, spelled as in ``10E9/L``: ``450 10E4/uL`` was glued into 45010.
_POWER_OF_TEN_UNIT = re.compile(r"^10\s*(?:[\^*E]\s*)?[0-9]+\s*/")

# A number and the power of ten printed after it (:func:`written_out`). Not
# after a letter: the ``10E3`` of ``x10E3/uL`` is a unit's.
_POWERED = re.compile(rf"(?<![0-9A-Za-z.,])({DIGITS})({POWER})")
# How far past a power its unit is looked for: a document's whole text goes
# through :func:`written_out`, and a unit is short.
_UNIT_AHEAD = 24
# The power a cleaned unit opens with: ``10*9/L``, ``x10^4/uL``, ``E+9/L``, or
# the ``104/uL`` NFKC makes of ``10⁴/μL``.
_OPENING_POWER = re.compile(r"^(?:[xX*]?10[\^*E]\+?|[xX*]?10(?=[1-9][0-9]?/)|E\+?)([0-9]+)")
# The word an ``E4`` runs into: a unit (``1.8E4IU/mL``), or the rest of an
# identifier (``087e2a2e143e.jpg``).
_GLUED_WORD = re.compile(r"[A-Za-z][^\s,;，；]*")
# An ``E`` with an exponent after it is never the unit E (*Einheit*).
_EXPONENT = re.compile(r"^[eE][-+]?[0-9]")

# OCR and keyboard slips in a unit the tables already know, each measured on
# MedRepBench's Chinese lab reports. Tried only after the strict lookup has
# missed, and kept only when the repaired string resolves, so a repair turns
# a miss into a hit and never changes a unit that already parsed:
# `copies/1` repairs to `copies/L`, which parses as nothing, and stays a miss.
_SPELLING_REPAIRS: tuple[tuple[re.Pattern[str], str], ...] = (
    # `mmol/1`, `g/1`, `个/μ1`: a lower-case l read as the digit 1.
    (re.compile(r"(?<=[A-Za-z/])1$"), "L"),
    # `mlU/ml`, `μlU/mL`: a lower-case l typed for the capital I of IU.
    (re.compile(r"^([mu])lU"), r"\1IU"),
    # `x10^3/uL`, `×10^3/μL`, `X10e9/L`, `x1000/uL`: the multiplication sign
    # printed in front of a count unit (`×` is `x` by now).
    (re.compile(r"^[xX](?=10)"), ""),
    # `E+9/L`: the exponent printed without its base, or with it: `10E4/uL`.
    (re.compile(r"^(?:10)?E\+?(?=\d)"), "10^"),
    # `1000/uL` is the count unit 10^3/uL. Not an alias: `parse_value_unit` reads
    # `1000 /uL` as a count of 1000 per microlitre, and goes on doing so.
    (re.compile(r"^1000(?=/u[Ll]$)"), "10^3"),
    # `mg/dl.`, `lbs.`: a full stop behind the unit. Two characters must come
    # before it, so `D.` and `S.` are not read as diopter and second.
    (re.compile(r"(?<=[A-Za-z0-9]{2})\.$"), ""),
    # `beats per minute`, `mL/min per 1.73 m2`, `ng/mL/hour`, `cm/second`.
    (re.compile(r"per"), "/"),
    (re.compile(r"(?<=/)minute$"), "min"),
    (re.compile(r"(?<=/)hour$"), "h"),
    (re.compile(r"(?<=/)second$"), "s"),
    # `mg/g Cr`, `mg/mmolCre`: the ratio names its creatinine denominator.
    (re.compile(r"(?:(?<=/g)|(?<=/mg)|(?<=/mmol))Cre?$"), ""),
)


def _repair_spelling(cleaned: str) -> str | None:
    repaired = cleaned
    for pattern, replacement in _SPELLING_REPAIRS:
        # Repairs add up: `beats per minute` needs two of them.
        repaired, changed = pattern.subn(replacement, repaired, count=1)
        if changed:
            hit = _resolve_strict(repaired)
            if hit is not None:
                return hit
    return None


def _invert_to_token_map(source: dict[str, list[str]]) -> dict[str, str]:
    """Invert ``{canonical: [tokens]}`` to ``{cleaned_token: canonical}``.

    Pre-cleaning every token at load time means a scanned input (also
    pre-cleaned) finds its canonical with one dict lookup.
    """
    out: dict[str, str] = {}
    for canon, tokens in source.items():
        for tok in tokens:
            cleaned = _clean(tok)
            if cleaned:
                out[cleaned] = canon
    return out


@lru_cache(maxsize=1)
def _alias_table() -> dict[str, str]:
    alias = _invert_to_token_map(ALIASES)
    # Every canonical UCUM unit is a valid input: register it as
    # mapping to itself so callers don't need to special-case "already
    # canonical". Explicit alias entries take precedence.
    for canon in UCUM_FAMILY:
        alias.setdefault(_clean(canon), canon)
    return alias


@lru_cache(maxsize=1)
def _morpheme_table() -> tuple[dict[str, str], int]:
    """Return (token_map, length of the longest token) for tokenize-compose.

    Auto-injects atomic UCUM canonicals (no ``/`` or ``.``) so the
    scanner recognizes ``mg`` / ``mmol`` / ``L`` inside longer inputs
    without each language repeating them. Compound canonicals stay out
    of the morpheme layer: registering ``/L`` here would let the
    greedy scanner gobble it across a numerator/denominator boundary
    (``Millimol/Liter`` → ``Millimol`` + ``/L`` + leftover ``iter``).
    """
    morpheme = _invert_to_token_map(MORPHEMES)
    # Atomic UCUM auto-inject.
    for canon in UCUM_FAMILY:
        if "/" in canon or "." in canon:
            continue
        morpheme.setdefault(_clean(canon), canon)
    # Universal separator: every language uses ``/`` for "per".
    morpheme.setdefault("/", "/")
    return morpheme, max(map(len, morpheme))


def _tokenize_compose(text: str) -> str | None:
    """Greedy longest-match-first tokenization + UCUM composition.

    Returns the composed UCUM string if it lands in :data:`UCUM_FAMILY`,
    else ``None``. Unmatched characters break the parse: anything left
    over means we don't fully recognize the input.

    Each position probes the table with its longest slice first, one dict
    lookup per length. Testing every morpheme with ``startswith`` instead
    cost a pass over the whole table per position, and a value whose unit
    does not parse pays for every position it tries.
    """
    table, longest = _morpheme_table()
    out: list[str] = []
    pos = 0
    n = len(text)
    while pos < n:
        for end in range(min(n, pos + longest), pos, -1):
            canon = table.get(text[pos:end])
            if canon is not None:
                out.append(canon)
                pos = end
                break
        else:
            # unmatched char: refuse the parse rather than emit garbage
            return None
    composed = "".join(out)
    if composed in UCUM_FAMILY:
        return composed
    return None


def _resolve_strict(cleaned: str) -> str | None:
    """Alias → annotation-strip retry → tokenize-compose. No value-strip.

    Shared by :func:`normalize_unit` (which wraps it with a value-strip
    fallback) and :func:`parse_value_unit` (which uses it standalone so
    the value/unit split stays clean).

    A bare annotation (``{ratio}``, ``{M.o.M}``, ``{INR}``, ``{titer}``) is
    valid UCUM for the unit 1 and is how LOINC writes the example unit of
    4,081 codes that declare nothing else; each answered None, so such a code
    declared no unit at all.
    It answers itself, not ``1``: the family table gives ``1`` the ratio
    properties, and an annotation says nothing about a code's PROPERTY
    (``{titer}`` is declared by Titr codes, ``{copies}`` by Num), so it
    reaches the unit gate with no family, as it did when it was None. The
    annotations the family table names (``{#}``, ``{steps}``, ``{score}``)
    hit the alias table first and keep their family.
    """
    if not cleaned:
        return None
    alias = _alias_table()
    hit = alias.get(cleaned)
    if hit is not None:
        return hit
    stripped = without_annotations(cleaned)
    if stripped != cleaned:
        if _BARE_ANNOTATION.fullmatch(cleaned):
            return cleaned
        hit = alias.get(stripped)
        if hit is not None:
            return hit
    return _tokenize_compose(stripped)


# Cap on greedy-edge resolve attempts. Real CJK unit phrases sit at
# 1-6 chars (``克``, ``毫升``, ``毫摩尔``, ``毫摩尔/升``); past that
# we'd be eating into the surrounding noun.
_EDGE_RESOLVE_CAP = 8


def _resolve_prefix(text: str) -> str | None:
    """Longest-prefix resolve. Returns the UCUM for the longest
    ``text[:end]`` that ``_resolve_strict`` accepts, else ``None``.

    Used by :func:`parse_value_unit` to peel a unit token off the
    front of post-value rest text: handles compact CJK inputs like
    ``70克葡萄糖`` where the unit (``克``) butts directly against a
    surrounding noun with no whitespace to split on. An exponent is not a
    unit and a noun: the ``E`` of ``E4`` read as units (*Einheit*), so
    ``1.811E4`` was 1.811 U.
    """
    if not text or _EXPONENT.match(text):
        return None
    for end in range(min(len(text), _EDGE_RESOLVE_CAP), 0, -1):
        hit = _resolve_strict(text[:end])
        if hit is not None:
            return hit
    return None


def _resolve_suffix(text: str) -> str | None:
    """Longest-suffix resolve: mirror of :func:`_resolve_prefix` for
    the pre-value side. Handles ``葡萄糖70克`` (noun before value,
    unit after) where the unit might be the rightmost edge of the
    text. The function name describes the SLICE strategy (suffix of
    *text*), not whether the unit lies before or after the value."""
    if not text:
        return None
    n = len(text)
    for start in range(max(0, n - _EDGE_RESOLVE_CAP), n):
        hit = _resolve_strict(text[start:])
        if hit is not None:
            return hit
    return None


def normalize_unit(text: str | None) -> str | None:
    """Canonicalize a free-text unit string to UCUM.

    Lookup: cleaned input → alias → annotation strip → tokenize-compose.
    Last resort: strip a leading value (``90`` in ``90次每分钟``, ``<5.6``
    in ``<5.6 mg/dL``) and retry. Canonicals that start with digits
    (``10*9/L``) hit the alias table first, so they're not clobbered.
    """
    if not isinstance(text, str) or not text:
        return None
    # Alias keys are _clean's own output, so an exact hit needs no cleaning.
    hit = _alias_table().get(text)
    if hit is not None:
        return hit
    cleaned = _clean(text)
    if not cleaned:
        return None
    hit = _resolve_strict(cleaned) or _repair_spelling(cleaned)
    if hit is not None:
        return hit
    if _POWER_OF_TEN_UNIT.match(cleaned):
        return None   # a count unit we do not know, never a value to strip
    no_value = _VALUE_PREFIX.sub("", cleaned)
    if no_value and no_value != cleaned:
        hit = _resolve_strict(no_value)
        if hit is not None:
            return hit
    # A preparation printed beside its unit: `Novolin R, IU`, `胰岛素, IU`.
    # A second recognized unit makes this ambiguous: picking the last of
    # `mg/dL, mmol/L` silently changes a glucose conversion by a factor of 18.
    if "," in cleaned or "，" in cleaned:
        parts = re.split(r"[,，]", cleaned)
        tail = _resolve_strict(parts[-1])
        if tail is not None:
            if any((other := _resolve_strict(part)) is not None and other != tail
                   for part in parts[:-1]):
                return None
            return tail
    return None


def _resolve_split(rest: str) -> str | None:
    """The unit left once a number is taken off the front. Of the spelling
    repairs only a power of ten's applies (``E+9/L``): beside a number
    ``/1`` is the end of a fraction or a genotype, ``0/1``, not ``/L``."""
    return _resolve_strict(rest) or (_repair_spelling(rest) if _OPENING_POWER.match(rest) else None)


def unit_power(text: str) -> int | None:
    """The power of ten the unit at the start of `text` counts in: 9 for
    ``10^9/L``, 3 for ``K/uL``, 4 for a ``10^4/mL`` the tables do not know;
    None for a unit without one."""
    cleaned = _clean(text)
    m = _OPENING_POWER.match(_resolve_strict(cleaned) or _resolve_prefix(cleaned) or cleaned)
    return int(m.group(1)) if m else None


def count_unit(power: int, unit: str) -> str | None:
    """The count unit a power of ten makes with the `unit` printed right after
    it: ``10*9/L`` for 9 and ``/L``. None when the tables know no such unit,
    and the power is then a number's (``×10^4`` before ``IU/mL``)."""
    counted = _resolve_prefix(f"10^{power}{_clean(unit)}")
    return counted if counted is not None and counted.startswith("10*") else None


def written_out(text: str, unit_text: str = "") -> str:
    """`text` with every power of ten printed after a number written into the
    number: ``1.811E4 IU/mL`` is ``18110 IU/mL``, ``<2.61×10⁴`` is ``<26100``.
    `unit_text` is the unit printed in its own column, when the value has one.

    Two powers are not the number's. One that makes a known count unit with
    what follows it stays where it is printed (``5.2×10^9/L``, ``5.2E+9/L``);
    a factor whose ``/L`` is in the unit column is joined to it, while an
    ``E3`` there is a number format beside a ``/uL``. One the unit also
    carries (``4.5E9`` beside ``10^9/L``) is the same power printed twice, or
    4.5e9 of them: left as printed, it has no reading as a value. Nor has an
    ``e4`` that runs into a word the tables do not know: that is an identifier.
    """
    def one(m: re.Match[str]) -> str:
        power = exponent(m.group(2))
        glued = None if is_factor(m.group(2)) else _GLUED_WORD.match(text, m.end())
        if glued and _resolve_split(_clean(glued.group())) is None:
            return m.group()
        after = text[m.end():m.end() + _UNIT_AHEAD].partition("\n")[0].strip()
        if count_unit(power, after):
            return m.group()
        if not after and is_factor(m.group(2)) and count_unit(power, unit_text):
            return m.group() + unit_text
        column = unit_power(unit_text)
        if power in (unit_power(after), column) or (after and column is not None):
            return m.group()
        return scaled(m.group(1), m.group(2)) or m.group()

    return _POWERED.sub(one, text)


_VALUE_ANYWHERE = re.compile(DIGITS)


def _number(m: re.Match[str] | None) -> re.Match[str] | None:
    """A _VALUE_PREFIX match whose number has a reading, else None:
    ``72,66,65`` is a list, and a value read off it would be one of its
    items or none of them."""
    return m if m is not None and plain(m.group(2)) is not None else None


def _comparator_and_value(raw_cmp: str, raw_num: str) -> tuple[str, float | None]:
    """Split a _VALUE_PREFIX match into (comparator, float value).

    A trailing ``-`` or ``+`` is the number's sign, not part of the comparator
    (``<-2.5`` is comparator ``<`` and value ``-2.5``, not comparator ``<-``
    and ``+2.5``).
    """
    sign = ""
    if raw_cmp.endswith("-"):
        sign, raw_cmp = "-", raw_cmp[:-1]
    elif raw_cmp.endswith("+"):
        raw_cmp = raw_cmp[:-1]
    reading = plain(raw_num)
    return raw_cmp, None if reading is None else float(sign + reading)


def parse_value_unit(text: str | None, unit_text: str = "") -> ParsedQuantity:
    """Parse a free-text "value + unit" string into its components. A caller
    with the unit in its own column passes it as `unit_text`, which decides
    what a power of ten in `text` belongs to (:func:`written_out`) and nothing
    else: the unit answered is the one in `text`.

    Lookup order:
      1. Whole input as unit: preserves ``10*9/L`` and other canonicals
         that legitimately start with digits.
      2. Value at start: ``<5.6 mg/dL`` → comparator + value + unit.
      3. Value anywhere: ``每分钟90次`` (Chinese SVO) → ``(0, 90, /min)``.
         Only succeeds if the leftover text resolves to a unit; otherwise
         we refuse rather than return a half-parsed result.

    See :class:`ParsedQuantity` for the return shape.
    """
    empty = ParsedQuantity("", None, None)
    if not isinstance(text, str) or not text:
        return empty
    text = written_out(text, unit_text)
    cleaned = _clean(text)
    if not cleaned:
        return empty

    # ── Path A: whole input is a unit ────────────────────────────────
    # A bare number is a value even where UCUM spells a unit the same way:
    # `1` is the unity unit, so a reading printed as `1` lost its number.
    direct = None if _number(_VALUE_PREFIX.fullmatch(cleaned)) else _resolve_strict(cleaned)
    if direct is not None:
        return ParsedQuantity("", None, direct)

    # An exponent without its number (`E4`, the HPV gene `E6`) was 4 U and 6 U.
    if _EXPONENT.match(cleaned):
        return empty

    # Path B0: respect an explicit whitespace boundary. ``_clean`` collapses
    # internal whitespace, gluing a value onto a digit-leading unit:
    # ``240 10⁹/L`` NFKC-folds to ``240109/L``, after which Path B's greedy
    # digit match reads value=240109, unit=/L, a platelet count wrong by three
    # orders of magnitude. The author's own separator is the strongest split
    # signal, so before collapsing it: first token entirely comparator+number,
    # remainder a unit on its own. Digit-leading units resolve via the alias
    # table exactly as bare units do in Path A.
    parts = text.split()
    if len(parts) >= 2:
        m0 = _number(_VALUE_PREFIX.fullmatch(_clean(parts[0])))
        if m0:
            rest0 = _clean("".join(parts[1:]))
            unit0 = _resolve_split(rest0)
            if unit0 is not None:
                cmp0, value0 = _comparator_and_value(m0.group(1), m0.group(2))
                return ParsedQuantity(cmp0, value0, unit0)
            # The remainder is a power-of-ten COUNT unit we cannot resolve.
            # Falling through would let Path B run on the whitespace-collapsed
            # string, where `450` and the `10⁴` that NFKC turned into `104` are
            # adjacent digits: `parse_value_unit("450 10⁴/μL")` returned
            # **450104**. Answer with the value and no unit: the number was
            # never in doubt, only what it counts.
            if _POWER_OF_TEN_UNIT.match(rest0):
                cmp0, value0 = _comparator_and_value(m0.group(1), m0.group(2))
                return ParsedQuantity(cmp0, value0, None)

    # ── Path B: value at start (with optional comparator) ────────────
    m = None if _POWER_OF_TEN_UNIT.match(cleaned) else _number(_VALUE_PREFIX.match(cleaned))
    if m:
        raw_cmp, value = _comparator_and_value(m.group(1), m.group(2))
        rest = cleaned[m.end():]
        if not rest:
            return ParsedQuantity(raw_cmp, value, None)
        unit = _resolve_split(rest)
        if unit is None:
            # Compact CJK fallback: ``70克葡萄糖``, the unit butts
            # against a noun with no whitespace, so ``rest`` as a whole
            # can't tokenize-compose, but its longest prefix can. Bound
            # is small so we can't eat across a value/unit boundary.
            unit = _resolve_prefix(rest)
        if unit is not None:
            return ParsedQuantity(raw_cmp, value, unit)
        # Rest exists but didn't resolve: fall through rather than emit
        # a half-parsed (value-only) result for inputs like "5.6/3.2".

    # ── Path C: value anywhere (Chinese SVO: "每分钟90次") ───────────
    nm = _VALUE_ANYWHERE.search(cleaned)
    if nm:
        # `_clean` strips spaces and tabs, which glues a trailing digit in a
        # test name onto the reading (`T3 1.2 nmol/L` -> `T31.2nmol/L`, read as
        # 31.2). Refuse when the matched number crossed whitespace in the
        # printed text (#522).
        spaced_nm = _VALUE_ANYWHERE.search(_clean_spaced(text))
        if spaced_nm is None or spaced_nm.group(0) != nm.group(0):
            return empty
        reading = plain(nm.group(0))
        value = None if reading is None else float(reading)
        left = cleaned[:nm.start()]
        right = cleaned[nm.end():]
        # Try joined first: preserves SVO behavior ("每分钟90次":
        # left ``每分钟`` + right ``次`` tokenize-composes to /min).
        # Then each side independently for the value-at-edge CJK cases
        # (``葡萄糖70克``: right side ``克`` resolves on its own).
        unit = _resolve_strict(left + right) if (left or right) else None
        if unit is None:
            unit = _resolve_prefix(right) or _resolve_suffix(left)
        if value is not None and unit is not None:
            return ParsedQuantity("", value, unit)

    return empty
