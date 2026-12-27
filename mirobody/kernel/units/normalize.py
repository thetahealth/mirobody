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
from .numerals import DIGITS, plain

__all__ = ["normalize_unit", "parse_value_unit", "ParsedQuantity"]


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


# UCUM annotations ``{xxx}`` carry semantic meaning only, they do not
# change the dimension of the unit. Stripped at lookup-time
# (:func:`.essence.without_annotations`, not in :func:`_clean`) so that
# canonicals like ``mL/min/{1.73_m2}`` (eGFR, where the annotation IS the
# denominator) still match themselves exactly and keep their ArVRat family.
#
# A unit that is nothing but an annotation, in the characters UCUM allows
# inside braces: printable ASCII, no space, no brace (:func:`_resolve_strict`).
_BARE_ANNOTATION = re.compile(r"\{[!-z|~]+\}")


def _clean(s: str) -> str:
    """Unicode-normalize and symbol-fold without case changes."""
    # NFKC is the identity on ASCII, and space and tab are the only ASCII
    # keys in _SYMBOL_FOLD, so most lab-report units skip the normalizer.
    # ASCII exponent notation: a report prints the BMI unit as `kg/m**2`, which
    # is the same unit as `kg/m^2`. Two characters, so it cannot live in the
    # per-character fold table.
    if s.isascii():
        return s.strip().replace(" ", "").replace("\t", "").replace("**", "^")
    return unicodedata.normalize("NFKC", s).strip().translate(_FOLD_TABLE).replace("**", "^")


# Leading value pattern with capture groups. ``.sub("", s)`` strips the
# whole match (used by :func:`normalize_unit` as a fallback); ``.match()``
# exposes the comparator and number separately for :func:`parse_value_unit`.
# Handles ``90``, ``5.6``, ``<5.6``, ``>=5.6``, ``-5.6``, ``~5.6``,
# ``≤5.6`` and similar. Canonical UCUM forms that legitimately start
# with digits (``10*9/L``, ``10*12/L``) hit the alias table before this
# pattern runs, so they're not clobbered. A comma in the number is read by
# :func:`.numerals.plain`, the rule the evidence check reads the document by.
_VALUE_PREFIX = re.compile(rf"^([<>=~≤≥≈]*[-+]?)({DIGITS})")
# A power of ten in E notation (``2.0E+01``) belongs to the number: left to
# the unit, ``E`` reads as the German Einheit and ``2E+06 copies/mL`` was
# stored as 2 U (#504).
_SCIENTIFIC_VALUE_PREFIX = re.compile(rf"^([<>=~≤≥≈]*[-+]?)({DIGITS})(?:[eE]([-+]?[0-9]+))?")
#: Only an exponent printed against its digits is one: in ``4.5 E9/L`` the
#: ``E9/L`` is the analyser's spelling of 10*9/L, and the space says so.
_SPACED_EXPONENT = re.compile(r"[0-9]\s+[eE][-+]?[0-9]")

# A power-of-ten COUNT unit (``10*9/L``, ``10^4/uL``, ``10⁴/μL`` once NFKC has
# folded the superscript to a digit) must never reach ``_VALUE_PREFIX``, whose
# job is to strip a leading VALUE. Only the exponents the alias table carries
# (3, 6, 9, 12) were safe; every other one was silently eaten:
#     normalize_unit("10⁴/μL")        -> "/uL"          the exponent, gone
#     parse_value_unit("450 10⁴/μL")  -> value 450104   the two numbers, glued
# ``10⁴/μL`` is the standard Japanese RBC and platelet unit. Refusing here
# turns both into an honest ``None``; the family table carries the exponents.
_POWER_OF_TEN_UNIT = re.compile(r"^10\s*[\^*]?\s*[0-9]+\s*/")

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
    # `X10^9/L`: a capital X for the multiplication sign.
    (re.compile(r"^X(?=10)"), "x"),
    # `E+9/L`: the exponent printed without its base.
    (re.compile(r"^E\+?(?=\d)"), "10^"),
)


def _repair_spelling(cleaned: str) -> str | None:
    for pattern, replacement in _SPELLING_REPAIRS:
        repaired = pattern.sub(replacement, cleaned, count=1)
        if repaired != cleaned:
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
    surrounding noun with no whitespace to split on.
    """
    if not text:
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


_VALUE_ANYWHERE = re.compile(DIGITS)


def _number(m: re.Match[str] | None) -> re.Match[str] | None:
    """A _VALUE_PREFIX match whose number has a reading, else None:
    ``72,66,65`` is a list, and a value read off it would be one of its
    items or none of them."""
    return m if m is not None and plain(m.group(2)) is not None else None


def _comparator_and_value(m: re.Match[str]) -> tuple[str, float | None]:
    """Split a _VALUE_PREFIX match into (comparator, float value).

    A trailing ``-`` or ``+`` is the number's sign, not part of the comparator
    (``<-2.5`` is comparator ``<`` and value ``-2.5``, not comparator ``<-``
    and ``+2.5``).
    """
    raw_cmp, raw_num = m.group(1), m.group(2)
    exponent = m.group(3) if m.re.groups >= 3 else None
    sign = ""
    if raw_cmp.endswith("-"):
        sign, raw_cmp = "-", raw_cmp[:-1]
    elif raw_cmp.endswith("+"):
        raw_cmp = raw_cmp[:-1]
    reading = plain(raw_num)
    if reading is None:
        return raw_cmp, None
    return raw_cmp, float(f"{sign}{reading}e{exponent}" if exponent else sign + reading)


def parse_value_unit(text: str | None) -> ParsedQuantity:
    """Parse a free-text "value + unit" string into its components.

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
    cleaned = _clean(text)
    if not cleaned:
        return empty

    # ── Path A: whole input is a unit ────────────────────────────────
    # A bare number is a value even where UCUM spells a unit the same way:
    # `1` is the unity unit, so a reading printed as `1` lost its number.
    direct = None if _number(_SCIENTIFIC_VALUE_PREFIX.fullmatch(cleaned)) else _resolve_strict(cleaned)
    if direct is not None:
        return ParsedQuantity("", None, direct)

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
        m0 = _number(_SCIENTIFIC_VALUE_PREFIX.fullmatch(_clean(parts[0])))
        if m0:
            rest0 = _clean("".join(parts[1:]))
            unit0 = _resolve_strict(rest0)
            if unit0 is not None:
                cmp0, value0 = _comparator_and_value(m0)
                return ParsedQuantity(cmp0, value0, unit0)
            # The remainder is a power-of-ten COUNT unit we cannot resolve.
            # Falling through would let Path B run on the whitespace-collapsed
            # string, where `450` and the `10⁴` that NFKC turned into `104` are
            # adjacent digits: `parse_value_unit("450 10⁴/μL")` returned
            # **450104**. Answer with the value and no unit: the number was
            # never in doubt, only what it counts.
            if _POWER_OF_TEN_UNIT.match(rest0):
                cmp0, value0 = _comparator_and_value(m0)
                return ParsedQuantity(cmp0, value0, None)

    # ── Path B: value at start (with optional comparator) ────────────
    prefix = _VALUE_PREFIX if _SPACED_EXPONENT.search(text) else _SCIENTIFIC_VALUE_PREFIX
    m = None if _POWER_OF_TEN_UNIT.match(cleaned) else _number(prefix.match(cleaned))
    if m:
        raw_cmp, value = _comparator_and_value(m)
        rest = cleaned[m.end():]
        if not rest:
            return ParsedQuantity(raw_cmp, value, None)
        unit = _resolve_strict(rest)
        if unit is None:
            # Compact CJK fallback: ``70克葡萄糖``, the unit butts
            # against a noun with no whitespace, so ``rest`` as a whole
            # can't tokenize-compose, but its longest prefix can. Bound
            # is small so we can't eat across a value/unit boundary.
            unit = _resolve_prefix(rest)
        if unit is not None:
            return ParsedQuantity(raw_cmp, value, unit)
        # A number in E notation is never in doubt, only what it counts
        # (``1.0E+03 copies/mL``). Path C would read its mantissa alone and
        # the exponent's ``E`` as a unit, so answer with the value instead.
        if m.re.groups >= 3 and m.group(3):
            return ParsedQuantity(raw_cmp, value, None)
        # Rest exists but didn't resolve: fall through rather than emit
        # a half-parsed (value-only) result for inputs like "5.6/3.2".

    # ── Path C: value anywhere (Chinese SVO: "每分钟90次") ───────────
    nm = _VALUE_ANYWHERE.search(cleaned)
    if nm:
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
