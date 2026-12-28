# Units

UCUM units, unit families and conversions — the half of ② Standardize that
answers "is this number comparable to that one". Pure Python, no data bundle,
no network: `pip install mirobody` gets all of it.

    normalize.py   normalize_unit, parse_value_unit, ParsedQuantity
    families.py    UCUM_FAMILY (canonical unit -> LOINC PROPERTY), AMBIGUOUS_UNITS, unit_family
    tokens.py      MORPHEMES and ALIASES, the multilingual printed spellings
    convert.py     dimensional analysis, the molar-mass bridge, temperature, canonical form

It used to live at `indicator/fhir/units/`, which put the one module a bare
install is for inside the tree the wheel prunes; it moved to the package root
in 1.3.0. This page is the section that documented it there.

---

## Unit normalization

This package parses free-text "value + unit" strings into structured `ParsedQuantity(comparator, value, canonical_ucum)` and looks up the corresponding LOINC PROPERTY family. Designed for ingesting clinical and wearable data where the same indicator gets written different ways across languages, locales, and devices. Pure local computation — no DB, no embedding API.

```python
from mirobody.kernel.units import (
    normalize_unit, parse_value_unit, unit_family, unit_families,
)

normalize_unit("毫摩尔每升")          # → "mmol/L"
normalize_unit("Millimol pro Liter") # → "mmol/L"
normalize_unit("MG/DL")              # → "mg/dL"

q = parse_value_unit("90次每分钟")
# ParsedQuantity(comparator="", value=90.0, unit="/min")

unit_family("mmol/L")    # → "SCnc"   (primary LOINC PROPERTY)
unit_families("%")       # → frozenset({"MFr", "NFr", "AFr", "VFr", ...})  (ambiguous)
```

| Layer | Purpose | Examples |
|---|---|---|
| **morpheme** (`tokens.MORPHEMES`) | atomic tokens the tokenizer concatenates left-to-right | `Millimol` + `pro` + `Liter` → `mmol/L`; adding a new prefix (`Femtomol → fmol`) auto-composes with all stems |
| **alias** (`tokens.ALIASES`) | full-string mappings for irreducible compounds | `mmHg → mm[Hg]`, `毫米汞柱 → mm[Hg]`, `10⁹/L → 10*9/L`, `eGFR → mL/min/{1.73_m2}` |
| **family** (`families.UCUM_FAMILY`) | canonical UCUM → LOINC PROPERTY (`MCnc`, `SCnc`, `NRat`, `Pres`, ...) | 99.0% of the dimensional units in LOINC 2.83's `EXAMPLE_UCUM_UNITS`; a bare annotation (`{titer}`) is UCUM's unit 1 under a label: it normalizes to itself and has no family, by design |

**Languages covered**: en, zh-CN, zh-TW, ja, ko, ru, de, fr, es. Adding a new language is a single dict literal under `tokens.py` — the tokenizer is language-agnostic (longest-match-first across a global token table).

**Edge cases handled**:

- Comparators (`<5.6`, `>=180 mmHg`, `≤5.6`, `~5.6`, double-char `<=`/`>=`)
- Unicode normalization (`°C`, `µg/L`, `10⁹/L`, full-width `ｍｇ／ｄＬ`)
- UCUM annotation strip (`ug/g{creat}` → `ug/g`; `{copies}/mL` → `/mL`; `{#}/(24.h)` → `/(24.h)`) while preserving canonical annotation forms (`mL/min/{1.73_m2}` round-trips)
- A bare annotation is kept as written (`{ratio}`, `{M.o.M}`, `{INR}`, `{titer}`): valid UCUM for the unit 1, with no LOINC PROPERTY of its own, so `unit_family` is `None` and the unit gate reads it as no evidence
- Value-anywhere parsing (`每分钟90次` Chinese SVO order, `mg/dL 90` unit-before-value)
- Commas inside a number, by one rule (`numerals.py`): a decimal comma (`5,6 mmol/L`, `1,25`) and a thousands grouping (`250,000 /uL`, `1,250,000`, the lakh `2,50,000`); three digits after one comma (`1,250`) read as thousands
- A power of ten after a number (`written_out`): part of the number (`1.811E4 IU/mL`, `2.61×10⁴`), or of the count unit it makes with what follows (`5.2×10^9/L`, `5.2E+9/L`); one with two readings (`10E4`, `2.61×104`) gives no number
- Wearable count "units" via UCUM annotation form (`600步` → `(0, 600, {steps})`, family `Num`)
- Imperial units (`ft` / `lb` / `oz` / `gallon` etc., normalized to bracketed UCUM `[ft_us]` / `[lb_av]` / ...)
- Ambiguity API: `unit_family("%")` returns the primary (`MFr`); `unit_families("%")` returns every PROPERTY the gate admits `%` for

---

## Canonical form — the comparison key

`normalize_unit` answers "how is this unit spelled". `canonicalize` answers the
next question: **is this number comparable to that one**, and it answers it as a
value you can store rather than a conversion you have to run per query.

```python
from mirobody.kernel.units import canonicalize, canonical_unit

canonicalize(1000, "mm")                          # (1.0, 'm')
canonicalize(5, "10*9/L")                         # (5000000000.0, '/L')
canonicalize(100, "mg/dL", loinc_code="2345-7")   # ≈ (0.005551, 'mol/L')
canonicalize(5.6, "mmol/L", loinc_code="2345-7")  #   (0.0056,   'mol/L')
canonicalize(0.45, "L/L")                         # (45.0, '%')  hematocrit, as a percent
canonicalize(150, "mg/(24.h)")                    # ≈ (1.736e-06, 'g/s')
canonicalize(1.1, "{INR}")                        # (1.1, '1')   an annotation is the unit 1
canonicalize(2.5, "u[IU]/mL")                     # ≈ (0.0025, '[IU]/L')
canonical_unit("meq/L")                           # None — atomic
```

Write the pair into a second column beside the value **as recorded**, and two
readings are comparable when their canonical pairs agree — a `GROUP BY` instead
of a conversion pass. The original is never rewritten: provenance, the right to
be forgotten and FHIR fidelity all depend on the reading as written down.
`convert_value` remains the way to ask "in THIS unit, what is it".

Three properties worth knowing before you store it:

* **The unit rides along with the number, and both are the key.** The canonical
  basis is not a property of the input alone — without a code `mg/dL` folds to
  `g/L`, with `2345-7` it folds to `mol/L`, where the mmol/L half of the world's
  glucose readings already is. That is the whole point (a Chinese report's
  5.6 mmol/L and a US report's 100 mg/dL are one series only across the molar
  bridge), but it means a bare canonical number is ambiguous and a pair is not.
* **The bridge is keyed by analyte, found by LOINC code, never by name.**
  `res/molar/analytes.tsv` holds each analyte's molar mass (166 of them, a
  fraction such as LDL cholesterol folding to its molecule), and
  `res/molar/codes.tsv`, generated from the vocabulary bundle by
  `scripts/molar_codes.py`, says which code measures which; `MOLAR_MASS` is
  that index. Same code in, same basis out, every time. A code the index does
  not carry is not bridged and folds to `g/L` — declining, not guessing — and
  an analyte the table refuses (an isoform mixture, a drug class) says why
  (`molar_refusal`).
* **An unfoldable unit comes back untouched.** `meq/L`, `个/HP` and the
  temperature scales are already their own canonical form: equal only to
  themselves, which is exactly what an unchanged pair means to a caller
  comparing pairs. (`convert_value` still converts `Cel`, `[degF]` and `K`
  into each other; an offset has no factor to fold with.)
* **An arbitrary unit folds only into itself.** UCUM §24 makes `[IU]`,
  `[arb'U]`, `[beth'U]` and the phospholipid units commensurable with nothing
  else, so each is a dimension of its own: `u[IU]/mL` and `m[IU]/L` fold to
  `[IU]/L` and convert to each other, and neither converts to `U/L` or
  `ukat/L`. An international unit is defined per substance by a reference
  preparation; the enzyme unit `U` is µmol/min and converts to katal
  (1 µkat = 60 U). A report that prints an enzyme in `IU/L` is still coded
  (the unit gate admits it on a catalytic code), and its reading stays in
  `[IU]/L` beside a `U/L` reading of the same enzyme rather than converting.
* **An annotation is the unit 1.** `{ratio}`, `{#}` and `{steps}` are
  dimensionless and fold to `1`; on a unit an annotation adds nothing, so
  `mg/g{creat}` is `mg/g` and `mL/min/{1.73_m2}` is `mL/min`.
* **An expression is read left to right, as UCUM writes it.** `mL/min/kg`
  divides by both, and a parenthesised term is one divisor: `mg/(24.h)` is a
  mass per 86400 s and converts to `g/(24.h)`, `mg/d` and `mg/h`.
* **A percent folds to itself, and `L/L` folds into it.** `%` is the
  canonical form of every stored percent, so the SI hematocrit `0.45 L/L`
  becomes `(45.0, '%')` rather than moving both to `1`. A percent converts to
  `L/L` and nothing else: the other dimensionless units hold HbA1c in
  `mmol/mol` (6.5 % NGSP is 48 mmol/mol IFCC, not 65), counts, doses per body
  mass and time per day.

The pattern is borrowed from the Android FHIR SDK's `ResourceIndexer`, which
writes two index rows per `Quantity` — the human-readable unit as given, and the
UCUM code folded to base units — then folds the query the same way at search
time, so `1000 mm` matches a search for `1 m` without the stored resource ever
being edited. What it cannot do is the molar bridge: UCUM alone will not cross
`mg/dL` ↔ `mmol/L`, because they are different dimensions. That crossing needs
the analyte, which is why the bridge here is keyed by analyte and reached by
code.
