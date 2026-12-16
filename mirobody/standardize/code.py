"""`code()`: a name, a unit and a value kind become one Coding, or a reason.

Pure over the shipped vocabulary. The caller looks up any alias a person
confirmed and hands it in; the clock and the database stay outside, so the
same inputs give the same `decision_id` on every machine and a recode under
a newer release is a replay of this function over the frozen extraction.

The order of authority:

1. a confirmed alias, user scope before global: a person's word about their
   own report outranks the vocabulary. The alias names the analyte; a
   printed unit may still pick the variant of that analyte, so glucose in
   mmol/L lands on the moles code and not the alias's mass code;
2. a name its section's heading scopes (`panels`): `HR` printed under
   `心电图` is a heart rate, and the same `HR` with no such heading falls
   through to the resolver, which does not guess it. The printed unit is
   checked against the code as the resolver checks its own;
3. the lexical resolver, `mirobody.kernel.resolver.resolve_reading`, which picks the
   analyte by name and the variant by unit. Only its `lexical` method is
   accepted as an identity; a semantic guess cannot abstain and is not one;
4. the scale gate: a number is not coded to an ordinal presence code, and a
   "negative" is not coded to a mass concentration.

Anything else is `needs-input` with the reason spelled out, never a guessed
code and never an empty identity: the reading keeps its local series.
"""

from __future__ import annotations

import hashlib
from functools import lru_cache

from mirobody.kernel import units
from mirobody.kernel.lexical import heading_side, printed_side
from .fold import name_key as fold_name_key, unit_key
from .outcome import (
    LOINC_SYSTEM,
    OUTCOME_CODED,
    OUTCOME_NEEDS_INPUT,
    OUTCOME_REFUSED,
    Alias,
    Coding,
)
from .panels import panel_code
from .parse import KIND_ABSENT, KIND_NARRATIVE, KIND_NOMINAL, KIND_ORDINAL, KIND_QUANTITY
from .series import Axes, local_series_id, series_id

RULE_ALIAS = "alias"
RULE_PANEL = "panel"
RULE_ENGINE = "engine:lexical"

#: The SCALE_TYP values a value kind may be coded to. `absent` places no
#: constraint. The nominal row admits `Ord` on purpose: LOINC codes a urine
#: dipstick negative as ordinal and has no nominal variant for it.
#:
#: The narrative row admits only the two scales the 2.83 cut excludes, so a
#: narrative value abstains. Admitting `Nom` coded `Abdomen` / "No
#: abnormalities seen" to 111845-4, "Previous history of abdominal surgeries".
_SCALES: dict[str, frozenset[str]] = {
    KIND_QUANTITY: frozenset({"Qn", "OrdQn", "SemiQn"}),
    KIND_ORDINAL: frozenset({"Ord", "OrdQn", "SemiQn"}),
    KIND_NOMINAL: frozenset({"Nom", "Ord", "OrdQn"}),
    KIND_NARRATIVE: frozenset({"Nar", "Doc"}),
}


@lru_cache(maxsize=1)
def release() -> str:
    """The vocabulary release every coding names. The bundle's own version
    string, or `none` when no bundle is installed: a coding made without
    a vocabulary must say so rather than claim one."""
    try:
        from mirobody.kernel.bundle import bundle_version
        return bundle_version() or "none"
    except Exception:
        return "none"


def decision_id(name_key: str, unit_ucum: str, value_kind: str, rel: str, rule: str, side: str = "") -> str:
    """Sixteen hex characters of SHA-256 over the inputs a coding depends
    on. Two readings that fold to the same key, unit and kind share one
    decision under one release and one rule, by construction. `code()`
    passes the printed unit's folded key as `unit_ucum` when it did not
    normalize, as the writer's `local_key` does. `side` is the side a
    heading lends the reading (`heading_side`): the left eye's `Comp. AL`
    is another decision than the right eye's. Left out when empty, so every
    decision made before it existed keeps its id."""
    joined = "\x1f".join((name_key, unit_ucum or "", value_kind, rel, rule) + ((side,) if side else ()))
    return hashlib.sha256(joined.encode("utf-8")).hexdigest()[:16]


def axes_for(loinc: str) -> tuple[Axes, str] | None:
    """`(axes, display)` of a code in the shipped bundle, or `None`.

    All six axes come from the bundle since the 1.5.0 cut, TIME included.
    """
    from mirobody.kernel.resolver import get_resolver

    row = get_resolver().axes_of(loinc)
    if row is None:
        return None
    component, prop, scale, system, method, time, display = row
    return Axes(component, prop, time, system, scale, method), display


def series_of(loinc: str) -> str:
    """The series a reading coded `loinc` is filed under, `""` for a code the
    shipped bundle does not hold.

    The writer's own rule (`series_id` over `axes_for`, as `_coded` applies
    it), so a reader asking "which readings does this code name" gets every
    sibling the writer filed together: 2571-8 (triglyceride, mass) and
    14927-8 (moles) are one series, and so are 20567-4 (ferritin by
    immunoassay) and 2276-4 (no method).
    """
    found = axes_for(loinc)
    return series_id(found[0]) if found else ""


#: Three LOINC 2.75 sleep durations carry `PROPERTY=NRat` and `EXAMPLE_UCUM_UNITS=/h`
#: in Regenstrief's 2.83 table (`res/crosswalks/loinc_device_base.tsv`), a defect in
#: the upstream row: each names a duration (`Duration in bed`, `Duration of out of
#: bed`, `Wake time after sleep onset`), not a rate. `103213-5` pairs with `93832-4`
#: (`Sleep duration`, `h`); the other two pair with `103210-1` and `103212-7` (`min`).
_LOINC_UNIT_OVERRIDES: dict[str, tuple[str, ...]] = {
    "103213-5": ("h",),
    "103214-3": ("min",),
    "103215-0": ("min",),
}


@lru_cache(maxsize=1)
def _declared_loinc_units() -> dict[str, str]:
    from mirobody.kernel.bundle import read_member

    raw = read_member("loinc_units.tsv")
    if not raw:
        return {}
    out: dict[str, str] = {}
    for line in raw.decode("utf-8").splitlines()[1:]:
        code, sep, declared = line.partition("\t")
        if sep and code and declared:
            out[code] = declared
    return out


@lru_cache(maxsize=4096)
def loinc_units(loinc: str) -> tuple[str, ...]:
    """Normalized `EXAMPLE_UCUM_UNITS` of a LOINC code in the shipped bundle,
    in LOINC's order, or `()` when the code declares none or is absent."""
    if not loinc:
        return ()
    if loinc in _LOINC_UNIT_OVERRIDES:
        return _LOINC_UNIT_OVERRIDES[loinc]
    declared = _declared_loinc_units().get(loinc, "")
    if not declared:
        return ()
    out: list[str] = []
    for token in declared.replace(",", ";").split(";"):
        ucum = units.normalize_unit(token.strip())
        if ucum and ucum not in out:
            out.append(ucum)
    return tuple(out)


#: A device duration with no CONFIDENT code is filed under its catalogue name
#: (`Metric.canonical`, `mirobody-device:<name>`), so `loinc_units` never runs
#: for it and it stayed in the decoder's `ms` (#297). This names its reading
#: unit by that name, read side only: the writer is unchanged, so a row stored
#: before this release converts too. A table, not a rule: the same namespace
#: holds epochs (`sleepEndTime`) and clinical milliseconds (`hrvRMSSD`).
_DEVICE_READING_UNITS: dict[str, str] = {
    "sleepAnalysis_Asleep(Total)": "h",   # Apple's night total, the span of 103213-5 (h)
    "dailyInBedDuration": "h",            # the span of 103213-5 "Duration in bed" (h)
    "sleepAnalysis_Awake": "min",         # its unverified 103210-1 declares min
    "dailyAwakeTime": "min",              # the same 103210-1
    "sleepAnalysis_Asleep(Core)": "min",  # 93830-8 declares min, as Deep and REM answer (#298)
    "napDuration": "min",                 # a nap is stage-scale, never a night's total
}


@lru_cache(maxsize=256)
def device_reading_units(name: str) -> tuple[str, ...]:
    """The reading unit of an uncoded device metric `name` (a `kernel.metrics`
    catalogue NAME, never a code), as a one-element tuple so
    `collect.query._series_unit` can consult it exactly as it does
    `loinc_units`: `()` for a name this table does not list, which leaves
    every other uncoded series in its storage unit, on purpose."""
    unit = _DEVICE_READING_UNITS.get(name, "")
    return (unit,) if unit else ()


#: What a person wrote that is not a reading, a complaint or a diagnosis: a
#: meal, a mood, a walk. It is kept as written and not coded, by design rather
#: than for want of a match: there is no open vocabulary for meals or moods
#: worth coding against, and one made up here would be worse than none.
RULE_NOTE = "note:free-text"

#: Every note shares one series, so a person's catalogue does not grow an
#: entry per sentence. `local:` because that prefix is what marks a series as
#: not standard; `|note` because every other local key begins with a name
#: (a reading's is `name|unit`, a complaint's the name), so none can equal it.
NOTE_SERIES = local_series_id("|note")


def code_note() -> Coding:
    """The coding every note gets: refused, in `NOTE_SERIES`."""
    rel = release()
    did = decision_id("", "", KIND_NARRATIVE, rel, RULE_NOTE)
    return Coding(OUTCOME_REFUSED, NOTE_SERIES, did, RULE_NOTE, rel, reason=RULE_NOTE)


def code(
    name_text: str,
    *,
    name_key: str,
    local_key: str,
    value_kind: str,
    value_text: str = "",
    unit_text: str = "",
    unit_ucum: str = "",
    value_num: float | None = None,
    alias: Alias | None = None,
    panel_text: str = "",
) -> Coding:
    """One reading to one `Coding`. See the module docstring for the order
    of authority. `local_key` is the series of the reading when it stays
    uncoded; `name_key` is what the decision is shared under; `panel_text`
    is the section heading the reading was printed under, as printed. A
    side that heading states moves every route's code to the same
    measurement on that side, when the bundle has one."""
    rel = release()
    local = local_series_id(local_key)
    # The unit a decision depends on: a printed unit that did not normalize
    # still decides (it is why a reading needs input), so it is told apart
    # from no unit at all, or the two outcomes would share one decision row.
    unit_part = unit_ucum or unit_key(unit_text)
    side = heading_side(name_text, panel_text)

    if alias is not None:
        rule = f"{RULE_ALIAS}:{alias.scope}"
        did = decision_id(name_key, unit_part, value_kind, rel, rule, side)
        if not alias.code:
            return Coding(OUTCOME_REFUSED, local, did, rule, rel, reason="alias:not-standard")
        if alias.code_system and alias.code_system != LOINC_SYSTEM:
            # A code in another namespace (the device catalogue's own) has no
            # LOINC axes; its series is the code itself, shared by everyone.
            return Coding(
                OUTCOME_CODED, f"{alias.code_system}:{alias.code}", did, rule, rel,
                code_system=alias.code_system, code=alias.code, display=alias.code, evidence=("alias",),
            )
        loinc, evidence = alias.code, ("alias",)
        if unit_text or unit_ucum:
            # The device catalogue says `bloodGlucoses` is 2339-0, a mass
            # concentration; a Honor watch prints mmol/L. Same analyte, same
            # specimen, other property: the unit picks the sibling. Anything
            # short of a clean switch keeps the alias's code, so a person's
            # word is never overridden by a unit that merely disagrees.
            from mirobody.kernel.resolver import get_resolver

            verdict = get_resolver().variant_for_reading(loinc, value_text or None, unit_text or unit_ucum)
            if verdict.outcome == "switched" and verdict.code:
                evidence = ("alias", "unit=switched", f"variant_of={loinc}", f"why={verdict.rejected_reason}")
                loinc = verdict.code
        if side:
            from mirobody.kernel.resolver import get_resolver

            if not get_resolver().side_variant(loinc, side):
                # A confirmed alias names the analyte, not the eye: an `OU`
                # row under the right eye's confirmed `眼轴长度` was coded
                # to the right eye. Asked, as the panel branch below asks.
                return Coding(
                    OUTCOME_NEEDS_INPUT, local, did, rule, rel, reason="side:unstated",
                    evidence=evidence + (f"rejected={loinc}", f"side={side}"),
                )
        loinc, evidence = _on_side(loinc, side, evidence)
        return _coded(loinc, did, rule, rel, local, value_kind, value_num, unit_ucum, evidence, unit_text)

    from mirobody.kernel.resolver import get_resolver, resolve_reading

    scoped = panel_code(panel_text, name_key)
    stated = printed_side(name_text)
    if scoped is None and stated.side:
        # `K1 OS` under `角膜曲率值`: the panel lists `K1`, and the side the
        # name states is the one an `OS` heading would have lent it.
        scoped = panel_code(panel_text, fold_name_key(stated.rest))
    if scoped is not None:
        panel, loinc = scoped
        side = side or stated.side
        rule = f"{RULE_PANEL}:{panel}"
        did = decision_id(name_key, unit_part, value_kind, rel, rule, side)
        evidence = (f"panel={panel}",)
        if unit_text or unit_ucum:
            # The unit is checked as the resolver checks its own answer: it
            # may pick a sibling of the same measurement, and a unit no
            # sibling carries is a conflict a person settles, never this
            # row's code. `RV5 18 mm` is the paper's millimetres, not the
            # millivolts of 9995-2. The value's kind is `_coded`'s scale gate.
            verdict = get_resolver().variant_for_reading(loinc, None, unit_text or unit_ucum)
            if verdict.outcome == "axis-conflict":
                return Coding(
                    OUTCOME_NEEDS_INPUT, local, did, rule, rel, reason="unit:conflict",
                    evidence=evidence + (f"why={verdict.rejected_reason}",),
                )
            if verdict.outcome == "switched" and verdict.code:
                evidence += ("unit=switched", f"variant_of={loinc}")
                loinc = verdict.code
        if not get_resolver().side_variant(loinc, side):
            # An eye biometer's row names the right eye's code, because LOINC
            # has `K1` only per eye. With no OD or OS over the column, or a
            # side LOINC has no code for (`OU`), the reading is one eye's and
            # the heading does not say which: never the right eye by default.
            return Coding(
                OUTCOME_NEEDS_INPUT, local, did, rule, rel, reason="side:unstated",
                evidence=evidence + (f"rejected={loinc}",) + ((f"side={side}",) if side else ()),
            )
        loinc, evidence = _on_side(loinc, side, evidence)
        return _coded(loinc, did, rule, rel, local, value_kind, value_num, unit_ucum, evidence, unit_text)

    hit = resolve_reading(name_text, value_text or None, unit_text or unit_ucum or None, side=side)
    evidence = (
        f"term={name_text}", f"method={hit.method}", f"candidates={hit.candidates}",
        "axes=" + ",".join(hit.evidence), f"unit_recognized={hit.unit_recognized}",
    ) + ((f"side={side}",) if side else ())
    did = decision_id(name_key, unit_part, value_kind, rel, RULE_ENGINE, side)
    if hit.method == "refused" and hit.reason_kind == "not_reading":
        # `Name` reached 19132-0, Mother's name: a code about someone else,
        # kept as `rejected_code`. Closed like a category word, not the
        # question a unit conflict asks, which the branch below would make
        # of any refusal that carries a rejected code.
        rejected = (f"rejected={hit.rejected_code}",) if hit.rejected_code else ()
        return Coding(OUTCOME_REFUSED, local, did, RULE_ENGINE, rel, reason="engine:refused",
                      evidence=evidence + rejected)
    if hit.reason_kind == "side":
        # `眼轴长度` with no OD or OS anywhere near it: LOINC has the right
        # eye's code and the left eye's and no other, and the reading is one
        # of them. A person can say which; the code is never guessed (#449).
        return Coding(
            OUTCOME_NEEDS_INPUT, local, did, RULE_ENGINE, rel, reason="side:unstated",
            evidence=evidence + (f"rejected={hit.rejected_code}", f"why={hit.rejected_reason}"),
        )
    if hit.reason_kind == "uncoded":
        # `HPV 81`: a real measurement LOINC has no code for. Nobody can pick
        # one, so it is closed, not the open question `name:ambiguous` asks.
        return Coding(OUTCOME_REFUSED, local, did, RULE_ENGINE, rel, reason="engine:uncoded",
                      evidence=evidence + (f"why={hit.rejected_reason}",))
    if hit.rejected_code and not hit.loinc:
        # The name reached a code and the printed unit, or the value
        # (`白色念珠菌 检出` is a swab finding, not an allergen IgE), contradicts
        # it: one of the two was read wrong, and a person can say which. Not a
        # refusal (that is a decision never to answer) and never the
        # contradicted code.
        reason = "value:conflict" if hit.reason_kind == "value_conflict" else "unit:conflict"
        return Coding(
            OUTCOME_NEEDS_INPUT, local, did, RULE_ENGINE, rel, reason=reason,
            evidence=evidence + (f"rejected={hit.rejected_code}", f"why={hit.rejected_reason}"),
        )
    if hit.method == "refused" and hit.rejected_reason:
        # "Plateletcrit (PCT)": the name and its parenthetical resolve to two
        # analytes and the resolver will not pick by position. A person can,
        # so this is an open question, not the closed refusal a category
        # word ("血脂") gets.
        return Coding(
            OUTCOME_NEEDS_INPUT, local, did, RULE_ENGINE, rel, reason="name:ambiguous",
            evidence=evidence + (f"why={hit.rejected_reason}",),
        )
    if hit.method == "refused":
        return Coding(OUTCOME_REFUSED, local, did, RULE_ENGINE, rel, reason="engine:refused", evidence=evidence)
    if not hit.resolved or not hit.loinc:
        return Coding(OUTCOME_NEEDS_INPUT, local, did, RULE_ENGINE, rel, reason="engine:no-match", evidence=evidence)
    if hit.method != "lexical":
        return Coding(OUTCOME_NEEDS_INPUT, local, did, RULE_ENGINE, rel, reason=f"engine:untrusted:{hit.method}", evidence=evidence)
    return _coded(hit.loinc, did, RULE_ENGINE, rel, local, value_kind, value_num, unit_ucum,
                  evidence + (f"canonical={hit.canonical}",), unit_text)


def _on_side(loinc: str, side: str, evidence: tuple[str, ...]) -> tuple[str, tuple[str, ...]]:
    """`loinc` moved to the heading's side when the bundle has that side's
    code; unchanged otherwise. A confirmed alias names the analyte, as it
    does for the unit: one confirmed on the right eye's `Comp. AL` still
    codes the left eye's to the left eye."""
    if not side:
        return loinc, evidence
    from mirobody.kernel.resolver import get_resolver

    moved = get_resolver().side_variant(loinc, side)
    if moved and moved != loinc:
        return moved, evidence + (f"side={side}", f"side_of={loinc}")
    return loinc, evidence + (f"side={side}",)


def _coded(
    loinc: str,
    did: str,
    rule: str,
    rel: str,
    local: str,
    value_kind: str,
    value_num: float | None,
    unit_ucum: str,
    evidence: tuple[str, ...],
    unit_text: str,
) -> Coding:
    found = axes_for(loinc)
    if found is None:
        return Coding(OUTCOME_NEEDS_INPUT, local, did, rule, rel, reason=f"axes:unknown-code:{loinc}", evidence=evidence)
    axes, display = found
    admissible = _SCALES.get(value_kind)
    if value_kind != KIND_ABSENT and admissible is not None and axes.scale and axes.scale not in admissible:
        return Coding(
            OUTCOME_NEEDS_INPUT, local, did, rule, rel,
            reason=f"scale:{value_kind}-vs-{axes.scale}", evidence=evidence + (f"candidate={loinc}",),
        )
    if value_kind == KIND_QUANTITY and not unit_ucum:
        # A confirmed analyte does not supply its missing unit: FPG 4.76
        # entered the standard series with NULL canonical value, then AVG
        # silently omitted it alongside mmol/L readings (PR145 review).
        from mirobody.kernel.resolver import get_resolver

        siblings = get_resolver().unit_variants(loinc)
        if siblings:
            return Coding(
                OUTCOME_NEEDS_INPUT, local, did, rule, rel,
                reason="unit:unrecognized" if unit_text else "unit:missing",
                evidence=evidence + (f"candidate={loinc}", "variants=" + ",".join(siblings)),
            )
    canonical_value = canonical_unit = None
    if value_kind == KIND_QUANTITY and value_num is not None and unit_ucum:
        folded = units.canonicalize(value_num, unit_ucum, loinc_code=loinc)
        canonical_value, canonical_unit = folded.value, folded.unit
    return Coding(
        OUTCOME_CODED, series_id(axes), did, rule, rel,
        code_system=LOINC_SYSTEM, code=loinc, display=display, axes=axes,
        value_canonical=canonical_value, unit_canonical=canonical_unit, evidence=evidence,
    )


__all__ = [
    "RULE_ALIAS", "RULE_ENGINE", "axes_for", "code", "decision_id", "device_reading_units",
    "loinc_units", "release", "series_of",
]
