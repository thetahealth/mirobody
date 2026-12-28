"""Lexical indicator-name resolution against the shipped LOINC bundle.

Offline and key-free: `resolve` answers a name, `resolve_reading` a
measurement (the unit picks the LOINC PROPERTY), and a term the tables do not
hold comes back unresolved rather than guessed.

    from mirobody import resolve

    resolve("血红蛋白").loinc          # -> "718-7", no key, no network

What answers a term:

* **The bundle** (:mod:`.bundle`): a multilingual alias index of LOINC's own
  designations, the long name of every code the cut keeps, a per-row
  commonness prior, and the LOINC axis table each posting row is. Plus
  ``res/loinc/resolver_overrides.tsv``, hand-written corrections for terms the
  index gets wrong (measured by ``test_engine_coverage.py``).
* **The surface algebra** (:mod:`.lexical`, :mod:`.zh_fold`) that turns what a
  report printed into the keys the index was folded with, and :mod:`.units`
  and :mod:`.value_scale`, which let a reading's unit and value rule out codes
  of the wrong property or scale.
* **Not** an embedding pipeline. A term that misses here returns
  ``unresolved``, not a guess. 1.4.x shipped an opt-in semantic tier behind a
  matrix that was never published; measured in both a wheel and a source tree,
  it loaded nothing and answered nothing, so 1.5.0 removed it.

The candidate picker is a heuristic: commonness prior, then a preference for
plain Serum/Plasma/Blood variants over cord/capillary specials. It gives one
default answer; ``candidates`` carries the match count so callers can tell
when a term was ambiguous.
"""

from __future__ import annotations

import io
import logging
import re
from collections.abc import Iterable, Iterator
from itertools import chain
from dataclasses import dataclass, replace
from functools import cache, lru_cache
from typing import TYPE_CHECKING

from .bundle import (
    AXIS_ANALYTE as _ANALYTE,
    AXIS_CLASS as _CLASS,
    AXIS_CODE as _CODE,
    AXIS_COMPONENT as _COMPONENT,
    AXIS_LCN as _LCN,
    AXIS_PROPERTY as _PROPERTY,
    AXIS_SYSTEM as _SYSTEM,
    AXIS_TIME as _TIME,
    BUNDLE_PATH as _BUNDLE,
    bundle_version,
    load_alias_sources,
    load_axis,
    read_members,
)
from ._strtab import StringTable
from .zh_fold import fold_to_hans
from .lexical import (
    SIDE_LEFT, SIDE_RIGHT, SPECIMEN_SYSTEMS, antibody_class, fold_ocr_immunoglobulin, fold_plural, hpv_genotype,
    index_fold, is_component_suffix, join_cjk_spaces, measure_stems, measure_synonyms, printed_side, says_antibody, split_camel,
    split_measure_ending, split_specimen_prefix, split_specimen_suffix, split_trailing_hyphen,
    split_timing, split_trailing_latin, split_trailing_parenthetical,
    split_trailing_space_acronym, says_testing, strip_report_marks, surface_variants, Timing, word_tokens,
)

if TYPE_CHECKING:  # `_posting` names np.ndarray in its annotation; numpy itself
    import numpy as np  # is imported lazily so `import mirobody.kernel.resolver` stays cheap

logger = logging.getLogger(__name__)


#: Everything `OfflineResolver.__init__` reads, fetched in one tar pass. The
#: axis field positions live in `bundle` beside the loader.
_RUNTIME_MEMBERS = (
    "alias_keys.bin", "alias_index.npz",
    "corpus_names.bin", "corpus_names.npz",
    "axis_fields.bin", "axis_index.npz",
    "loinc_rank_bonus.npy",
)

# Sentinel targets in resolver_overrides.tsv: a deliberate non-answer, and
# its `reason_kind`. One `!unresolved` used to cover all four, so `KET` (one
# test whose abbreviation names three) and `发烧` (a symptom) were both told
# they were "a category or several tests in one name".
_BLOCK_KINDS = {
    "!category": "category",
    "!condition": "condition",
    "!ambiguous": "ambiguous",
    "!uncoded": "uncoded",
    "!not_reading": "not_reading",
}

# Codes whose axes say they are about someone or something else: a name,
# address, telephone or link; the room, the community's air, the clinician;
# which device took a reading (device SYSTEM, Type or ID PROPERTY). Report
# chrome reached them by its words: `Name` 19132-0 Mother's name, `室温`
# 60832-3 Room temperature, `仪器` 41960-6 the type of an HbA1c device. Other
# device properties stay answerable (a culture of an implanted device is the
# person's result), as does an `[Identifier]` on a specimen (an APOE allele).
_NOT_OF_THE_PERSON_PROPERTIES = frozenset({"Pn", "Addr", "Tele", "EmailAddr", "URI"})
_NOT_OF_THE_PERSON_SYSTEMS = frozenset({"Room", "^Community", "Provider"})
_DEVICE_METADATA_PROPERTIES = frozenset({"Type", "ID"})

# A printed name that asks for the predicted (reference) value itself, which
# `_switch_from_predicted` then leaves alone. `推算` is LOINC's Chinese for it.
_SAYS_PREDICTED = re.compile(r"pred|预计|预测|推算", re.I)

# Printed names with two established meanings. The raw index can favor
# either one or even a third test, so `resolve_reading` checks the measurement.
_MAP_BY_UNIT = {"mm[Hg]": "8478-0", "cm[H2O]": "20056-8"}
_PLASMA_RENIN_ACTIVITY = "2915-7"
# A name that says the activity assay was run. Plain `Renin` does not: direct
# renin is printed under it in pg/mL or mIU/L, and the unit picks that code.
_SAYS_RENIN_ACTIVITY = re.compile(r"activity|活性|(?<![A-Za-z])PRA(?![A-Za-z])", re.I)
_MAP_PRA_TIES = ("map", "pra")
# Words in a name printed beside MAP that say which pressure it is.
_MAP_BY_NAME = (
    ("20056-8", re.compile(r"airway|ventilat|气道|呼吸", re.I)),
    ("8478-0", re.compile(r"arter|blood|动脉|血压", re.I)),
)

_KNOWN_TIES: dict[str, tuple[str, str]] = {
    "pct": ("33959-8", "51637-7"),  # Procalcitonin, Plateletcrit
    # #357: `TLC` answered taurolithocholate; a blood count means leukocytes
    # (10*9/L), a lung-function report total lung capacity (L). `TCT` answered
    # a thrombin-time interpretation; a cervical cytology result is text, a
    # thrombin clotting time is seconds.
    "tlc": ("26464-8", "19862-2"),  # Leukocytes, Total lung capacity
    "tct": ("19762-4", "3243-3"),  # Cervical cytology categories, Thrombin time
    # A bare `Body fat` is a scale's percentage (27.8 %) or its mass
    # (21.2 kg); the name alone resolved to nothing.
    "body fat": ("41982-0", "73708-0"),  # Percentage of body fat, Body fat mass
    "体脂": ("41982-0", "73708-0"),
    # A Chinese report prints `PBG` for postprandial blood glucose; elsewhere
    # it is porphobilinogen, a urine test. Row order answered 12916-3,
    # porphobilinogen SYNTHASE, which is neither, and `餐后血糖(PBG)` refused
    # because its two halves then disagreed. Both are concentrations, in mass
    # or in moles, so no unit separates them: a bare `PBG` stays refused with
    # any unit, and a name printed beside it decides.
    "pbg": ("16915-1", "2811-8"),  # Glucose post meal, Porphobilinogen in Urine
    "map": (_MAP_BY_UNIT["mm[Hg]"], _MAP_BY_UNIT["cm[H2O]"]),  # Arterial, airway pressure
    "pra": (_PLASMA_RENIN_ACTIVITY, "34960-5"),  # Plasma renin activity, panel reactive HLA antibody
}


# A chemical symbol glued to its element's name, read only against the stem
# (`_resolve_seam`): symbol, casefolded -> the analyte `_analyte_of` gives.
_ELEMENT_SYMBOLS: dict[str, str] = {
    "k": "potassium", "na": "sodium", "cl": "chloride", "p": "phosphate",
    "ca": "calcium", "mg": "magnesium", "fe": "iron", "zn": "zinc",
    "cu": "copper", "pb": "lead", "se": "selenium", "li": "lithium",
}

# R3-lite. SYSTEM axis values that name a specimen obtained ONLY by a
# dedicated, invasive procedure (lumbar puncture, amniocentesis,
# thoracentesis, paracentesis, arthrocentesis, lavage, pericardiocentesis,
# a skin or marrow biopsy), never assumed the way a venipuncture is. Fixed
# and small: a general abstain-on-unstated-specimen rule was tried and
# reverted (1,418 correct answers lost for 427 catches on the maintained
# eval set, mostly `Urine`/`Isolate`/`Air`/`Ventilator`/`Bld.dot`, none of
# which is here). This rule only SWITCHES to a same-analyte sibling.
_PROCEDURE_SYSTEMS = frozenset({
    "CSF", "Amnio fld", "Plr fld", "Periton fld", "Synv fld", "Body fld",
    "BAL", "Pericard fld", "Fibroblasts", "Tiss", "Bone mar",
})
# The switch target: the ordinary venipuncture a lab report's whole
# vocabulary already assumes, smaller than R3's reverted person-level set
# (no `XXX`/`Arterial system`/compound-building). `PPP` is the one
# addition: centrifuged from the SAME draw, not a second procedure, and
# where D-dimer's own plasma code lives -- without it the switch lands on
# a METHOD-qualified `Bld` row, a narrower claim than the bare term makes.
_PERSON_LEVEL_SYSTEMS_LITE = frozenset({"Bld", "BldV", "BldA", "BldC", "Ser", "Plas", "Ser/Plas", "PPP"})

# Generic axis-SYSTEM words that name no specimen by themselves (a side, a
# donor, a comparison group): excluded so "left"/"control" in a term is
# never mistaken for stating the organ or fluid that carries it.
_SYSTEM_WORD_STOPWORDS = frozenset({
    "left", "right", "upper", "lower", "interest", "region", "specimen",
    "system", "device", "donor", "patient", "fetus", "control", "normal",
    "mother", "father", "newborn", "the",
})
_SYSTEM_WORD_SPLIT = re.compile(r"[^a-zA-Z]+")

# A term (or its curated alias TARGET) names one of `_PROCEDURE_SYSTEMS` in
# a word the axis table's own abbreviated SYSTEM text does not share:
# Chinese, or English natural language for a LOINC abbreviation written in
# lab jargon. Scoped to the eleven systems above, not every specimen in
# LOINC -- R3's full table (`尿`, `breath`, `stone`, ...) answered for
# systems this rule never touches.
_SPECIMEN_SYNONYMS: dict[str, tuple[str, ...]] = {
    "脑脊液": ("csf",),
    "cerebrospinal": ("csf",),
    "羊水": ("amnio",),
    "amniotic": ("amnio",),
    "胸水": ("plr", "pleural"),
    "胸腔积液": ("plr", "pleural"),
    "pleural": ("plr",),
    "腹水": ("periton", "peritoneal"),
    "腹腔积液": ("periton", "peritoneal"),
    "peritoneal": ("periton",),
    "滑液": ("synv", "synovial"),
    "关节液": ("synv", "synovial"),
    "synovial": ("synv",),
    "体液": ("body",),
    "肺泡灌洗液": ("bal",),
    "支气管肺泡灌洗液": ("bal",),
    "bronchoalveolar": ("bal",),
    "心包积液": ("pericard",),
    "pericardial": ("pericard",),
    "成纤维细胞": ("fibroblasts",),
    "fibroblast": ("fibroblasts",),
    "组织": ("tiss",),
    "tissue": ("tiss",),
    "骨髓": ("bone mar", "marrow"),
    "marrow": ("bone mar",),
}

# Prefer the everyday specimen variants when the commonness prior ties. Bytes,
# not str: `_pick` matches these against slices of the corpus-name blob, so
# decoding is paid only for the row that wins.
_PLAIN_SPECIMEN = re.compile(rb"in (Serum or Plasma|Blood)\b", re.I)
_SPECIAL_SPECIMEN = re.compile(rb"\b(cord|capillary|venous|arterial|dialysis)\b", re.I)
# A cell's RESPONSE to the named substance, not the substance or an antibody
# to it: histamine release (`ambrosia elatior basophil bound ab`), leukotriene
# release, lymphocyte proliferation. They are drawn as whole blood because
# they need live cells, so the everyday-specimen bonus above lifted them over
# the serum IgE: `豚草` and `牛肉` answered histamine release tests and
# `白色念珠菌` a lymphocyte stimulation assay. Matched on COMPONENT.
_CELL_RESPONSE = re.compile(rb"basophil bound ab|leukotriene release|^lymphocyte proliferation")
# A fetal ORGAN's measurement (SYSTEM `Kidney.left^Fetus`), kept behind the
# person's own when the name does not say fetal: `左肾` answered a fetal
# kidney's hilum-cortex diameter (11825-7) once obstetric ultrasound joined
# the bundle (#449). The fetus as a whole (`^Fetus`: a neural tube defect
# risk, a heart rate) is what such a name means, and keeps its rank.
_FETAL_KEY = re.compile(r"胎|\bf(o)?etal\b|\bfetus\b|плод", re.I)

# The side of the body in a SYSTEM (`Eye.right`, `Kidney.left^Fetus`,
# `Upper extremity.bilateral`): the part before it, and the side.
_SIDED_SYSTEM = re.compile(r"^(?P<base>.*?)\.(?P<side>left|right|bilateral)(?P<rest>(?:\.[^^]*)?(?:\^.*)?)$", re.I)
_OPPOSITE = {SIDE_LEFT: SIDE_RIGHT, SIDE_RIGHT: SIDE_LEFT}
# Structures whose left and right are two different things rather than one
# thing twice: a bare `EF` is the left ventricle's by convention, so a name
# that states no side is not refused on them, and a heading's side does not
# move them.
_UNPAIRED_SYSTEMS = ("Heart",)
# What `_find_seam` leaves at the edge of a half: the stem of `Axial length -
# AL` is `Axial length -`, of `Axial length, AL` `Axial length,`.
_EDGE_MARKS = re.compile(r"^[\W_]+|[\W_]+$")


def _system_side(system: str) -> tuple[str, str]:
    """`(base, side)` of a SYSTEM: `("Eye", "right")` for `Eye.right`, the
    SYSTEM itself and "" when it names no side."""
    m = _SIDED_SYSTEM.match(system)
    return (m["base"] + m["rest"], m["side"].lower()) if m else (system, "")


# An immunoassay's role: whether the test looks for the antigen or for the
# antibody against it. A hyphen split whose missing half names a role keeps
# the other half's answer only when that answer's COMPONENT names the same
# role: `HBs` alone is an index key for the surface ANTIBODY, so `HBs-Ag`
# has no answer of its own, while `Thyroglobulin Antibody-Ab` agrees with
# itself (#322). `Anti` is a prefix, not a role tail: `Anti-dsDNA` and
# `Anti-SSA` answer through their label as before.
_ROLE_WORD = {
    "ag": "ag", "antigen": "ag", "抗原": "ag",
    "ab": "ab", "antibody": "ab", "antibodies": "ab", "抗体": "ab",
}
_COMPONENT_ROLE = {"ag": re.compile(r"\bag\b|antigen", re.I), "ab": re.compile(r"\bab\b|antibod", re.I)}

# A role word that is another name's initials, by the COMPONENT of the name
# before its bracket: `阴离子间隙（AG）` is the anion gap. Only these: every
# other bracket is read as the role it spells, as `CMV(AB)` is `CMV(Ab)` and
# `HBs(AG)` is `HBs(Ag)`. In any case: `name_key` casefolds, so
# `阴离子间隙(Ag)` shares the decision of `阴离子间隙（AG）`, and asked where
# that one answered the anion gap.
_ROLE_LOOKALIKE = {"ag": re.compile(r"^anion gap\b")}

# What a name that says `抗体`/`antibody` may land on: a COMPONENT that is an
# antibody (`treponema pallidum ab`, `cow milk ab.ige`, `blood group antibody
# screen`). 130 rows of the LOINC-derived zh aliases drop the word from their
# target (`梅毒螺旋体抗体` -> `Treponema pallidum`), and the index key they
# reach posts the organism itself: a syphilis antibody result was filed as an
# organism detected by immunofluorescence.
_ANTIBODY_COMPONENT = re.compile(rb"\bab\b|antibod")

# Not a combined test (`epstein barr virus nuclear 1 ab.igg & igm`,
# `... ab.igg+ab.igm`, `ehrlichia chaffeensis ab.igg+igm`): one class named
# is one class measured.
_COMBINED = rb"\+ab\.|\+ig[gmaed]|&"
_DRUG_INDUCED = re.compile(rb"\binduced\b")
_NAMES_INDUCER = re.compile(r"诱导|誘導|依赖|依賴|induced|dependent", re.I)


@cache
def _ig_class_component(ig: str) -> re.Pattern[bytes]:
    """The COMPONENT of an antibody of class `ig` (``"m"``, ``"g4"``):
    `cytomegalovirus ab.igm`, `rheumatoid factor.igm`. No ratio either
    (`cow milk ab.ige/ige`): this is what a name that only states the class
    is answered with."""
    return re.compile(rb"^(?!.*(?:" + _COMBINED + rb"|/)).*\.ig" + re.escape(ig.encode()) + rb"\b")


@cache
def _ig_class_named(ig: str) -> re.Pattern[bytes]:
    """A COMPONENT that names class `ig` as a word of its own, so a name
    stating the class agrees with the code it reached: an antibody of the
    class, the immunoglobulin itself (`ige.total`, `Иммуноглобулин Е (IgE)`),
    an antibody AGAINST it (`iga ab`, LOINC's Chinese `IgA 抗体`), what
    carries it (`spermatozoa igg binding location`), or a ratio whose other
    side names no class (`spermatozoa ab.igg/spermatozoa`, the share of
    sperm carrying IgG, the code's own long name)."""
    return re.compile(
        rb"^(?!.*(?:" + _COMBINED + rb"|/.*(?<![a-z])ig[gmaed]\b))(?:.*[\s.])?ig" + re.escape(ig.encode()) + rb"\b"
    )


# The units an allergen-specific IgE is printed in: IU/mL, kIU/L, kU/L and
# the ImmunoCAP kUA/L, all one scale (the WHO IgE standard). A food IgG
# (`食物不耐受`) prints U/mL or mg/L, never these. Compared as `normalize_unit`
# writes them, because that is the unit a decision id is keyed by: matched
# as printed, `ｋＵＡ／Ｌ` answered cow milk IgG under the id `kUA/L` had
# answered IgE with. `U/mL` is another unit there and stays out.
_IGE_UCUM = frozenset({"[IU]/mL", "[IU]/L", "k[IU]/L", "kU/L"})
# A spelling the unit engine does not read (`KIU/L`, `iu/ml`) is keyed by its
# letters as `unit_key` folds them, width and a trailing stop included, so it
# is decided by them folded: matched as printed, `ＫＩＵ／Ｌ` answered cow milk
# IgG under the id `KIU/L` had answered IgE with.
_IGE_UNIT = re.compile(r"\s*(?:k?iu|ku?_?a?)\s*/\s*(?:ml|l)[\s:;,.。、]*", re.I)

# A value that says whether an organism was found (`检出`, `未检出`, `可见生长`,
# `not detected`): a culture's or a detection test's, which no serum
# antibody test prints.
_ORGANISM_FOUND = re.compile(r"检出|檢出|生长|生長|^\s*(?:not\s+)?detected\b|growth", re.I)

# Which of a genotype's codes a bare `HPV52` answers when no curated row
# names one (16 and 18 have theirs, #358): the any-specimen NAA code, which is
# what `HPV45`, `HPV51` and `HPV52` already answered, so a series stored before
# this rule keeps its code; else the cervical one; else the commoner.
_HPV_PREFERENCE = (("XXX", "Probe.amp.tar"), ("Cvx", "Probe.amp.tar"))


# A LOINC challenge that names one draw of a series: a time after the load
# (`2h post 75 g glucose po`, `30m post xxx challenge`, `2d post dose
# dexamethasone`) or an ordinal specimen (`3rd specimen post xxx
# challenge`). `post cfst` (fasting), `trough` and `peak` name a state.
_TIMED_CHALLENGE = re.compile(r"\b\d+(?:\.\d+)?[mhd]\b|\b\d+(?:st|nd|rd|th) specimen\b", re.I)
_POST_ACTH = re.compile(r"\s+(?:post|after)\s+ACTH$", re.I)


def _specimen_tokens(system: str) -> frozenset[str]:
    """The specimens a LOINC SYSTEM names: ``Ser/Plas`` is {Ser, Plas}."""
    return frozenset(t for t in re.split(r"[/^+]", system or "") if t)


#: Preparations of ONE venipuncture: whole blood, serum, plasma, and
#: plasma centrifuged for (or stripped of) platelets. `Thrombin time`'s
#: own Interpretation row is axis SYSTEM `Bld`; its Qn sibling's is `PPP`
#: -- the same draw, recorded at a different specimen GRANULARITY, not a
#: different specimen, the way `Ser`/`Ser/Plas` already cross below.
_VENIPUNCTURE_SPECIMENS = frozenset({"Bld", "Ser", "Plas", "PPP", "PRP"})


def _is_venipuncture_draw(system: str) -> bool:
    """Whether every specimen `_specimen_tokens` finds in `system` is one
    of `_VENIPUNCTURE_SPECIMENS`."""
    tokens = _specimen_tokens(system)
    return bool(tokens) and tokens <= _VENIPUNCTURE_SPECIMENS


def _method_identity(method: str) -> str:
    """The identity-bearing prefix of a dotted METHOD qualifier chain, up
    to its SECOND segment. Measured: COMPONENT "coagulation" (133 rows)
    is the one case in the shipped axis table where many rows share a
    COMPONENT that names no real analyte on its own -- PT, aPTT, TT and
    Recalcification time are told apart ONLY by what induced the clot,
    `Coag.tissue factor induced`/`Coag.surface induced`/`Coag.thrombin
    induced`/`Coag.calcium ion induced` -- so `variant_for_reading`'s
    sibling search must not cross between them on COMPONENT alone. A
    method under two segments (plain, or a bare technique like `IFCC` or
    `Automated count`) carries no such chain and returns `""`, matching
    anything, same as an empty one always has: the existing preference
    for a method-LESS sibling (`... by Automated count` is a narrower
    claim than the report supports) is unaffected."""
    if method in _DISPERSION_METHODS:
        return method
    parts = (method or "").split(".")
    return ".".join(parts[:2]) if len(parts) >= 2 else ""


#: RDW-SD (115742-9) and RDW-CV (115741-1) share COMPONENT `erythrocytes` and
#: PROPERTY `DistWidth`; only the METHOD says which statistic was measured, so
#: a unit must not move a reading from one to the other. No other row in the
#: cut carries either method.
_DISPERSION_METHODS = frozenset({"Standard deviation", "Coefficient of variation"})


#: Scales a free-prose value maps to. `scales_for_value` answers (`Nar`, `Doc`)
#: for anything it cannot read as a number, an ordinal or a comparator, so this
#: set is "the value column holds a sentence" rather than a constraint on the
#: analyte. See `_value_scales`.
_NARRATIVE_SCALES = frozenset({"Nar", "Doc"})
#: The five leukocyte types of a differential, as the axis table spells their
#: COMPONENT. Their percentage code is the count component over
#: `/leukocytes`, and nothing else in LOINC pairs that regularly.
_LEUKOCYTE_TYPES = frozenset({"neutrophils", "lymphocytes", "monocytes", "eosinophils", "basophils"})
_FRACTION_PROPERTIES = frozenset({"NFr", "MFr", "VFr", "AFr", "SFr", "CFr"})


def _gate_property(row: tuple) -> str:
    """The PROPERTY the unit gate reads an axis row by. LOINC 2.83 files
    RDW-SD (115742-9) as a `DistWidth` by `Standard deviation` and declares
    fL for it; 2.82 filed it as an entitic volume. A width measured as a
    standard deviation is a volume, so fL admits it, and a percentage, which
    is the CV, does not. It is the only such row in the cut."""
    if row[2] == "DistWidth" and row[5] == "Standard deviation":
        return "EntVol"
    return row[2]


def _value_scales(value: str | None) -> frozenset[str]:
    """The ``SCALE_TYP`` values a reading's value admits; empty when the value
    places no constraint.

    Free prose in the value column (`见报告`, `clear yellow fluid`) is the
    ABSENCE of a measurement, not a claim about the analyte's scale: the
    report wrote a sentence where a result goes. As a constraint it made
    `尿蛋白` + `见报告` an axis-conflict against its own `PrThr/Ord` code; as
    evidence it claimed the value had confirmed a scale.
    """
    from .value_scale import scales_for_value

    scales = scales_for_value(value) or frozenset()
    return frozenset() if scales <= _NARRATIVE_SCALES else scales


@dataclass(frozen=True)
class Resolution:
    """One resolved indicator name."""

    term: str                       # the input, as given
    canonical: str = ""             # LONG_COMMON_NAME of the answer
    loinc: str = ""                 # LOINC_NUM of the answer
    candidates: int = 0             # how many corpus rows matched the alias
    resolved: bool = False
    #: How the answer was reached, or why there is none. ``"lexical"`` from the
    #: shipped vocabularies is the only kind :func:`resolve` returns;
    #: ``"refused"`` is a decision not to answer (a panel name, a string naming
    #: two tests) and unlike ``""`` must not be overturned by a second opinion.
    #: A caller using a code as an IDENTITY accepts only ``"lexical"``.
    method: str = ""
    #: Always 0.0: it held the cosine of the semantic tier, which 1.5.0 removed,
    #: and nothing lexical scores an answer.
    score: float = 0.0

    #: Which axes corroborated this answer, in order: ``("name",)`` the alias
    #: table alone, ``("name", "property")`` the printed unit agreed with or
    #: selected the code, ``("name", "property", "scale")`` the value's kind
    #: too. A unit that confirmed the code, one that did not parse and no unit
    #: at all used to give byte-identical results; this is how they differ.
    evidence: tuple[str, ...] = ()
    #: ``True``/``False`` when a unit was printed and did/does not normalize to
    #: UCUM; ``None`` when the reading carried no unit at all. A `False` here is
    #: the caller's signal that `loinc` rests on the name alone, and is usually
    #: a gap in our unit tables rather than a fault in the report.
    unit_recognized: bool | None = None
    #: PROPERTY, SCALE, SYSTEM of `loinc`, so a caller can judge the answer
    #: without a second lookup. Empty when there is no code.
    axes: tuple[str, str, str] = ("", "", "")
    #: A code that WAS reachable from the name but was set aside, and why. Never
    #: an identity; it is shown so the decision is auditable and so a wrong
    #: alias row can be found from the outside. `hemoglobin 14 %` carries
    #: `rejected_code="718-7"` (a mass concentration, for a reading printed as
    #: a percentage) and no code; `neutrophils 62 %` carries `751-8` (the
    #: count the name alone gave) beside the ratio code the unit selected.
    rejected_code: str = ""
    rejected_reason: str = ""
    #: The two codes a name-only disagreement found (stem's, then label's),
    #: for `resolve_reading` to arbitrate with the measurement (#306):
    #: `肌酐(Cre)` names creatinine and a carbapenem-resistant culture by
    #: name alone, and only a unit or a value's kind can say which one the
    #: report meant. Empty unless `method == "refused"` for exactly this
    #: reason; `rejected_reason` already says so in prose, this is the same
    #: fact in a field a caller can act on without parsing text.
    ambiguous: tuple[str, str] = ()
    #: Why there is no code, as a word a caller can branch on: ``category``
    #: (ask for one test), ``condition`` (code it with `standardize_complaint`),
    #: ``ambiguous`` (a unit or the report's section decides), ``uncoded`` (a
    #: real measurement LOINC has no code for), ``timing`` (no code carries
    #: that draw), ``not_reading``, ``unit_conflict``, ``value_conflict`` (an
    #: organism found against an allergen antibody), ``side`` (one code per
    #: side, and no side printed or none to move to). Empty on an answer and
    #: on a plain miss; `unresolved_kind` names the miss ``unknown``.
    reason_kind: str = ""
    #: ``True`` when an alias row (`resolver_overrides.tsv`, `aliases_src/`,
    #: whose `zh.tsv` is LOINC's own Chinese names) named the term and the
    #: index matched its target; ``False`` when the index matched the printed
    #: words, a variant or a stem, a surface string shared with other rows:
    #: how `Fever` reached 85730-0 (Fever in Mother). Of the 1,633 ICPC-3
    #: symptom surfaces, only `temperature`, `fit` and `尿糖` reach a code by
    #: an alias row with a value that agrees. `_lookup` decides it, a route
    #: answering through a lookup carries it, any other leaves ``False``.
    curated: bool = False

    @property
    def code(self) -> str:
        return self.loinc


@dataclass(frozen=True)
class UnitVerdict:
    """What a reading's printed unit and value said about a candidate code.

    `variant_for_reading` used to return a bare code, which collapsed four
    outcomes into one string: agreement, a switch, a unit that did not parse,
    and a unit that CONTRADICTED the code. The last is the dangerous one and
    was indistinguishable from the first.
    """

    #: The code to use. Empty only on ``"axis-conflict"``, where every reachable
    #: code disagrees with what the report printed.
    code: str
    #: ``no-signal``: neither a usable unit nor a value whose kind constrains
    #: SCALE. ``agreed``: the name's code satisfies unit and value.
    #: ``switched``: a sibling of the same analyte matches; `code` is it.
    #: ``unit-unrecognized``: a unit was printed and is not in our UCUM tables;
    #: the name-only code is returned (our gap, not the report's) but
    #: `evidence` will not claim the unit corroborated it. ``axis-conflict``:
    #: the unit parsed and no code of this analyte carries that property or
    #: scale; the name and the unit describe different measurements.
    outcome: str
    unit_ucum: str = ""
    axes: tuple[str, str, str] = ("", "", "")
    rejected_code: str = ""
    rejected_reason: str = ""


def _known_tie_key(term: str) -> str:
    key = index_fold(term)
    if key in _KNOWN_TIES:
        return key
    # Lookup tokenizes `PRA:` to `pra`. Other ties can carry a measurement
    # in their punctuation, as in the curated `Body Fat (%)`.
    key = " ".join(word_tokens(term))
    return key if key in _MAP_PRA_TIES else ""


def _map_code_by_name(name: str) -> str:
    """The MAP reading a name printed beside the abbreviation points at."""
    return next((code for code, words in _MAP_BY_NAME if words.search(name)), "")


def _tie_refusal(term: str, key: str) -> Resolution:
    code, tied = _KNOWN_TIES[key]
    return Resolution(
        term=term,
        method="refused",
        ambiguous=(code, tied),
        reason_kind="ambiguous",
        # PBG's pair shares units, so it needs the full name.
        rejected_reason=(
            f"{term!r} names {code} or {tied}; a unit only one of them takes, "
            "or the full name, says which"
        ),
    )


class OfflineResolver:
    """Lexical indicator-name resolution against the shipped bundles.

    Construction is one pass over the bundle, a few tenths of a second. Use
    :func:`get_resolver` for the cached singleton.

    It took 1.09 s and 514 MB when the artifacts were a pickled object array
    and two CSVs: reading those allocates ~1.6 million `str` for tables that
    answer a few hundred lookups per call. Storage shape, not data volume
    (77 MB of text either way). They are byte blobs plus offset arrays
    now, cut by `standardize_build/build_bundle.py`, and nothing allocates per
    entry: `_posting` bisects the alias blob, `_pick` matches regexes against
    slices of the corpus-name blob, and only the winning row is decoded.
    """

    def __init__(self) -> None:
        import numpy as np

        self._normalize = index_fold
        blobs = read_members(_RUNTIME_MEMBERS, bundle_path=_BUNDLE)

        self._alias, alias_idx = self._table(blobs, "alias_keys.bin", "alias_index.npz")
        self._alias_off = alias_idx["offsets"]
        self._alias_rows = alias_idx["rows"]

        self._names, _ = self._table(blobs, "corpus_names.bin", "corpus_names.npz")

        rank_raw = blobs.get("loinc_rank_bonus.npy")
        self._rank = (
            np.load(io.BytesIO(rank_raw))
            if rank_raw is not None
            else np.zeros(len(self._names), dtype=np.float32)
        )

        self._axis, self._order_code, _by_name = load_axis(bundle_path=_BUNDLE, members=blobs)
        self._by_component: dict[bytes, list[int]] | None = None

        # term -> a target the index resolves, from two sources in precedence
        # order (`bundle.alias_source_files` has the ordering rule):
        #   1. res/loinc/resolver_overrides.tsv, whose targets are index keys.
        #   2. res/loinc/aliases_src/*.tsv: zh.tsv and the curated corrections,
        #      ~23k terms since 1.5.0 dropped ja and the five machine-derived
        #      files. Their targets are phrases written for the 1.4.x index
        #      build, so they resolve only sometimes; hence (1).
        self._system_values: set[str] | None = None
        self._system_keys: set[str] | None = None
        self._src = load_alias_sources(fold=index_fold)

        version = bundle_version() or "unversioned"
        logger.info(
            "OfflineResolver ready: %d aliases, %d corpus names, %d LOINC axis rows (corpus %s)",
            len(self._alias), len(self._names), len(self._axis), version,
        )

    @staticmethod
    def _table(blobs: dict[str, bytes], blob_member: str, index_member: str) -> tuple[StringTable, dict[str, np.ndarray]]:
        """Load one blob member plus its offset/order arrays.

        The blob is a plain tar member and arrives as `bytes` in one
        allocation. Inside the .npz it would cost more than twice its size
        resident: `np.load` decompresses to an ndarray, `.tobytes()` copies
        it, and the allocator keeps both arenas (75 MB versus 2 MB, measured
        on a 30 MB alias blob), so offsets go in an .npz and the text does not.
        """
        import numpy as np

        blob = blobs.get(blob_member)
        index = blobs.get(index_member)
        if blob is None or index is None:
            raise RuntimeError(
                f"{blob_member} / {index_member} not found in {_BUNDLE}. Run "
                "`git lfs pull` for the data bundles; if the bundle predates "
                "1.3.0, rebuild the runtime index with "
                "`python -m standardize_build.build_bundle --loinc <release>`."
            )
        with np.load(io.BytesIO(index)) as z:
            arrays = {k: z[k] for k in z.files}
        # Two members, two names for the same thing: the corpus-name index
        # calls it `off`, the alias index `keys_off` (it also carries the CSR
        # arrays, which the caller keeps).
        offsets = arrays.pop("off", None)
        if offsets is None:
            offsets = arrays.pop("keys_off")
        return StringTable(blob, offsets), arrays

    # -- the axis table --------------------------------------------------------

    def _axis_row(self, row: int) -> tuple[str, str, str, str, str, str, str]:
        """One axis row as the 7-tuple the callers below expect."""
        return self._axis.row(row, 7)

    def _row_for_code(self, code: str) -> int:
        return self._axis.find_field(code.encode("utf-8"), self._order_code, _CODE)

    def _analyte_of(self, code: str) -> str:
        """LOINC_NUM -> folded analyte head, or "" when unknown."""
        row = self._row_for_code(code)
        return self._axis.field(row, _ANALYTE) if row >= 0 else ""

    def _component_of(self, code: str) -> str:
        """LOINC_NUM -> its COMPONENT, folded to lower case, or "" when unknown."""
        row = self._row_for_code(code)
        return self._axis.field_raw(row, _COMPONENT).decode("utf-8") if row >= 0 else ""

    def _challenge_of(self, code: str) -> str:
        """LOINC_NUM -> the challenge after `^` in its COMPONENT (`post CFst`,
        `2H post 75 g glucose PO`), or "" when it has none or is unknown."""
        row = self._row_for_code(code)
        if row < 0:
            return ""
        return self._axis.field_raw(row, _COMPONENT).decode("utf-8").partition("^")[2]

    def _name_for(self, code: str) -> str:
        """code -> LONG_COMMON_NAME, for reporting a switched variant."""
        row = self._row_for_code(code)
        return self._axis.field(row, _LCN) if row >= 0 else ""

    def axes_of(self, code: str) -> tuple[str, str, str, str, str, str, str] | None:
        """`(component, property, scale, system, method, time, long_common_name)`
        of a code in the bundle, or `None`. The public face of the axis
        table, for `mirobody.standardize` to build a series key from.

        TIME_ASPCT arrived with the 1.5.0 cut. Without it a fasting glucose and
        a 2-hour post-load glucose share one key, which is the axis LOINC uses
        to tell them apart."""
        row = self._row_for_code(code)
        if row < 0:
            return None
        _code, component, prop, scale, system, method, lcn = self._axis_row(row)
        return component, prop, scale, system, method, self._axis.field(row, _TIME), lcn

    # -- lookup ----------------------------------------------------------------

    def _posting(self, key: str) -> np.ndarray | None:
        """Corpus rows for one already-folded alias key, or None.

        Bisects the key blob rather than consulting a dict built from it: the
        shipped table is already sorted, and materialising it as Python strings
        plus a dict cost 285 MB (921k keys, 1.4.x) to turn a 0.9 us bisect into
        a 0.02 us hash, inside a `resolve()` that takes tens of microseconds
        either way.
        """
        i = self._alias.find(key.encode("utf-8"))
        if i < 0:
            return None
        return self._alias_rows[self._alias_off[i]:self._alias_off[i + 1]]

    def _candidate_keys(self, term: str) -> Iterator[tuple[str, bool]]:
        """The lookup keys to try, most-specific first, each once.

        The alias-table hop goes FIRST. A row in ``self._src`` is one person's
        statement that one term means one concept; a hit in the big alias index
        is every corpus row sharing a surface string, which ``_pick`` then
        guesses among by commonness.

        Index-first got this wrong: ``血红蛋白`` matches hundreds of index rows,
        of which the commonness prior likes *Hemoglobin A1c* best, so "hemoglobin"
        resolved to a different test entirely. The alias table says
        ``血红蛋白 -> Hemoglobin``. test_engine_coverage.py guards the class.

        Both hops then repeat for each surface variant from
        :func:`mirobody.kernel.lexical.surface_variants`. The bundle normalizer is
        NFKC + casefold and nothing more (it folded the index keys at build
        time), so a full-width ``ＦＢＧ``, an en-dashed ``LDL–C`` and a
        snake_case ``fasting_glucose`` each sat one codepoint away from an
        existing key. snake_case is the convention the platform API documents
        in every ``POST /data`` example. Variants come last, after the term as
        written has missed, so they can only turn a miss into a hit.

        A generator, because `_lookup` stops at the first key that hits and
        the trailing-token test below costs two lookups of its own: built as a
        list, it ran on every call, including the ones the first key answered.

        Each key comes with whether a curated row supplied it
        (`Resolution.curated`).
        """
        seen: set[str] = set()

        def fresh(keys: Iterable[tuple[str, bool]]) -> Iterator[tuple[str, bool]]:
            for key, curated in keys:
                if key not in seen:
                    seen.add(key)
                    yield key, curated

        surfaces = surface_variants(term)
        for surface in surfaces:
            yield from fresh(self._keys_for(self._normalize(surface)))

        # `中性粒细胞比率`: a fraction measure word the index spells `百分比`.
        # Before the stems below, which would drop the word and, with no unit
        # printed, leave the count code.
        for respelled in measure_synonyms(term):
            yield from fresh(self._keys_for(self._normalize(respelled)))
            for stem in measure_stems(respelled):
                yield from fresh(self._keys_for(self._normalize(stem)))

        # "monocyte count", "中性粒细胞计数": the analyte plus the word for how
        # it was counted. The index knows the analyte and the unit then picks
        # its count or fraction code (`variant_for_reading`). Appended last,
        # so it can only turn a miss into a hit.
        for stem in measure_stems(term):
            yield from fresh(self._keys_for(self._normalize(stem)))

    def _is_specimen_token(self, label: str) -> bool:
        """Whether `label` is itself a LOINC SYSTEM axis value -- `CSF`,
        the one that matters, but also `WBC`: LOINC uses leukocytes as the
        SPECIMEN for a handful of cell-derived molecular tests, the same
        three letters #305 needs as the ABBREVIATION of 白细胞/Leukocytes
        itself. One table, two readings, so `_resolve_seam` only treats
        this as a veto when `label` does NOT independently name the
        stem's own analyte -- `白细胞WBC` passes (both sides agree), `Protein
        CSF` does not (CSF carries no code of its own, so nothing to
        agree with, and dropping it would be a guess)."""
        if self._system_keys is None:
            self._system_keys = {self._normalize(system) for system in self._systems()}
        return self._normalize(label) in self._system_keys

    def _systems(self) -> set[str]:
        """Every SYSTEM axis value: the specimens a trailing token could name.

        Built on first use and only ever from the trailing-token test, which
        is itself a cold path in `resolve`: it runs once every key of the
        term as written has missed.
        """
        if self._system_values is None:
            self._system_values = {
                v
                for v in (
                    self._axis.field(i, _SYSTEM) for i in range(len(self._order_code))
                )
                if v
            }
        return self._system_values

    def _states_specimen(self, text: str, system: str) -> bool:
        """Whether `text` names the SPECIMEN `system` draws from -- a word
        from the axis table's own SYSTEM text (`Amnio fld` -> "amnio"), or a
        synonym for it in `_SPECIMEN_SYNONYMS` (R3-lite, #306's own gate on
        switching away from a dedicated-procedure system: a term that
        already says CSF must keep its CSF code, not be switched to a
        serum sibling it never asked for). Checked against both the raw
        input and, when the hit came through an alias, the curated TARGET
        text, so a row whose own name already says "Cerebrospinal Fluid"
        is never switched away from for not repeating the table's own
        abbreviation of it."""
        if not text:
            return False
        folded = self._normalize(text)
        words = {w for w in _SYSTEM_WORD_SPLIT.split(system.lower()) if len(w) >= 3} - _SYSTEM_WORD_STOPWORDS
        if any(word in folded for word in words):
            return True
        # A synonym is a WHOLE TOKEN for ASCII (`ur` must not match "your"
        # or "nurse" as a bare substring), a plain substring for CJK, which
        # has no word boundaries a split would find.
        tokens = set(_SYSTEM_WORD_SPLIT.split(folded))
        system_lower = system.lower()
        for synonym, meanings in _SPECIMEN_SYNONYMS.items():
            matched = synonym in tokens if synonym.isascii() else synonym in folded
            if matched and any(w in system_lower for w in meanings):
                return True
        return False

    def _block_kind(self, term: str) -> str:
        """The `reason_kind` of a deliberate non-answer (a ``!category``,
        ``!condition``, ``!ambiguous``, ``!uncoded`` or ``!not_reading``
        target in resolver_overrides.tsv) when ANY surface variant of the term
        is one; ``""`` when none is.

        Every variant, not only the term as written: variant lookup is a new
        route into the index, so a block that knew one spelling would simply be
        walked around. ``lipid_panel`` must refuse because ``lipid panel`` does,
        and it only does because the check flattens too.

        Found the hard way on blood pressure, which is no longer blocked (it has
        a panel code, see resolver_overrides.tsv): ``blood_pressure`` skipped
        the block written for ``blood pressure``, tokenized to it anyway, hit
        183 index rows and came back 8462-4, the DIASTOLIC code. Same back door,
        and the terms still on the block list use the same spellings.
        """
        for surface in surface_variants(term):
            kind = _BLOCK_KINDS.get(self._src.get(self._normalize(surface)) or "")
            if kind:
                return kind
        return ""

    def _keys_for(self, norm: str) -> list[tuple[str, bool]]:
        """Alias-table hop then the raw key, for one already-normalized term,
        each paired with whether a curated row supplied it.

        No keys at all for a blocked term. `resolve` refuses a blocked term
        as written, but the stems derived from it come here without that
        check, and the raw key of a category word reaches some narrow assay:
        `电解质计数` answered an electrolytes panel and `Stool OB` a
        budgerigar-droppings IgE, while `电解质` and `Stool` refuse.
        """
        keys: list[tuple[str, bool]] = []
        eng = self._src.get(norm)
        if eng in _BLOCK_KINDS:
            return keys
        if eng:
            keys.append((self._normalize(eng), True))
            # The same split on the alias table's TARGET: 429 of 48,366
            # targets end in an acronym, and the stem is sometimes the better
            # index key. Its example used to be an INPUT ("Fasting plasma
            # glucose FPG"), which is not what this line can see -- that case
            # is `_find_seam`'s now. Both are real: deleting this one costs
            # 0.003 coverage and RAISES the wrong-rate 0.032 -> 0.034.
            stripped, _label = split_trailing_space_acronym(eng)
            if stripped and stripped != eng:
                keys.append((self._normalize(stripped), True))
        keys.append((norm, False))
        return keys

    def _pick(self, rows: np.ndarray, key: str) -> int:
        """Prefer the named component without changing a patient into a specimen.

        `globulin` otherwise selects thyroxine bound to globulin, and `urea`
        selects urea nitrogen. An exact COMPONENT corrects these, but cannot
        override a patient-level measurement with an organ or device: `weight`
        became stone weight and `temperature` became humidifier temperature.
        A singular/plural spelling cannot break an existing commonness tie:
        `platelet` otherwise prefers mean platelet volume to platelet count.

        A key that is one candidate's whole LONG_COMMON_NAME names that code
        and wins outright. `fev1` posts 25 rows and the rank liked 19925-7,
        FEV1/FVC Predicted, over 20150-9, whose long name is `FEV1`; the same
        held for `fev1/fvc`, `inspiratory capacity` and `thrombin time` (an
        interpretation code over the clotting time). Over the whole alias
        index this moves 31 keys, each to the code it spells.

        Names stay raw blob slices; only exact component candidates need
        decoding, not the hundreds of long names an alias can post.
        """
        names = self._names
        rank = self._rank
        axis = self._axis
        exact = key.encode("utf-8")
        fetal_key = bool(_FETAL_KEY.search(key))
        # Seeded from the first row rather than left at -1: a comparison
        # against -inf fails only on a NaN score, and a NaN rank must not turn
        # a hit into a miss. No shipped rank is NaN; the answer should not
        # depend on that.
        best_row, best_score = -1, float("-inf")
        exact_matches: list[tuple[int, float]] = []
        named: list[int] = []
        for r in rows:
            r = int(r)
            if best_row < 0:
                best_row = r
            long_name = axis.field_raw(r, _LCN)
            if len(long_name) == len(exact) and self._normalize(long_name.decode("utf-8")) == key:
                named.append(r)
            name = names.raw(r)
            score = float(rank[r])
            component = axis.field_raw(r, _COMPONENT)
            if _CELL_RESPONSE.search(component):
                score -= 0.25
            elif _PLAIN_SPECIMEN.search(name):
                score += 0.25
            if _SPECIAL_SPECIMEN.search(name):
                score -= 0.25
            if not fetal_key:
                system = axis.field_raw(r, _SYSTEM)
                if system.endswith(b"^Fetus") and not system.startswith(b"^"):
                    score -= 0.5
            if component == exact:
                exact_matches.append((r, score))
            if score > best_score:
                best_row, best_score = r, score
        if len(named) == 1:
            return named[0]
        baseline = self._axis_row(best_row)
        baseline_score = best_score
        if (
            baseline[1] != key and fold_plural(baseline[1]) == fold_plural(key)
            and any(score == baseline_score for _row, score in exact_matches)
        ):
            return best_row
        patient_only = baseline[4] == "^Patient"
        for r, score in exact_matches:
            # The one field this needs, read raw: decoding each candidate's
            # seven fields was a quarter of a lookup's time.
            if patient_only and axis.field_raw(r, _SYSTEM) != b"^Patient":
                continue
            score += 0.5
            if score > best_score:
                best_row, best_score = r, score
        return best_row

    def not_a_reading(self, term: str) -> bool:
        """Whether ``term`` is listed in resolver_overrides.tsv as printed on a
        page but never a reading of the person (``!not_reading``): a report's
        header or column title, an identifier, a scanner's setting, a record's
        heading. The upload path drops such a row; `resolve` refuses it.

        Only the listed names, not every name `resolve` refuses as
        ``not_reading``: a name that merely REACHED a code about someone else
        (`_not_of_the_person`) abstains and is kept, because a misread
        analyte can land there too, and dropping it would lose the reading."""
        term = (term or "").strip()
        if not term:
            return False
        return self._block_kind(term) == "not_reading"

    def resolve(self, term: str, *, side: str = "") -> Resolution:
        """Resolve one free-text indicator name. Never raises on a miss.

        `side` is the side of the body the reading's section heading states
        (`lexical.heading_side`), for a name that does not state one
        itself: an eye report prints `Comp. AL` for both eyes and OD or OS
        above the column. A side the name states wins (`_on_side`). The
        person check runs again on the sided answer, because `_on_side` may
        look a code up afresh (the name less its side words)."""
        term = (term or "").strip()
        stated = printed_side(term)
        hit = self._not_of_the_person(self._resolve_with_class(term))
        want = stated.side or side
        if not want:
            return self._sided_elsewhere(term, hit)
        return self._not_of_the_person(self._on_side(term, hit, want, stated.rest if stated.side else ""))

    def _sided_elsewhere(self, term: str, hit: Resolution) -> Resolution:
        """`hit`, or a refusal when no side is stated and `term` is the
        COMPONENT of a measurement LOINC codes only per side while `hit` is
        some other code. `Axial length` has the right eye's code (64742-0)
        and the left eye's (66067-0) and none for both, and LOINC lists it
        among Body height's related names, so `Axial length 23.47 mm` with
        no OD or OS answered body height (8302-2). `_unstated_side` asks for
        the side when the answer is one eye's code; this is the same
        question when the answer came another way.

        Every name with no side printed comes through here, so the checks
        run cheapest first, on the name as printed, folded. Through
        `_exact_by_side`, which walks the candidate keys and decodes each
        row's seven fields, 1,000 lab-name lookups took 474 ms rather than
        320, and a Chinese name scanned a posting of 200 rows (`血红蛋白`,
        76 us) that no COMPONENT could match: three of the bundle's 65,841
        COMPONENTs are not ASCII (Taï Forest ebolavirus), none with a side.

        A name run into its own abbreviation is no COMPONENT and no alias
        key, and is read by the half that answered it: `Axial length (AL)`
        and `Axial length AL` reached body height through `Axial length`,
        and were stored as 8302-2 under any heading."""
        if not hit.loinc:
            return hit
        key = index_fold(term)
        if not key.isascii():
            return hit
        found = self._row_for_code(hit.loinc)
        if found < 0:
            return hit
        own = self._axis.field_raw(found, _COMPONENT)
        if own == key.encode("utf-8"):
            return hit  # the name's own measurement; `_unstated_side` had it
        rows = self._component_rows(key)
        if rows is not None:
            paired = self._one_pair(rows)
        else:
            # A half is read as the name is, by its own folded key, not the
            # alias keys `_exact_by_side` walks: those cost 30 to 400 us a
            # half, and 1,000 `Hemoglobin (HGB)`-shaped lab names took 640
            # ms rather than about 460. The stem of `Axial length - AL` is
            # `Axial length -`, hence the edges.
            halves = [(half, _EDGE_MARKS.sub("", index_fold(half))) for half in self._seam_halves(term)]
            if any(half_key.encode("utf-8") == own for _half, half_key in halves):
                return hit  # `Hemoglobin (HGB)`: one half names the answer itself
            paired = any(
                (half_rows := self._component_rows(half_key)) and self._one_pair(half_rows)
                and self._answers(half, hit.loinc)
                for half, half_key in halves
            )
        if not paired:
            return hit
        return Resolution(
            term=term, candidates=hit.candidates, method="refused", reason_kind="side",
            rejected_code=hit.loinc,
            rejected_reason=f"{term!r} names one measurement of the left and the right side; the side decides",
        )

    def _component_rows(self, key: str) -> list[int] | None:
        """The rows of index-folded `key`'s posting whose COMPONENT is `key`
        itself; None when `key` posts nothing, so the name was answered
        some other way than by its own key."""
        posting = self._posting(key)
        if posting is None:
            return None
        return self._axis.rows_with(posting, _COMPONENT, key.encode("utf-8"))

    def _one_pair(self, rows: Iterable[int]) -> bool:
        """Whether `rows`, the codes of one COMPONENT, are a left and a right
        code of one structure and nothing else."""
        sides: set[str] = set()
        bases: set[str] = set()
        for r in rows:
            base, side = _system_side(self._axis.field(r, _SYSTEM))
            if side not in _OPPOSITE or base.startswith(_UNPAIRED_SYSTEMS):
                return False
            sides.add(side)
            bases.add(base)
        # One structure, as the eye is for `axial length`: a bare `Function`
        # is the COMPONENT of 16 sided codes on eight structures (optic
        # nerve, macula, cones), and a side alone would not say which.
        return sides == set(_OPPOSITE) and len(bases) == 1

    def _seam_halves(self, term: str) -> tuple[str, ...]:
        """The name and the abbreviation of a name run into its own
        abbreviation (`_find_seam`), the name first; () for any other."""
        stem, label, _shape = self._find_seam(term)
        return tuple(half for half in (stem, label) if half)

    def _answers(self, half: str, code: str) -> bool:
        """Whether `half` of a seam name answers `code` on its own: the half
        the name was answered by, not the other one."""
        found = self._lookup(half)
        return found is not None and found.loinc == code

    def _not_of_the_person(self, hit: Resolution) -> Resolution:
        """``hit``, or a refusal when its code is about somebody or something
        other than the person (`_NOT_OF_THE_PERSON_PROPERTIES` and its
        neighbours). The code is kept as `rejected_code`, so the decision can
        be audited, and the refusal carries no `rejected_reason`, which a
        caller reads as two analytes disagreeing (`standardize.code`)."""
        if not hit.resolved or not hit.loinc:
            return hit
        row = self._row_for_code(hit.loinc)
        if row < 0:
            return hit
        prop, system = self._axis.field(row, _PROPERTY), self._axis.field(row, _SYSTEM)
        if not (
            prop in _NOT_OF_THE_PERSON_PROPERTIES
            or system in _NOT_OF_THE_PERSON_SYSTEMS
            or (system.endswith(" device") and prop in _DEVICE_METADATA_PROPERTIES)
        ):
            return hit
        return Resolution(term=hit.term, candidates=hit.candidates, method="refused",
                          rejected_code=hit.loinc, reason_kind="not_reading")

    def _resolve_with_class(self, term: str) -> Resolution:
        """`resolve` before `_not_of_the_person` and the side: the name, then
        the immunoglobulin class it states. `_not_of_the_person` wraps this
        step, so a code the class check picks is held to the same test as
        one the name reached."""
        term = (term or "").strip()
        if not term:
            return Resolution(term=term)
        folded = fold_ocr_immunoglobulin(term)
        if folded != term:
            return replace(self._resolve_with_class(folded), term=term)
        hit = self._resolve_name(term)

        # `巨细胞病毒抗体-IgM` answered the cytomegalovirus organism and
        # `EB病毒-IgG` an EBV DNA load: the class word did not resolve on its
        # own, so the seam kept the other half. A name that states a class is
        # answered by an antibody of that class or not at all, so an IgM
        # reading never joins the IgG series of the same infection.
        ig, rest = antibody_class(term)
        if not ig:
            return hit
        if hit.loinc and _ig_class_named(ig).search(self._axis.field_raw(self._row_for_code(hit.loinc), _COMPONENT)):
            return hit
        named = self._lookup(rest, ig=ig) if rest else None
        if named is not None:
            return replace(named, term=term)
        if not hit.loinc:
            return hit
        return Resolution(
            term=term,
            rejected_code=hit.loinc,
            rejected_reason=f"{term!r} names an Ig{ig.upper()} antibody and {hit.loinc} is not one",
        )

    def _resolve_name(self, term: str) -> Resolution:
        """`resolve` for a stripped, non-empty term, before the class check."""
        # Deliberate non-answers (a `!category`, `!condition`, `!ambiguous`,
        # `!uncoded` or `!not_reading` target in the overrides file). "血脂" is
        # four analytes and LOINC's lipid panels differ by which children they
        # carry, so any single code assumes what was ordered. A panel term
        # that HAS a real panel code ("blood pressure" -> 85354-9) still
        # resolves, because a panel code says "expect components". All surface
        # variants are checked, not just the term as written; `_block_kind`
        # has the back door that requires.
        kind = self._block_kind(term)
        if kind:
            return Resolution(term=term, method="refused", reason_kind=kind)

        # `PCT` ties plateletcrit against procalcitonin at the SAME
        # commonness rank, and row order alone picked the sepsis marker
        # every time. A general `_pick` tie detector cost unrelated terms
        # (`HDL-C`, `FT4`, `Lp(a)`...) their own answer (measured), so this
        # is a named exception instead, the CA/PT/MG rows' opposite case:
        # neither reading dominates, so it refuses by name and lets
        # `resolve_reading` arbitrate by the unit.
        if key := _known_tie_key(term):
            return _tie_refusal(term, key)

        # One genotype per row is how a genotyping report prints, and the index
        # answered most of them with a multi-type pool (`HPV26` the 16-type
        # high-risk pool, `HPV 6` the 6+11+42+43+44 one) or nothing (`HPV
        # 52`, `HPV高危亚型31`). Before the index, because those pools ARE its
        # answer for the name as written.
        genotype = hpv_genotype(term)
        if genotype:
            return self._resolve_hpv_genotype(term, genotype)

        # `尿酸(UA)测定`, `γ-谷氨酰基转移酶*`: the name with what the report
        # printed after it, answered as the bare name would be, blocks and
        # the seam rule included. Before the index, not after a miss: a
        # variant of `游离T3*` (`游离 t3`) reached a raw key and answered T3
        # resin uptake, while `游离T3` has its own row (#357).
        bare = strip_report_marks(term)
        if bare:
            # `检测` is answered only through a name and its own abbreviation
            # that agree (`尿酸(UA)检测`, `钾K检测`), or through a row written
            # for the whole printed name (`肌酐检测`). With the bare name alone,
            # 20 of 145 `检测` names in mirobody-gen's checkup corpus coded and
            # about half were wrong: `心血管检测` a SOFA score, `过敏原检测` a
            # histamine release test, `实验室检测` a VDRL titre.
            hit = self.resolve(bare)
            if hit.loinc and says_testing(term) and not self._seam_agrees(bare):
                whole = self._lookup(term)
                return replace(whole, term=term) if whole is not None else Resolution(term=term)
            return replace(hit, term=term)

        stem, ending = split_measure_ending(term) or (term, "")
        # Timing treats venipuncture specimens as interchangeable. A comma
        # makes the specimen explicit even in `Fasting glucose, Blood level`.
        specimen = split_specimen_suffix(stem)
        if specimen is not None:
            kind, name = specimen
            return self._resolve_specimen_suffix(term, kind, name, concentration=ending == "concentration")

        hit = self._resolve_timed(term)
        if hit is None:
            hit = self._lookup(term)
            if hit is not None:
                return self._in_printed_specimen(term, hit)
            hit = self._resolve_specimen_prefix(term) or self._resolve_seam(term)

        # MCHC and timed drug levels already have answers as printed.
        if hit.method or hit.rejected_code or not ending or split_measure_ending(stem) is not None:
            return hit
        base = self.resolve(stem)
        if base.loinc:
            if ending == "concentration" and not base.axes[0].endswith("Cnc"):
                return hit
            prefix = split_specimen_prefix(stem)
            if prefix is not None and base.axes[2] not in SPECIMEN_SYSTEMS[prefix[0]]:
                return hit
        return replace(base, term=term)

    def _resolve_hpv_genotype(self, term: str, genotype: str) -> Resolution:
        """The single-genotype DNA code for `genotype`, or a refusal naming
        it uncoded: LOINC has no code of its own for HPV 61 or 81, and the
        pools that contain them are not a reading of one type."""
        key = f"human papilloma virus {genotype} dna"
        exact = key.encode("utf-8")
        curated = self._src.get(f"hpv{genotype}")
        if curated and curated not in _BLOCK_KINDS:
            hit = self._lookup(curated)
            if hit is not None and self._axis.field_raw(self._row_for_code(hit.loinc), _COMPONENT) == exact:
                return replace(hit, term=term)
        posted = self._posting(key)
        rows = [int(r) for r in (posted if posted is not None else ()) if self._axis.field_raw(int(r), _COMPONENT) == exact]
        if not rows:
            return Resolution(
                term=term,
                method="refused",
                reason_kind="uncoded",
                rejected_reason=f"LOINC has no code for HPV genotype {genotype} alone",
            )

        def preference(row: int) -> tuple:
            axes = self._axis_row(row)
            return (*((axes[4], axes[5]) == wanted for wanted in _HPV_PREFERENCE), float(self._rank[row]), -row)

        code, _component, prop, scale, system, _method, lcn = self._axis_row(max(rows, key=preference))
        return Resolution(
            term=term, canonical=lcn, loinc=code, candidates=len(rows), resolved=True,
            method="lexical", evidence=("name",), axes=(prop, scale, system),
        )

    def _side_rows(self, row: int, *, any_method: bool = False) -> dict[str, int]:
        """The rows that measure what `row` measures on each side of the
        body, keyed by side ("" for the code that names none): every axis
        equal but the side in the SYSTEM. `row`'s own side included. With
        `any_method`, the METHOD may differ, and a side two methods share
        is left out: LOINC's eye-exam code for intraocular pressure (56844-4)
        names no method, and its right- and left-eye codes say Tonometry."""
        _code, component, prop, scale, system, method, _lcn = self._axis_row(row)
        time = self._axis.field(row, _TIME)
        base, _side = _system_side(system)
        out: dict[str, int] = {}
        shared: set[str] = set()
        for i in self._component_index().get(component.encode("utf-8"), []):
            r = self._axis_row(i)
            if r[2] != prop or r[3] != scale or self._axis.field(i, _TIME) != time:
                continue
            if r[5] != method and not any_method:
                continue
            b, s = _system_side(r[4])
            if b != base:
                continue
            if s in out and any_method and self._axis_row(out[s])[5] != r[5]:
                shared.add(s)
            out.setdefault(s, i)
        return {s: i for s, i in out.items() if s not in shared}

    def _unstated_side(self, term: str, rows: np.ndarray, chosen: int) -> tuple[int, Resolution | None]:
        """`chosen`, or the row to answer with instead, or a refusal, when
        `chosen` is one side of a paired structure, the bundle has the other
        side, and the name states neither (`printed_side`). The code that
        names no side answers when there is one; otherwise the reading needs
        its side, never one guessed (#449): `眼轴长度` answered 64742-0, the
        RIGHT eye's axial length, because LOINC's Chinese variant lists that
        spelling under the right-eye code only."""
        base, side = _system_side(self._axis_row(chosen)[4])
        if side not in _OPPOSITE or base.startswith(_UNPAIRED_SYSTEMS) or printed_side(term).side:
            return chosen, None
        sides = self._side_rows(chosen)
        if _OPPOSITE[side] not in sides:
            return chosen, None
        if "" in sides:
            return sides[""], None
        code = self._axis_row(chosen)[0]
        return chosen, Resolution(
            term=term, candidates=int(len(rows)), method="refused", reason_kind="side",
            rejected_code=code,
            rejected_reason=f"{term!r} names one measurement of the left and the right side; the side decides",
        )

    def side_variant(self, loinc: str, side: str) -> str:
        """The code of `loinc`'s measurement on `side` (`lexical.SIDE_*`):
        itself when it is on that side or its measurement has no sides, ""
        when it is another side's and that side has no counterpart, or the
        bundle lacks the code."""
        row = self._row_for_code(loinc) if loinc else -1
        if row < 0:
            return ""
        sides = self._side_rows(row)
        if side not in sides and not _system_side(self._axis_row(row)[4])[1]:
            sides = {**self._side_rows(row, any_method=True), **sides}
        if side in sides:
            return self._axis_row(sides[side])[0]
        return loinc if set(sides) <= {""} else ""

    def _exact_by_side(self, name: str) -> dict[str, set[int]]:
        """The rows whose COMPONENT is the first alias key `name` finds,
        by the side their SYSTEM states ("" for none). A stated side is
        evidence the rank cannot weigh: LOINC lists `Axial length` among
        Body height's related names, and the patient-level guard in `_pick`
        keeps that answer over the eye's (64742-0) whatever side is printed."""
        for key, _curated in self._candidate_keys(name):
            rows = self._posting(key)
            if rows is None or not len(rows):
                continue
            exact = key.encode("utf-8")
            found: dict[str, set[int]] = {}
            for r in rows:
                if self._axis.field_raw(int(r), _COMPONENT) == exact:
                    found.setdefault(_system_side(self._axis_row(int(r))[4])[1], set()).add(int(r))
            return found
        return {}

    def _half_by_side(self, name: str, code: str) -> dict[str, set[int]]:
        """`_exact_by_side` of the half of a seam name that answered `code`.
        `Axial length (AL)` under `IOLMaster OD` is no COMPONENT, so it had
        no right eye's code to move to, and kept body height."""
        for half in self._seam_halves(name):
            found = self._exact_by_side(half)
            if set(found) - {""} and code and self._answers(half, code):
                return found
        return {}

    def _as_side(self, term: str, row: int, hit: Resolution) -> Resolution:
        code, _component, prop, scale, system, _method, lcn = self._axis_row(row)
        return Resolution(
            term=term, canonical=lcn, loinc=code, candidates=hit.candidates, resolved=True, method="lexical",
            evidence=(*(hit.evidence or ("name",)), "side"), axes=(prop, scale, system),
        )

    def _on_side(self, term: str, hit: Resolution, side: str, rest: str) -> Resolution:
        """`hit` on the side a reading states. The code of the same
        measurement on that side when the bundle has one; `hit` itself when
        its measurement has no sides; a refusal when its code is the other
        side and that side has no counterpart. A name the index missed whole
        is tried without its side words (`rest`: `右眼眼压` as `眼压`), and
        answers only when what that finds has a code on the stated side, so
        dropping a word never answers a name that had no answer."""
        if hit.method == "refused" and hit.reason_kind != "side":
            return hit
        row = self._row_for_code(hit.loinc or hit.rejected_code)
        by_side = self._exact_by_side(rest or term) or self._half_by_side(rest or term, hit.loinc or hit.rejected_code)
        on_side = by_side.get(side, set())
        exact = next(iter(on_side)) if len(on_side) == 1 else -1
        if row < 0 and rest and rest != term:
            found = self._resolve_name(rest)
            row = self._row_for_code(found.loinc or found.rejected_code)
            if exact < 0 and not by_side:
                # The half is read by what `rest` answered, as it is by the
                # name's own answer above: `Axial length (AL) OD` answered
                # nothing whole, so had no code to read `Axial length` by,
                # and was asked where `Axial length OD` is the right eye's.
                on_side = self._half_by_side(rest, found.loinc or found.rejected_code).get(side, set())
                exact = next(iter(on_side)) if len(on_side) == 1 else -1
            if row < 0:
                return self._as_side(term, exact, found) if exact >= 0 else hit
            sides = self._side_rows(row)
            if side not in sides and not _system_side(self._axis_row(row)[4])[1]:
                sides = {**self._side_rows(row, any_method=True), **sides}
            if side in sides:
                return self._as_side(term, sides[side], found)
            return self._as_side(term, exact, found) if exact >= 0 else hit
        if row < 0:
            return self._as_side(term, exact, hit) if exact >= 0 else hit
        sides = self._side_rows(row)
        _base, own = _system_side(self._axis_row(row)[4])
        if side not in sides and not own:
            sides = {**self._side_rows(row, any_method=True), **sides}
        if side in sides:
            return self._as_side(term, sides[side], hit) if self._axis_row(sides[side])[0] != hit.loinc else hit
        if exact >= 0:
            return self._as_side(term, exact, hit)
        if hit.loinc and not own and set(sides) <= {""} and not set(by_side) - {"", side}:
            # A sideless code answers unless the name is a measurement LOINC
            # codes only per side: `Axial length` under `IOLMaster OU` has
            # the right eye's and the left eye's and no code for both, and
            # kept the sideless answer, Body height (8302-2). It is asked.
            return hit
        if hit.loinc and _base.startswith(_UNPAIRED_SYSTEMS):
            # A heading's side does not move a heart reading: `EF` under a
            # page set out OD | OS is still the left ventricle's.
            return hit
        return Resolution(
            term=term, candidates=hit.candidates, method="refused", reason_kind="side",
            rejected_code=self._axis_row(row)[0],
            rejected_reason=f"{term!r} states the {side} side and {self._axis_row(row)[0]} has no code for it",
        )

    def _specimen_sibling(self, code: str, systems: frozenset[str]) -> str:
        """The code of the same measurement in one of `systems`: same
        component, property, scale and time, the same method when there is
        one and otherwise the best-ranked. `""` when the analyte has none."""
        row = self._row_for_code(code)
        if row < 0:
            return ""
        _code, component, prop, scale, _system, method, _lcn = self._axis_row(row)
        time = self._axis.field(row, _TIME)
        best, best_key = "", (False, float("-inf"))
        for i in self._component_index().get(component.encode("utf-8"), []):
            r = self._axis_row(i)
            if r[2] != prop or r[3] != scale or r[4] not in systems or self._axis.field(i, _TIME) != time:
                continue
            key = (r[5] == method, float(self._rank[i]))
            if key > best_key:
                best, best_key = r[0], key
        return best

    def _as_specimen(self, term: str, code: str) -> Resolution:
        row = self._row_for_code(code)
        _code, _component, prop, scale, system, _method, lcn = self._axis_row(row)
        return Resolution(
            term=term, canonical=lcn, loinc=code, resolved=True, method="lexical",
            evidence=("name", "specimen"), axes=(prop, scale, system),
        )

    def _in_printed_specimen(self, term: str, hit: Resolution) -> Resolution:
        """`hit`, or its sibling in the specimen `term` names first.

        `serum glucose` reached the index through its stem `glucose` and
        answered 2339-0, glucose in BLOOD, the stem's own best row. A printed
        serum or whole-blood word now picks that specimen's sibling (2345-7).
        Urine is not corrected here: `尿素氮` (urea nitrogen in blood) starts
        with the character for urine and is a word of its own, and a name
        the index answered whole is not split. A row written for the exact
        spelling stands only when its target names the specimen it landed on,
        the test `_switch_from_procedure_specimen` applies: `血清葡萄糖 ->
        Glucose` in `aliases_src/` says nothing about blood and answered
        2339-0. With no sibling in the specimen, the answer stays as it was."""
        split = split_specimen_prefix(term)
        if split is None or split[0] == "urine" or not hit.loinc:
            return hit
        systems = SPECIMEN_SYSTEMS[split[0]]
        if hit.axes[2] in systems or self._states_specimen(self._src.get(self._normalize(term)) or "", hit.axes[2]):
            return hit
        sibling = self._specimen_sibling(hit.loinc, systems)
        return self._as_specimen(term, sibling) if sibling else hit

    def _resolve_specimen_prefix(self, term: str) -> Resolution | None:
        """A name the index missed that starts with a specimen word
        (`血清促甲状腺激素`, `尿肌酐`, `全血乳酸`): the rest of the name answered
        on its own and kept only in a code for that specimen. `None` when
        there is no specimen word or the rest answers nothing, so the seam
        rule still gets the name, and `None` as well when the analyte has no
        code in the printed specimen: the stem's own code would be another
        measurement, and the seam rule answers the whole name or nothing."""
        split = split_specimen_prefix(term)
        if split is None:
            return None
        kind, stem = split
        base = self.resolve(stem)
        if not base.loinc or base.method != "lexical":
            return None
        systems = SPECIMEN_SYSTEMS[kind]
        if base.axes[2] in systems:
            return replace(base, term=term, evidence=tuple(dict.fromkeys((*base.evidence, "specimen"))))
        sibling = self._specimen_sibling(base.loinc, systems)
        return self._as_specimen(term, sibling) if sibling else None

    def _resolve_specimen_suffix(self, term: str, kind: str, stem: str, *, concentration: bool) -> Resolution:
        """Require a code in the specimen printed after the comma."""
        systems = _suffix_systems(kind, stem)
        if not systems:
            return Resolution(
                term=term, method="refused", reason_kind="ambiguous",
                rejected_reason=f"{term!r} prints more than one specimen",
            )
        whole = self._lookup(term)
        if whole is not None:
            if whole.method == "refused":
                return whole
            if whole.axes[2] in systems and (not concentration or whole.axes[0].endswith("Cnc")):
                return whole
        base = self.resolve(stem)
        if not base.loinc:
            return replace(base, term=term)
        if concentration and not base.axes[0].endswith("Cnc"):
            return Resolution(term=term)
        bare = strip_report_marks(stem) or stem
        if _LEADING_BLOOD.match(bare) and base.axes[2] in SPECIMEN_SYSTEMS["blood"] and base.axes[2] not in systems:
            return Resolution(
                term=term, method="refused", reason_kind="ambiguous",
                rejected_reason=f"{term!r} prints more than one specimen",
            )
        if base.axes[2] in systems:
            return replace(base, term=term, evidence=tuple(dict.fromkeys((*base.evidence, "specimen"))))
        sibling = self._specimen_sibling(base.loinc, systems)
        if sibling:
            return self._as_specimen(term, sibling)
        # `Hemoglobin, Serum`: a known analyte with no code in that specimen.
        return Resolution(
            term=term, method="refused", reason_kind="uncoded",
            rejected_reason=f"{stem!r} has no LOINC code measured in {kind}",
        )

    def _resolve_timed(self, term: str) -> Resolution | None:
        """A name that says when its sample was drawn (`空腹C肽`,
        `胰岛素(120min)`, `Vancomycin trough`), answered with the analyte's
        sibling code for that draw; `None` when the name says no such thing.

        LOINC puts the draw in the COMPONENT (`insulin^post CFst`,
        `insulin^2H post XXX challenge`), so the index answered only the
        spellings someone had written out whole. The rest missed, or worse:
        `胰岛素(120min)` split at the bracket, `120min` alone answered a
        glucose draw (12610-2), the two halves were "two analytes", and the
        unit then chose plain insulin. Three draws of one release test went
        into the plain insulin series on the same day. Here the analyte is
        resolved on its own and the draw is looked up among its siblings
        (`_timed_sibling`); without one the name refuses rather than lose
        the time. It never reaches `_resolve_seam`, whose label would be
        the time.
        """
        # In "Cortisol 60 min post ACTH", ACTH is the drug given. A draw
        # without an elapsed time does not identify a cortisol challenge code.
        acth = _POST_ACTH.search(term)
        split = split_timing(term[:acth.start()] if acth else term)
        if acth and (split is None or split[1].kind != "after_challenge"):
            return Resolution(
                term=term, method="refused", reason_kind="timing",
                rejected_reason="the ACTH challenge does not specify an elapsed draw time",
            )
        if split is None:
            return None
        stem, timing = split
        specimen = split_specimen_suffix(stem)
        systems = _suffix_systems(*specimen) if specimen is not None else None
        if systems is not None and not systems:
            return Resolution(term=term)
        whole = self._lookup(term) if not acth else None
        if whole is not None and whole.loinc and systems is not None and whole.axes[2] not in systems:
            whole = None
        # A row written for this exact spelling is someone's decision about
        # it (`餐后血糖`, `Glukoz (açlık)`); it stands.
        if whole is not None and self._src.get(self._normalize(term)):
            return whole
        base = self.resolve(stem)
        if not base.resolved or not base.loinc:
            if base.method == "refused":
                return replace(base, term=term)
            return whole or Resolution(term=term)
        # The word belongs to the analyte's own name (`Thrombin peak` is
        # 97912-0, not thrombin at its peak), or the number was a collection's
        # length, which LOINC keeps on TIME (`2h urine`), not a draw.
        if whole is not None and (
            self._analyte_of(whole.loinc) != self._analyte_of(base.loinc)
            or self._time_of(whole.loinc) != self._time_of(base.loinc)
        ):
            return whole
        challenges = _loinc_challenges(timing, "dose corticotropin" if acth else "xxx challenge")
        row = self._timed_sibling(base.loinc, challenges)
        if row >= 0:
            code, _component, prop, scale, system, _method, lcn = self._axis_row(row)
            if systems is not None and system not in systems:
                # The specimen fallback keeps the draw and property in
                # either word order.
                sibling = self._specimen_sibling(code, systems)
                return self._as_specimen(term, sibling) if sibling else Resolution(term=term)
            return Resolution(
                term=term, canonical=lcn, loinc=code, candidates=base.candidates, resolved=True,
                method="lexical", evidence=("name",), axes=(prop, scale, system),
            )
        return Resolution(
            term=term,
            method="refused",
            candidates=base.candidates,
            rejected_code=base.loinc,
            reason_kind="timing",
            rejected_reason=(
                f"{timing.said!r} says when the sample was drawn, and no code of {base.loinc}'s "
                f"analyte carries that draw; {base.loinc} would file it with draws taken at any time"
            ),
        )

    def _time_of(self, code: str) -> str:
        row = self._row_for_code(code)
        return self._axis.field(row, _TIME) if row >= 0 else ""

    def _timed_sibling(self, code: str, challenges: tuple[str, ...]) -> int:
        """The axis row of `code`'s analyte drawn at the first of `challenges`
        LOINC has for it, or -1.

        Same SCALE and TIME. Same PROPERTY first, then any other
        concentration, which the unit settles (`variant_for_reading`). Same
        SYSTEM, except that the venipuncture specimens stand in for each
        other: `血糖` answers glucose in Blood (2339-0), and fasting glucose
        lives in serum or plasma (1558-6), the code ten curated rows chose.
        Among the rest, `_pick`'s commonness and specimen preferences, and a
        code that claims no method over one claiming a method nobody printed.

        A trough or a peak is a drug LEVEL whatever the drug's bare name
        answers: `sertraline` alone is a presence screen (13579-8) and
        `bictegravir` a susceptibility on an isolate (90080-3), and neither
        property nor specimen has a trough sibling. For those two draws any
        quantitative concentration in a venipuncture specimen will do.
        """
        row = self._row_for_code(code)
        if row < 0:
            return -1
        _code, component, prop, scale, system, method, _lcn = self._axis_row(row)
        time = self._axis.field(row, _TIME)
        head = component.partition("^")[0]
        level = set(challenges) <= {"trough", "peak"}
        venipuncture = level or system in _PERSON_LEVEL_SYSTEMS_LITE
        index = self._component_index()
        for challenge in challenges:
            rows = index.get(f"{head}^{challenge}".encode(), ())
            for same_property in (True, False):
                best, best_score = -1, float("-inf")
                for r in rows:
                    _c, _comp, p, s, sys_, m, _l = self._axis_row(r)
                    if s != ("Qn" if level else scale) or self._axis.field(r, _TIME) != time:
                        continue
                    if (p != prop) if same_property else not (p.endswith("Cnc") and (level or prop.endswith("Cnc"))):
                        continue
                    if sys_ != system and not (venipuncture and sys_ in _PERSON_LEVEL_SYSTEMS_LITE):
                        continue
                    name = self._names.raw(r)
                    score = float(self._rank[r]) + (0.1 if m == method else 0.05 if not m else 0.0)
                    if _PLAIN_SPECIMEN.search(name):
                        score += 0.25
                    if _SPECIAL_SPECIMEN.search(name):
                        score -= 0.25
                    if score > best_score:
                        best, best_score = r, score
                if best >= 0:
                    return best
        return -1

    def _find_seam(self, term: str) -> tuple[str, str, str]:
        """``(stem, label, shape)`` for the first shape that matches a name
        run into its own abbreviation; ``("", "", "")`` when none does.

        #305 unifies five shapes a report glues the two with behind one
        split: bracket ``名(缩写)``, hyphen ``Name-ABBR``, a bare space
        before an acronym ``Name ABBR``, and a CJK run straight into Latin
        ``白细胞WBC`` -- the last four tried again on the CamelCase-split
        surface, so ``FastingPlasmaGlucoseFPG`` is the same shape as
        ``Fasting Plasma Glucose FPG``. `shape` is ``cjk``, ``bracket``,
        ``hyphen`` or ``space``: see `_resolve_seam` for why the CJK shape
        drops the one-half-missing fallback and the hyphen shape narrows it.
        """
        shapes = (
            (split_trailing_parenthetical, "bracket"),
            (split_trailing_hyphen, "hyphen"),
            (split_trailing_space_acronym, "space"),
        )
        for candidate in (term, split_camel(term)):
            stem, label = split_trailing_latin(candidate)
            if label:
                return stem, label, "cjk"
            for finder, shape in shapes:
                stem, label = finder(candidate)
                if label:
                    return stem, label, shape
        return "", "", ""

    def _resolve_seam(self, term: str) -> Resolution:
        """A name and its own abbreviation, in any of the shapes `_find_seam`
        covers (#305). Which half is the answer is not decidable by
        position: ``空腹血糖(GLU)`` means the stem, ``血糖(HbA1c)`` means the
        label, and answering the second with glucose would file an HbA1c
        reading into the glucose series. Both halves are resolved and
        compared by LOINC analyte (COMPONENT), not by exact code: a
        disagreement there leaves the term unresolved.
        """
        stem, label, shape = self._find_seam(term)
        if not stem and not label:
            return Resolution(term=term)
        # A half that is only a side word names no analyte: `left` alone
        # resolves, so `Axial length (left)` was two analytes in one name and
        # its unit then chose body height. The miss sends the name to
        # `_on_side`, which reads `Axial length` on the left, as it reads
        # `Axial length OS`.
        if any(half and printed_side(half).side and not printed_side(half).rest.strip() for half in (stem, label)):
            return Resolution(term=term)

        # A component suffix (`MB`, `BB`, an isoenzyme number, a bare digit
        # run) names a FRACTION of the stem's analyte, never a spelling of
        # it, whatever it would otherwise resolve to: `Creatine Kinase-MB`
        # answered total CK before this guard existed.
        if label and is_component_suffix(label):
            return Resolution(term=term)
        # Both halves, and the whole name without its measure words: `Serum
        # HRV (RMSSD)` is the blocked `HRV (RMSSD)`, and its stem half alone
        # answers the SDNN code that block exists to refuse.
        kind = (
            (stem and self._block_kind(stem))
            or (label and self._block_kind(label))
            or next((k for k in map(self._block_kind, measure_stems(term)) if k), "")
        )
        if kind:
            return Resolution(term=term, method="refused", reason_kind=kind)

        # A class marker alone would turn `抗双链 DNA 抗体（IgG）` into total IgG.
        total_ig = {"igg", "igm", "ige"}
        stem_key, label_key = self._normalize(stem), self._normalize(label)
        # `IgG (Serum)` names the total protein in a specimen.
        if shape == "bracket" and stem_key in total_ig and (systems := SPECIMEN_SYSTEMS.get(label.casefold())):
            hit = self._lookup(stem)
            if hit is not None and hit.axes[2] in systems:
                return replace(hit, term=term)
        stem_hit = self._lookup(stem) if stem and stem_key not in total_ig else None
        label_hit = self._lookup(label) if label and label_key not in total_ig else None
        # An unknown stem can name a different analyte measured after ACTH.
        if stem_hit is None and label_key == "acth":
            return Resolution(term=term)
        # A half in `_KNOWN_TIES` is read by the other half, never by row
        # order: `血小板压积(PCT)` refused because the bare `PCT` lookup
        # answered procalcitonin, and `Liquid-based cytology (TCT)` took the
        # thrombin-time code from its label alone.
        # A trailing MAP must not turn "Mean airway pressure (MAP)" into
        # blood pressure just because the report uses mmHg.
        if label_key := _known_tie_key(label):
            named = stem_hit
            label_hit = self._tied_half(label_key, stem_hit)
            # `平均气道压(MAP)`: the index does not hold the name, and the name
            # still says which pressure. Any other unknown name stays unread.
            says_which = label_key == "map" and stem_hit is None and _map_code_by_name(stem)
            if label_hit is None and (label_key == "pra" or says_which):
                return self._name_beside_tie(term, label_key, stem, named)
        # In "PRA (Activity)" and "MAP (arterial)", neither candidate agrees
        # with the qualifier's index hit, so it cannot answer on its own.
        if stem_key := _known_tie_key(stem):
            named = label_hit
            stem_hit = self._tied_half(stem_key, label_hit)
            if stem_hit is None and stem_key in _MAP_PRA_TIES:
                return self._name_beside_tie(term, stem_key, label, named)
        # `钾K`, `钠Na`, `磷P`: an element's name and its chemical symbol. A
        # bare `K` is not a test anyone should guess and resolves to nothing,
        # so the CJK shape's both-halves rule left these uncoded while `钙Ca`
        # and `镁Mg`, whose symbols do resolve, coded. The symbol agrees only
        # with a stem whose analyte IS that element.
        if label_hit is None and stem_hit is not None and label:
            if _ELEMENT_SYMBOLS.get(label.casefold()) == self._analyte_of(stem_hit.loinc):
                label_hit = stem_hit
        both_resolved = stem_hit is not None and label_hit is not None

        if stem_hit and label_hit and stem_hit.loinc != label_hit.loinc:
            # Different codes, so ask LOINC's COMPONENT whether they are even
            # the same substance.
            #   空腹血糖(GLU)   Glucose^post CFst  vs Glucose
            #     same analyte: the label only labels the stem, so the stem
            #     wins
            #   血糖(HbA1c)    Glucose      vs Hemoglobin A1c/Hemoglobin.total
            #   胆固醇(HDL-C)  Cholesterol  vs Cholesterol.in HDL
            #     two tests in one string, so it stays unresolved
            stem_analyte = self._analyte_of(stem_hit.loinc)
            label_analyte = self._analyte_of(label_hit.loinc)
            if not stem_analyte or stem_analyte != label_analyte:
                # Still `refused`, but with the two answers named -- in
                # `ambiguous`, a field, for `resolve_reading` to arbitrate
                # with the measurement (#306), and in `rejected_reason` for
                # a human; a caller can also put the choice to a person,
                # which a category word's refusal never offers.
                return Resolution(
                    term=term,
                    method="refused",
                    candidates=stem_hit.candidates + label_hit.candidates,
                    ambiguous=(stem_hit.loinc, label_hit.loinc),
                    reason_kind="ambiguous",
                    rejected_reason=(
                        f"{stem!r} gives {stem_hit.loinc} and {label!r} gives {label_hit.loinc}: "
                        "two analytes in one name"
                    ),
                )
            # Same analyte head; the challenge decides which half answers. A
            # label carrying a state the stem lacks is the measurement
            # (`血糖(FPG)`, 1558-6). A timed one (`血糖(OGTT)`, 2h post 75 g)
            # is one draw of a series the name does not identify: the stem
            # filed that draw into the plain glucose series (1.6.1 for the
            # bracket, #305 for `Glucose OGTT` and the other shapes).
            label_challenge = self._challenge_of(label_hit.loinc)
            if not label_challenge or label_challenge == self._challenge_of(stem_hit.loinc):
                label_hit = None
            elif _TIMED_CHALLENGE.search(label_challenge):
                return Resolution(
                    term=term,
                    method="refused",
                    candidates=stem_hit.candidates + label_hit.candidates,
                    ambiguous=(stem_hit.loinc, label_hit.loinc),
                    reason_kind="timing",
                    rejected_reason=(
                        f"{label!r} gives {label_hit.loinc}, one draw of a timed challenge "
                        f"({label_challenge}), and the name does not say which draw"
                    ),
                )
            else:
                stem_hit = None

        # Two guards on the ONE-SIDED fallback below, reached only when
        # label did NOT resolve (or was narrowed away above as a repeat):
        # a specimen token (`CSF`; `WBC` too, so checked here rather than
        # as a pre-filter, since `白细胞WBC` already agreed above and never
        # reaches this line) names WHERE the stem was drawn from; a label
        # with a digit that resolves to nothing (`SomeAnalyte-D7`) is a
        # SERIES MEMBER, not an unknown abbreviation.
        if stem_hit and label_hit is None and label and (
            self._is_specimen_token(label) or any(ch.isdigit() for ch in label)
        ):
            return Resolution(term=term)

        # The CJK-glued shape drops the "one half is missing, the other
        # still answers" fallback the other four keep: `乙肝病毒DNA` must not
        # become an HBV antibody code through its stem alone just because
        # `DNA` carries no code of its own (#305).
        if shape == "cjk" and not both_resolved:
            return Resolution(term=term)
        # The hyphen shape keeps it for a NAME and its unknown abbreviation
        # (`Ferritin-FER`, `Potassium-K`, `ANA-IFA`), not when the missing
        # half names the immunoassay's role and the answer is the other role:
        # `HBs-Ag` answered the surface ANTIBODY through `HBs`, `HBc-Ag` the
        # core antibody, `HCV-Ag` an RNA viral load (#322).
        # The bracket shape too: `甲型流感病毒(抗体)` answered the influenza A
        # RNA code and `CMV(Ab)` a DNA load through the stem alone. A bracketed
        # role is tried joined back to its name (`甲型流感病毒抗体`, 22096-2).
        missing = (label if stem_hit else stem).strip()
        # Folded as `name_key` folds the name a coding decision is shared
        # under: script, case, width and the spaces of a Chinese word set
        # aside. Without width and spacing, `CMV（ＡＢ）` answered a DNA load
        # under the decision `CMV(AB)` asks about, and `HCV(抗 體)` an RNA
        # load under the one `HCV(抗體)` answers with the antibody.
        role_text = join_cjk_spaces(fold_to_hans(index_fold(missing)))
        role = _ROLE_WORD.get(role_text)
        if (role and shape == "bracket" and stem_hit is not None
                and (lookalike := _ROLE_LOOKALIKE.get(role))
                and lookalike.search(self._component_of(stem_hit.loinc))):
            role = ""
        if not both_resolved and role:
            hit = stem_hit or label_hit
            if hit is not None and not _COMPONENT_ROLE[role].search(self._component_of(hit.loinc)):
                if shape == "bracket" and stem_hit is not None:
                    label = role_text
                    joined = self._lookup(stem + label if not label.isascii() else f"{stem} {label}")
                    if joined is not None and _COMPONENT_ROLE[role].search(self._component_of(joined.loinc)):
                        return replace(joined, term=term)
                return Resolution(term=term)
        chosen = stem_hit or label_hit
        if chosen is None:
            return Resolution(term=term)
        return replace(chosen, term=term)

    def _seam_agrees(self, term: str) -> bool:
        """True when ``term`` is a name and its own abbreviation and both
        halves name one analyte, by the agreement `_resolve_seam` applies."""
        stem, label, _shape = self._find_seam(term)
        if not stem or not label or is_component_suffix(label):
            return False
        stem_hit, label_hit = self._lookup(stem), self._lookup(label)
        if stem_hit is None:
            return False
        analyte = self._analyte_of(stem_hit.loinc)
        if label_hit is None:
            return bool(analyte) and _ELEMENT_SYMBOLS.get(label.casefold()) == analyte
        return bool(analyte) and analyte == self._analyte_of(label_hit.loinc)

    def _name_beside_tie(self, term: str, key: str, name: str, named: Resolution | None) -> Resolution:
        """MAP or PRA printed beside a name that matches neither tied reading.

        The name constrains the answer in either order: `Aldosterone (PRA)`
        keeps aldosterone instead of letting a `%` pick the HLA reading,
        and `MAP (Airway pressure)` stays airway pressure at 12 mmHg (#495).
        A name that resolves to a real analyte answers; a MAP qualifier that
        says airway or arterial picks that half; anything else is refused.
        """
        if named is not None and named.resolved and self._names_its_analyte(name, named.loinc):
            return replace(named, term=term)
        if key == "map":
            code = _map_code_by_name(name)
            if code:
                found, _component, prop, scale, system, _method, lcn = self._axis_row(self._row_for_code(code))
                return Resolution(
                    term=term, canonical=lcn, loinc=found, candidates=1, resolved=True,
                    method="lexical", evidence=("name",), axes=(prop, scale, system),
                )
        return _tie_refusal(term, key)

    def _names_its_analyte(self, name: str, code: str) -> bool:
        """Whether `name` spells out the analyte `code` measures. A bare
        qualifier like `Activity` or `arterial` still finds some row in
        the index (exercise duration, shunt volume), but it does not print
        that row's analyte, so it cannot outvote the tie."""
        words = {w for w in re.split(r"[^a-z]+", (self._analyte_of(code) or "").casefold()) if len(w) >= 4}
        return any(w in name.casefold() for w in words)

    def _tied_half(self, key: str, other: Resolution | None) -> Resolution | None:
        """The code of a `_KNOWN_TIES` pair that shares `other`'s analyte, as
        a hit for that half of a glued name, or None when `other` is missing
        or matches neither, so the half counts as unresolved."""
        if other is None:
            return None
        analyte = self._analyte_of(other.loinc)
        code = next((c for c in _KNOWN_TIES[key] if analyte and self._analyte_of(c) == analyte), "")
        if not code:
            return None
        found, _component, prop, scale, system, _method, lcn = self._axis_row(self._row_for_code(code))
        return Resolution(
            term=key, canonical=lcn, loinc=found, candidates=1, resolved=True,
            method="lexical", evidence=("name",), axes=(prop, scale, system),
        )

    def _component_index(self) -> dict[bytes, list[int]]:
        """component -> its rows, built on first use and then cached.

        Lazy because most names never need it: `resolve()` builds it only for
        a name or a code that has a side (`_side_rows`), and paying for this
        index on every import would tax the offline path that is the whole
        point of the library.
        """
        if self._by_component is None:
            index: dict[bytes, list[int]] = {}
            axis = self._axis
            for i in range(len(axis)):
                component = axis.field_raw(i, _COMPONENT)
                if component:
                    index.setdefault(component, []).append(i)
            self._by_component = index
        return self._by_component

    def component_codes(self, loinc: str) -> tuple[str, ...]:
        """Every code in the bundle that shares `loinc`'s COMPONENT, itself
        included, in bundle order; empty for a code the bundle lacks. The
        candidates a series' members are drawn from (`standardize.unit_spec`):
        a series key starts with the component, so no member is elsewhere."""
        row = self._row_for_code(loinc) if loinc else -1
        if row < 0:
            return ()
        component = self._axis.field_raw(row, _COMPONENT)
        return tuple(self._axis_row(i)[0] for i in self._component_index().get(component, []))

    def unit_variants(self, loinc: str) -> tuple[str, ...]:
        """The codes of the same measurement in the other of mass and moles:
        same component, scale, specimen, method and time, property `M*` against
        `S*` (1558-6 MCnc against 14771-0 SCnc). Only a unit tells them apart,
        so a reading printed without one cannot pick. Empty when the property
        is not a mass or substance one, or the analyte has only one."""
        row = self._row_for_code(loinc) if loinc else -1
        if row < 0:
            return ()
        _code, component, prop, scale, system, method, _lcn = self._axis_row(row)
        if prop[:1] not in ("M", "S") or len(prop) < 2:
            return ()
        other = ("S" if prop[0] == "M" else "M") + prop[1:]
        time = self._axis.field(row, _TIME)
        return tuple(
            r[0]
            for i in self._component_index().get(component.encode("utf-8"), [])
            for r in (self._axis_row(i),)
            if r[2] == other and r[3] == scale and r[4] == system and r[5] == method
            and self._axis.field(i, _TIME) == time
        )

    def variant_for_reading(
        self, loinc: str, value: str | None, unit: str | None, *,
        systems: frozenset[str] | None = None, concentration: bool = False, keep_assay: bool = False,
    ) -> UnitVerdict:
        """The code for the SAME measurement, in the form this reading took.

        LOINC gives one code per (analyte, property, scale, specimen, method),
        so one measurement has many codes and the reading itself says which:

        * the UNIT picks the ``PROPERTY``. Total cholesterol is 2093-3 in mg/dL
          and 14647-2 in mmol/L. The alias table answers with whichever one it
          points at, so a mmol/L reading routinely landed on the
          mass-concentration code and everything downstream believed a
          two-unit series was one unit.
        * the VALUE'S KIND picks the ``SCALE_TYP``. `尿糖 阴性` is not a number,
          and answering it with *Glucose [Mass/volume] in Urine* files a
          dipstick result into a quantitative assay. Measured on the everyday
          qualitative panel, ten of thirty indicators did exactly that:
          尿糖, 尿酮体, 类风湿因子, 抗核抗体, 妊娠试验 and their English forms.
          Over two-fifths of the shipped axis table is not ``Qn``, so this is
          not an edge.

        Both constraints are applied to the sibling with the same **full**
        COMPONENT: `Glucose^post CFst`, not `Glucose`, so a fasting reading
        cannot decay into plain glucose. Prefers the same SYSTEM and a
        method-less variant.

        Deterministic: no embedding, no scoring, still `method="lexical"`,
        because the analyte came from the alias table and the variant from a
        table lookup. The code comes back unchanged when the reading says
        nothing or already agrees, and with ``unit-unrecognized`` when the
        unit is not in our tables. When the unit or the value fits no code of
        this analyte in this specimen, the verdict is ``axis-conflict`` and
        carries no code: the name's own code would file the reading under a
        measurement the report did not make.
        """
        if not loinc:
            return UnitVerdict(code=loinc, outcome="no-signal")
        from .units import normalize_unit, parse_value_unit, unit_families

        # `20%` and `("20", "%")` are the same reading written two ways, and a
        # stored value routinely carries its unit inline: `th_series_data.value`
        # holds "3.9 mmol/L". Without this the unit gate did not fire at all on
        # half the shapes real data arrives in.
        if not unit and value:
            unit = parse_value_unit(value).unit or ""
        printed_unit = (unit or "").strip()
        ucum = normalize_unit(printed_unit) if printed_unit else None
        families = frozenset(unit_families(ucum) or ()) if ucum else frozenset()
        scales = _value_scales(value)

        row = self._row_for_code(loinc)
        axes = ("", "", "")
        current = None
        if row >= 0:
            current = self._axis_row(row)
            axes = (current[2], current[3], current[4])

        # A unit was printed and our tables do not know it. Answer from the name
        # and SAY SO, rather than either withholding the code or, as before,
        # returning it as though the unit had agreed. Withholding would be the
        # larger error: an unrecognized unit is usually OUR gap, not a bad
        # report. `Thousand/uL`, `uIU/mL`, `mm/hr` and `个/HP` were all printed
        # on real reports before the alias table learned them.
        if printed_unit and ucum is None:
            return UnitVerdict(
                code=loinc,
                outcome="unit-unrecognized",
                axes=axes,
                rejected_reason=f"unit {printed_unit!r} is not in the UCUM tables",
            )

        if not families and not scales:
            return UnitVerdict(code=loinc, outcome="no-signal", unit_ucum=ucum or "", axes=axes)
        if current is None:
            return UnitVerdict(code=loinc, outcome="no-signal", unit_ucum=ucum or "", axes=axes)

        def matches_name(prop: str, system: str) -> bool:
            return (systems is None or system in systems) and (not concentration or prop.endswith("Cnc"))

        prop_ok = (not families) or _gate_property(current) in families
        scale_ok = (not scales) or current[3] in scales
        if prop_ok and scale_ok and matches_name(current[2], current[4]):
            return UnitVerdict(
                code=loinc,
                outcome="agreed",
                unit_ucum=ucum or "",
                axes=axes,
            )

        identity = _method_identity(current[5])

        def _matching(component: bytes, *, same_test: bool = False) -> list:
            # METHOD identity binds siblings of the SAME component only: it
            # is what tells PT, aPTT and TT apart under "coagulation". A
            # fallback to another component (a ratio's numerator, a
            # differential's percentage) leaves the chosen row's test
            # behind by design, so its METHOD says nothing there: with it
            # required, `前列腺特异性抗原 0.55 ng/mL` could not drop
            # 15324-7's `Calculated.PLN` to reach PSA itself (2857-1).
            keep = identity if same_test else ""
            return [
                r
                for r in (
                    self._axis_row(i) for i in self._component_index().get(component, [])
                )
                if ((not families) or _gate_property(r) in families)
                and ((not scales) or r[3] in scales)
                and (not keep or _method_identity(r[5]) == keep)
                and matches_name(r[2], r[4])
            ]

        # Renin activity and direct renin concentration share a COMPONENT,
        # but ng/mL cannot turn the activity assay into the direct assay.
        # `keep_assay` says the printed name fixed the assay: the unit then
        # confirms this code or conflicts with it, and picks no sibling.
        siblings = [] if keep_assay else _matching(current[1].encode("utf-8"), same_test=True)
        same_test = bool(siblings)
        if not siblings:
            # A differential percentage and a differential count are two
            # COMPONENTs, not two properties of one: `neutrophils/leukocytes`
            # (NFr) against `neutrophils` (NCnc). So `中性粒细胞` reported as
            # `4.2 10*9/L` could not reach its own count code. Dropping the
            # denominator is well-determined; adding one is not, since
            # `neutrophils` has three NFr children and only clinical knowledge
            # picks the CBC one. This crosses ratio -> count ONLY; the other
            # direction stays curated in `resolver_overrides.tsv`.
            numerator, sep, _ = current[1].partition("/")
            if sep:
                siblings = _matching(numerator.encode("utf-8"))
        if not siblings and current[1] in _LEUKOCYTE_TYPES and families & _FRACTION_PROPERTIES:
            # Count -> ratio, for the differential alone: `Monocytes 7.1 %`
            # names the count component and the percentage lives under
            # `monocytes/leukocytes`. Five components, one denominator.
            siblings = _matching(f"{current[1]}/leukocytes".encode())
        if not siblings and current[2] == "DistWidth" and "EntVol" in families:
            # `红细胞分布宽度 45 fL`, `RDW 45 fL`: a red-cell width printed in
            # fL is the SD width, whatever the name left out. LOINC files the
            # method-specific RDW codes under the plural `erythrocytes`, and
            # the generic one under `erythrocyte`, and their SYSTEM `RBC` is the
            # red cells of the same draw, as for every red-cell index (MCV is
            # `RBC` too), so the specimen check below does not apply. A
            # percentage is not switched the other way: a CV and a mislabelled
            # SD both print it.
            widths = [r for r in _matching(f"{current[1]}s".encode()) if r[2] == "DistWidth"]
            if widths:
                chosen = widths[0]
                return UnitVerdict(
                    code=chosen[0],
                    outcome="switched",
                    unit_ucum=ucum or "",
                    axes=(chosen[2], chosen[3], chosen[4]),
                    rejected_code=loinc,
                    rejected_reason=f"the name alone gives {loinc} ({current[2]}/{current[3]})",
                )
        if not siblings:
            # The unit parsed and nothing this analyte can be carries that
            # property or scale: the name and the unit describe two different
            # measurements. Returning `loinc` here is what made
            # `neutrophils 62 %` answer `751-8` (*Neutrophils [#/volume] … by
            # Automated count*): an absolute count, for a reading printed as a
            # percentage, and carrying a METHOD nothing in the input specified.
            # That answer is indistinguishable from a correct one, which is the
            # whole reason this branch now refuses instead.
            want = "/".join(sorted(families)) if families else "/".join(sorted(scales))
            return UnitVerdict(
                code="",
                outcome="axis-conflict",
                unit_ucum=ucum or "",
                axes=axes,
                rejected_code=loinc,
                rejected_reason=(
                    f"{loinc} is {current[2]}/{current[3]}; the reading needs {want}, "
                    "and no compatible code for this analyte carries it"
                ),
            )
        same_system = [r for r in siblings if r[4] == current[4]]
        if not same_system:
            # `Ser` and `Ser/Plas` are one draw; `rheumatoid factor negative`
            # moves from 11572-5 (Ser/Plas) to its Ql code in Ser.
            own = _specimen_tokens(current[4])
            same_system = [r for r in siblings if _specimen_tokens(r[4]) & own]
        if not same_system and identity and same_test and _is_venipuncture_draw(current[4]):
            # Scoped to `identity` on same-component siblings -- METHOD
            # already agreed the sibling is the SAME test -- so this never substitutes
            # for the specimen check on an ordinary analyte: it only
            # widens what "one draw" already means for a component like
            # `coagulation`, whose rows record it at varying granularity.
            same_system = [r for r in siblings if _is_venipuncture_draw(r[4])]
        if not same_system:
            # The unit fits a sibling only in another specimen: `albumin 30
            # mg/24h` reached the URINE excretion code from a serum name. A
            # unit may pick the property, never the specimen.
            elsewhere = sorted({r[4] for r in siblings})
            return UnitVerdict(
                code="",
                outcome="axis-conflict",
                unit_ucum=ucum or "",
                axes=axes,
                rejected_code=loinc,
                rejected_reason=(
                    f"{loinc} is {current[2]}/{current[3]} in {current[4]}; the unit fits this analyte "
                    f"only in {', '.join(elsewhere)}"
                ),
            )
        # A method-less variant first: `... by Automated count` is a narrower
        # claim than the report supports.
        same_system.sort(key=lambda r: (r[5] != "", len(r[6])))
        chosen = same_system[0]
        return UnitVerdict(
            code=chosen[0],
            outcome="switched",
            unit_ucum=ucum or "",
            axes=(chosen[2], chosen[3], chosen[4]),
            rejected_code=loinc,
            rejected_reason=f"the name alone gives {loinc} ({current[2]}/{current[3]})",
        )

    def _switch_from_procedure_specimen(self, term: str, key: str, best_row: int) -> int:
        """R3-lite (#306): when `_pick`'s choice carries a dedicated-
        procedure SYSTEM (`_PROCEDURE_SYSTEMS`) that nothing states, switch
        to the best-ranked SAME-COMPONENT row whose SYSTEM is an ordinary
        venipuncture (`_PERSON_LEVEL_SYSTEMS_LITE`); `best_row` unchanged if
        none exists. `D-dimer` (English, bare) answers 42499-4, D-dimer in
        CSF, on main -- a lumbar puncture nobody asked for -- while 48065-7,
        the plasma code, sits one surface variant away (`d-dimer`'s own
        posting is the lone CSF row; `d dimer`'s, from the SAME term, has
        both), so every candidate KEY is searched, not only the one that
        hit first. Never a different analyte: COMPONENT is held fixed."""
        system = self._axis.field(best_row, _SYSTEM)
        if system not in _PROCEDURE_SYSTEMS:
            return best_row
        override = self._src.get(self._normalize(term))
        if (
            self._states_specimen(term, system)
            or self._states_specimen(key, system)
            or self._states_specimen(override, system)
        ):
            return best_row
        component = self._axis.field_raw(best_row, _COMPONENT)
        best_sibling, best_score = -1, float("-inf")
        seen: set[int] = {best_row}
        for candidate_key, _curated in self._candidate_keys(term):
            rows = self._posting(candidate_key)
            if rows is None:
                continue
            for r in rows:
                r = int(r)
                if r in seen:
                    continue
                seen.add(r)
                if self._axis.field_raw(r, _COMPONENT) != component:
                    continue
                if self._axis.field(r, _SYSTEM) not in _PERSON_LEVEL_SYSTEMS_LITE:
                    continue
                score = float(self._rank[r])
                if score > best_score:
                    best_sibling, best_score = r, score
        return best_sibling if best_sibling >= 0 else best_row

    def _switch_from_predicted(self, term: str, key: str, row: int) -> int:
        """When `_pick` lands on a spirometry PREDICTED value (METHOD exactly
        `Predicted`) and nothing printed says predicted, the measured sibling:
        same component, property, scale, system and time, and no method.

        A report prints the predicted volume beside the measured one, and the
        rank liked the reference: `forced vital capacity`, `DLCO`, `PEF`,
        `MVV`, `余气量`, `时间肺活量` and `FEV1%` each answered a Predicted
        code, so a person's own value joined the reference values' series
        (#343). `row` unchanged when no single measured sibling exists.
        """
        _code, _component, prop, scale, system, method, _lcn = self._axis_row(row)
        if method != "Predicted":
            return row
        if any(_SAYS_PREDICTED.search(text) for text in (term, key, self._src.get(self._normalize(term)) or "")):
            return row
        axis = self._axis
        time = axis.field(row, _TIME)
        siblings = [
            r for r in self._component_index().get(axis.field_raw(row, _COMPONENT), ())
            if self._axis_row(r)[2:6] == (prop, scale, system, "") and axis.field(r, _TIME) == time
        ]
        return siblings[0] if len(siblings) == 1 else row

    def _antibody_keys(self, term: str, ig: str) -> Iterator[tuple[str, bool]]:
        """``<target> ab.ig<ig>`` and ``<target> ab`` for each alias target of
        `term`: the COMPONENT of an antibody against what the target names.
        `梅毒螺旋体抗体` aliases to `Treponema pallidum`, whose own key posts
        only the organism; `treponema pallidum ab` posts the antibody. Each
        key is an alias row's target, so `Resolution.curated` holds."""
        suffixes = ([f" ab.ig{ig}"] if ig else []) + [" ab"]
        for surface in surface_variants(term):
            target = self._src.get(self._normalize(surface))
            if not target or target in _BLOCK_KINDS or _ANTIBODY_COMPONENT.search(self._normalize(target).encode()):
                continue
            for suffix in suffixes:
                yield self._normalize(target + suffix), True

    def _lookup(self, term: str, *, ig: str = "") -> Resolution | None:
        """First candidate key that hits the alias index, or None on a miss.

        A posting row IS an axis row: the 1.5.0 cut writes one corpus row per
        code, in axis order, and only for codes it keeps, so every candidate
        has a LOINC code and none is in `loinc_skip.txt` (the ACTIVE codes the
        cut left out). `test_engine_coverage.py` pins both.

        A name that says `抗体` keeps only rows whose COMPONENT is an
        antibody, and `ig` (``"m"``) only those of that class. A key that
        posts none is the wrong key for this name, not a reason to answer with
        something else: the next one (the name as written, after the alias
        hop, then `_antibody_keys`) often posts it.
        """
        require = _ig_class_component(ig) if ig else _ANTIBODY_COMPONENT if says_antibody(term) else None
        keys: Iterable[tuple[str, bool]] = self._candidate_keys(term)
        if require is not None:
            keys = chain(keys, self._antibody_keys(term, ig))
        for key, curated in keys:
            rows = self._posting(key)
            if rows is None or not len(rows):
                continue
            if require is not None:
                # LOINC codes a drug-dependent antibody once per drug, 228 of
                # the 458 rows `血小板抗体` posts, and the rank put warfarin's
                # first: `血小板IgG抗体` answered a warfarin-induced antibody.
                # Only a name or key that says what induced it means one.
                plain = bool(_NAMES_INDUCER.search(term) or _NAMES_INDUCER.search(key))
                rows = rows[[
                    bool(require.search(component)) and (plain or not _DRUG_INDUCED.search(component))
                    for component in (self._axis.field_raw(int(r), _COMPONENT) for r in rows)
                ]]
                if not len(rows):
                    continue
            chosen = self._switch_from_procedure_specimen(term, key, self._pick(rows, key))
            chosen = self._switch_from_predicted(term, key, chosen)
            chosen, refusal = self._unstated_side(term, rows, chosen)
            if refusal is not None:
                return refusal
            code, _component, prop, scale, system, _method, lcn = self._axis_row(chosen)
            return Resolution(
                term=term,
                canonical=lcn,
                loinc=code,
                candidates=int(len(rows)),
                resolved=True,
                method="lexical",
                # `("name",)`, not `()`: the alias table chose this code and
                # nothing corroborated it. Left empty, `"name" in evidence`
                # was False from `resolve()` and True from
                # `resolve_reading()` for the same term and code.
                evidence=("name",),
                axes=(prop, scale, system),
                curated=curated,
            )
        return None


@lru_cache(maxsize=1)
def get_resolver() -> OfflineResolver:
    return OfflineResolver()


def resolve(term: str) -> Resolution:
    """Module-level convenience: offline-resolve one indicator name."""
    return get_resolver().resolve(term)


#: The sentence for a refusal that carries no `rejected_reason` of its own.
_REASON_SENTENCES = {
    "category": "a category or several tests in one name, and no code is given rather than a guessed one",
    "condition": "a symptom or a diagnosis, not a measurement, and those take an ICPC-3 code, not a LOINC one",
    "ambiguous": "more than one code fits this name, and nothing printed with it says which",
    "uncoded": "a real measurement that the LOINC release this bundle is cut from has no code for",
    "timing": "the name says when the sample was drawn, and no code of its analyte carries that draw",
    "unit_conflict": "the unit contradicts every code of this analyte",
    "side": "the measurement has a code for each side of the body, and nothing printed with it says which side",
    "unknown": "not in the lexical index, and no code is given rather than a guessed one",
    "not_reading": (
        "printed on the page but not a measurement of the person: a heading, a column title, an identifier, "
        "a device's setting, a note, or the room or air around them"
    ),
}


def unresolved_kind(resolution: Resolution) -> str:
    """`Resolution.reason_kind`, with a plain miss named ``unknown``; ``""``
    when ``resolution`` carries a code."""
    if resolution.resolved:
        return ""
    return resolution.reason_kind or "unknown"


def unresolved_reason(resolution: Resolution) -> str:
    """Why ``resolution`` carries no code, in one sentence; ``""`` when it has one.

    Only `mirobody resolve` said this: over MCP `resolve_indicator` answered
    `血脂` with `resolved: false` and `standardize_reading` with `method:
    refused`, and neither said the name is a category rather than a missing
    row, so a client could not tell "ask for one test" from "add a spelling".
    The sentence is for a person; `unresolved_kind` is the same answer for a
    program.
    """
    if resolution.resolved:
        return ""
    return resolution.rejected_reason or _REASON_SENTENCES[unresolved_kind(resolution)]


def _loinc_challenges(timing: Timing, challenge: str = "xxx challenge") -> tuple[str, ...]:
    """LOINC's challenge spellings for a printed draw, in the order to try.

    A timed draw with no challenge named is LOINC's own unspecified one
    (`XXX challenge`): an OGTT report rarely prints the 75 g. The 0-minute
    draw is the challenge's baseline. A clock is written in hours where LOINC
    writes it so (`1.5H`, `2H`) and in minutes otherwise (`30M`).
    """
    if timing.kind == "fasting":
        return ("post cfst",)
    if timing.kind == "baseline":
        return ("baseline", "pre xxx challenge")
    if timing.kind in ("trough", "peak"):
        return (timing.kind,)
    if timing.minutes is None:
        return ("post meal",)
    after = "post meal" if timing.kind == "post_meal" else f"post {challenge}"
    minutes = timing.minutes
    clocks = ([f"{minutes / 60:g}h"] if minutes >= 60 and minutes % 15 == 0 else []) + [f"{minutes}m"]
    return tuple(f"{clock} {after}" for clock in clocks)


def _suffix_systems(kind: str, stem: str) -> frozenset[str]:
    bare = stem
    # A mark can sit before a measurement ending or a draw time
    # (`Glucose, Blood* level, Blood`), so peel them in turn. Bounded: each
    # pass removes at most one of each.
    for _ in range(3):
        bare = strip_report_marks(bare) or bare
        bare = (split_measure_ending(bare) or (bare, ""))[0]
        bare = (split_timing(bare) or (bare, None))[0]
    bare = strip_report_marks(bare) or bare
    # A second comma qualifier would send the suffix fallback back through
    # resolve() for each copy.
    if split_specimen_suffix(bare) is not None:
        return frozenset()
    prefix = split_specimen_prefix(bare)
    systems = SPECIMEN_SYSTEMS[kind]
    if prefix:
        systems &= SPECIMEN_SYSTEMS[prefix[0]]
    # `Glucose (Blood), Serum` and `Glucose (Whole Blood), Serum` name two
    # different specimens.
    _, label = split_trailing_parenthetical(bare)
    label = _WHOLE_BLOOD.sub("blood", label.strip()).casefold()
    return systems & SPECIMEN_SYSTEMS.get(label, systems)


_WHOLE_BLOOD = re.compile(r"^whole\s+blood$", re.I)
# `Blood glucose` names the whole-blood reading; `Blood urea nitrogen` is an
# analyte's own name. Only the first conflicts with a `, Serum` suffix, so
# the word counts as a specimen only when the stem resolves in blood.
_LEADING_BLOOD = re.compile(r"^(?:whole\s+)?blood\s+\S", re.I)


def _reading_name_constraints(term: str) -> tuple[frozenset[str] | None, bool]:
    bare = strip_report_marks(term) or term
    stem, ending = split_measure_ending(bare) or (bare, "")
    specimen = split_specimen_suffix(stem)
    if specimen is None and "," in stem and (timed := split_timing(stem)):
        specimen = split_specimen_suffix(timed[0])
    if specimen is not None:
        kind, name = specimen
        inner = split_measure_ending(strip_report_marks(name) or name)
        return _suffix_systems(kind, name), ending == "concentration" or bool(inner and inner[1] == "concentration")
    prefix = split_specimen_prefix(stem) if ending else None
    return (SPECIMEN_SYSTEMS[prefix[0]] if prefix else None), ending == "concentration"


def _arbitrate_by_measurement(resolver: OfflineResolver, hit: Resolution, value: str | None, unit: str | None) -> Resolution | None:
    """Settle a name-only "two analytes" refusal with the measurement, or
    hand back `None` to leave it refused (#306).

    `resolve()` cannot see the unit, so it refuses before `variant_for_
    reading` ever gets a say -- but the measurement routinely answers the
    question the name alone cannot: 肌酐(Cre) names both creatinine and a
    carbapenem-resistant culture, and only 78 µmol/L's PROPERTY says which
    one. Both candidate codes are checked independently, and the answer is
    the one code every compatible reading lands on: `红细胞分布宽度(RDW-SD)
    45 fL` names the generic width and the SD width, and in fL the generic
    one switches to the SD code, so both halves say 115742-9. Two codes (e.g.
    `胆固醇(HDL-C)` with any lipid unit) or none (no unit at all, or a unit
    that fits nothing) stays refused, same as today -- a measurement that
    cannot decide is not evidence for either side.
    """
    # A refusal inherited from `PCT, Serum` must not take the plateletcrit
    # code in whole blood just because it accepts the unit `%`.
    systems, concentration = _reading_name_constraints(hit.term)
    # A bare `PRA` is the activity assay or the HLA reading, never direct renin.
    activity = _PLASMA_RENIN_ACTIVITY if hit.ambiguous == _KNOWN_TIES["pra"] else ""
    verdicts = [
        (code, resolver.variant_for_reading(
            code, value, unit, systems=systems, concentration=concentration, keep_assay=code == activity,
        ))
        for code in hit.ambiguous
    ]
    compatible = [(code, v) for code, v in verdicts if v.outcome in ("agreed", "switched")]
    if hit.ambiguous == _KNOWN_TIES["map"]:
        # Both pressures have property Pres and accept either unit. Reports
        # conventionally print arterial pressure in mmHg and ventilator
        # pressure in cm[H2O] (#495).
        compatible = [(code, v) for code, v in compatible if code == _MAP_BY_UNIT.get(v.unit_ucum)]
    elif hit.ambiguous == _KNOWN_TIES["pra"]:
        # A nominal result alone would select the HLA identifier. The bare
        # abbreviation needs a unit to establish which test was run.
        compatible = [(code, v) for code, v in compatible if v.unit_ucum]
    if len({v.code for _, v in compatible}) != 1:
        return None
    verdict = compatible[0][1]
    # The candidate the unit ruled out; when both fit and converge, the one
    # whose own code is not the answer.
    named = {code for code, _ in compatible}
    loser = next((code for code in hit.ambiguous if code not in named), "") or next(
        (code for code in hit.ambiguous if code != verdict.code), hit.ambiguous[0]
    )
    return Resolution(
        term=hit.term,
        canonical=resolver._name_for(verdict.code),
        loinc=verdict.code,
        candidates=hit.candidates,
        resolved=True,
        method="lexical",
        evidence=("name", "property"),
        unit_recognized=True,
        rejected_code=loser,
        axes=verdict.axes,
        rejected_reason=f"{hit.rejected_reason}; the unit decided for {verdict.code}",
    )


def _ige_unit(unit: str) -> bool:
    """Whether `unit` is one an allergen IgE is printed in: by its UCUM
    form when the unit engine reads it, so the stored `k[IU]/L`, the printed
    `kUA/L` and a full-width `ｋＵＡ／Ｌ` agree, as they share a decision id."""
    from .units import normalize_unit

    ucum = normalize_unit(unit)
    return ucum in _IGE_UCUM if ucum is not None else bool(_IGE_UNIT.fullmatch(index_fold(unit)))


def _settle_allergen(resolver: OfflineResolver, hit: Resolution, value: str | None, unit: str | None) -> Resolution:
    """The allergen code the measurement says the name meant.

    A bare allergen (`牛奶`, `羊肉`, `豚草`) names a food or pollen, and the
    index posts every test of it: IgE, IgG, IgG4, a ratio. The name alone
    picks by commonness, which favours the newer serum-or-plasma IgG codes;
    an IgE unit says which test was run, so `牛奶 0.5 kU/L` answers cow milk
    IgE. And a culture or detection result (`白色念珠菌 检出`, a vaginal
    swab, or `未检出`) is not a serum antibody at all: no code rather than a
    Candida IgE.
    """
    row = resolver._row_for_code(hit.loinc)
    if row < 0 or resolver._axis.field(row, _CLASS) != "ALLERGY":
        return hit
    if value and _ORGANISM_FOUND.search(value):
        # No value in the reason, and no finding either: it becomes the
        # evidence of a decision row shared by every reading with this name
        # and unit, which erasing a person's record does not delete. It said
        # `reported found` for `未检出` too.
        return Resolution(
            term=hit.term,
            rejected_code=hit.loinc,
            rejected_reason=f"a culture or detection result is not an allergen antibody result; {hit.loinc} is one",
            reason_kind="value_conflict",
        )
    component = resolver._axis.field_raw(row, _COMPONENT)
    if not unit or not _ige_unit(unit) or _ig_class_component("e").search(component):
        return hit
    ige = resolver._lookup(strip_report_marks(hit.term) or hit.term, ig="e")
    return replace(ige, term=hit.term, rejected_code=hit.loinc) if ige is not None else hit


def resolve_reading(name: str, value: str | None = None, unit: str | None = None, *, side: str = "") -> Resolution:
    """Resolve a reading, in the unit it was actually reported in.

    `resolve()` answers a NAME; this answers a MEASUREMENT, and the difference
    matters because LOINC codes the unit into the identity:

        resolve("total cholesterol")                    -> 2093-3  [Mass/volume]
        resolve_reading("total cholesterol", "5.0", "mmol/L") -> 14647-2 [Moles/volume]
        resolve_reading("total cholesterol", "193", "mg/dL")  -> 2093-3  (unchanged)

    Two lexical steps, no embedding and no guessing: the alias table picks the
    analyte, then the axis table picks the variant whose PROPERTY matches the
    unit. A reading whose unit does not parse, or already agrees, comes back
    exactly as `resolve()` would answer it.

    This is where the value and unit earn their keep. Upstream, an LLM
    extraction pass has already decided the content is health data and emitted
    `{indicator, value, unit}`, so by the time a name reaches the resolver it
    is a measurement with a magnitude, and throwing that away to match on the
    name alone discards the strongest disambiguator available.
    """
    resolver = get_resolver()
    found = _resolve_reading(resolver, name, value, unit, side)
    # A unit's sibling may be found in a SYSTEM sharing a specimen word, and
    # `Eye.left` shares one with `Eye.right`: the side is applied again after.
    stated = printed_side(name)
    want = stated.side or side
    # The name less its side words, as `resolve` passes it: a unit that broke
    # a tie towards a sideless code (body height for `Axial length`) is
    # checked against the code that name has on the stated side.
    rest = stated.rest if stated.side else ""
    return resolver._on_side(found.term, found, want, rest) if want and found.loinc else found


def _resolve_reading(resolver: OfflineResolver, name: str, value: str | None, unit: str | None, side: str) -> Resolution:
    hit = resolver.resolve(name, side=side)
    if not hit.resolved or not hit.loinc:
        if hit.ambiguous:
            arbitrated = _arbitrate_by_measurement(resolver, hit, value, unit)
            if arbitrated is not None:
                # `resolve` checked the side of a name it gave no code, and
                # the unit then chose one: `Axial length (both)` 23.47 mm was
                # two analytes until millimetres decided for body height.
                # A side printed or in the heading is `resolve_reading`'s.
                if side or printed_side(name).side:
                    return arbitrated
                return resolver._sided_elsewhere(arbitrated.term, arbitrated)
        return hit
    hit = _settle_allergen(resolver, hit, value, unit)
    if not hit.loinc:
        return hit
    systems, concentration = _reading_name_constraints(hit.term)
    # `Concentration` can name a fraction (inhaled oxygen) or a lab method
    # (stool microscopy). Preserve the property constraint for count, mass,
    # and other concentration codes.
    concentration = concentration and hit.axes[0].endswith("Cnc")
    keep_assay = hit.loinc == _PLASMA_RENIN_ACTIVITY and bool(_SAYS_RENIN_ACTIVITY.search(name))
    verdict = resolver.variant_for_reading(
        hit.loinc, value, unit, systems=systems, concentration=concentration, keep_assay=keep_assay,
    )

    # `evidence` records which axes actually corroborated the answer. It is
    # built here rather than inside the verdict because only this function knows
    # that the analyte itself came from the alias table.
    if verdict.outcome == "axis-conflict":
        return Resolution(
            term=hit.term,
            canonical="",
            loinc="",
            candidates=hit.candidates,
            resolved=False,
            method="refused",
            evidence=("name",),
            unit_recognized=True,
            rejected_code=verdict.rejected_code,
            rejected_reason=verdict.rejected_reason,
            reason_kind="unit_conflict",
        )

    unit_recognized: bool | None = None
    if verdict.outcome == "unit-unrecognized":
        unit_recognized = False
    elif verdict.unit_ucum:
        unit_recognized = True

    evidence: tuple[str, ...] = ("name",)
    if verdict.outcome in ("agreed", "switched"):
        if verdict.unit_ucum:
            evidence += ("property",)
        if _value_scales(value):
            evidence += ("scale",)

    if verdict.code == hit.loinc:
        return Resolution(
            term=hit.term,
            canonical=hit.canonical,
            loinc=hit.loinc,
            candidates=hit.candidates,
            resolved=hit.resolved,
            method=hit.method,
            score=hit.score,
            evidence=evidence,
            unit_recognized=unit_recognized,
            axes=verdict.axes,
            rejected_reason=verdict.rejected_reason,
            curated=hit.curated,
        )
    return Resolution(
        term=hit.term,
        # No `or hit.canonical` fallback: `switched` is a code read out of the
        # axis table, so the lookup cannot miss, and the fallback was not
        # inert, it was the mask. A duplicate docstring-only `_name_for` left
        # behind by a refactor shadowed the real one and returned None for
        # every code, so EVERY switched reading reported the pre-switch name:
        # 14647-2 labelled "Cholesterol [Mass/volume]", the exact case this
        # function's own docstring uses as its example. A fallback that yields
        # a name contradicting the code is worse than no fallback.
        canonical=resolver._name_for(verdict.code),
        loinc=verdict.code,
        candidates=hit.candidates,
        resolved=True,
        method="lexical",
        evidence=evidence,
        unit_recognized=unit_recognized,
        axes=verdict.axes,
        rejected_code=verdict.rejected_code,
        rejected_reason=verdict.rejected_reason,
        # A unit switches the code within the analyte the name chose, so the
        # name's route still holds.
        curated=hit.curated,
    )


__all__ = ["OfflineResolver", "Resolution", "UnitVerdict", "get_resolver", "resolve", "resolve_reading"]
